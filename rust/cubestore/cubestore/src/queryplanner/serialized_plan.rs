use crate::config::slim_select_plans;
use crate::metastore::table::{Table, TablePath};
use crate::metastore::{Chunk, IdRow, Index, Partition};
use crate::queryplanner::panic::PanicWorkerNode;
use crate::queryplanner::planning::{ClusterSendNode, ExtensionNodeSerialized, PlanningMeta};
use crate::queryplanner::providers::InfoSchemaQueryCacheTableProvider;
use crate::queryplanner::query_executor::{CubeTable, InlineTableId, InlineTableProvider};
use crate::queryplanner::rolling::RollingWindowAggregate;
use crate::queryplanner::topk::{ClusterAggregateTopKLower, ClusterAggregateTopKUpper};
use crate::queryplanner::AsAnyCompat;
use crate::queryplanner::{
    pretty_printers, CubeTableLogical, InfoSchemaTableProvider, QueryPlannerImpl,
};
use crate::table::Row;
use crate::CubeError;
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::optimizer::propagate_empty_relation::apply_aliasing_projection_if_necessary;
use serde_derive::{Deserialize, Serialize};

use datafusion::catalog::TableProvider;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion, TreeNodeVisitor};
use datafusion::common::TableReference;
use datafusion::common::{Column, DFSchema, DFSchemaRef};
use datafusion::datasource::physical_plan::ParquetFileReaderFactory;
use datafusion::datasource::DefaultTableSource;
use datafusion::error::DataFusionError;
use datafusion::execution::TaskContext;
use datafusion::logical_expr::expr::{
    AggregateFunction, BinaryExpr, Exists, InSubquery, ScalarFunction,
};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::type_coercion::functions::{fields_with_udf, UDFCoercionExt};
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{cast, Expr, ExprSchemable};
use datafusion::logical_expr::{
    Aggregate, Distinct, DistinctOn, EmptyRelation, Extension, Filter, Join, Limit, LogicalPlan,
    Projection, RecursiveQuery, Repartition, Sort, Subquery, SubqueryAlias, TableScan, Union,
    Unnest, Values, Window,
};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_proto::bytes::logical_plan_from_bytes_with_extension_codec;
use datafusion_proto::logical_plan::LogicalExtensionCodec;
use std::collections::HashMap;
use std::fmt::{Debug, Formatter};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

/// Expands `coalesce`, `nvl` and `nvl2` to `CASE`, as DataFusion's optimizer does.
///
/// DataFusion 55 can't execute them any more, so plans that skip the optimizer need this. Those are
/// the plans that workers get from a router on an older version, while a cluster is being upgraded,
/// and the plans that process streamed rows.
pub(crate) fn expand_functions_without_execution(
    plan: LogicalPlan,
) -> Result<LogicalPlan, DataFusionError> {
    let expanded = plan.transform_up_with_subqueries(|node| {
        let names = NamePreserver::new(&node);
        node.map_expressions(|expr| {
            let name = names.save(&expr);
            let expanded = expand_expr_without_execution(expr)?;
            Ok(if expanded.transformed {
                expanded.update_data(|expr| name.restore(expr))
            } else {
                expanded
            })
        })
    })?;
    Ok(expanded.data)
}

/// Like [expand_functions_without_execution], for an expression sent outside of a plan.
pub(crate) fn expand_expr_without_execution(
    expr: Expr,
) -> Result<Transformed<Expr>, DataFusionError> {
    let context = SimplifyContext::default();
    expr.transform_up(|expr| match expr {
        Expr::ScalarFunction(ScalarFunction { func, args })
            if matches!(func.name(), "coalesce" | "nvl" | "nvl2") =>
        {
            Ok(match func.simplify(args, &context)? {
                ExprSimplifyResult::Simplified(expr) => Transformed::yes(expr),
                ExprSimplifyResult::Original(args) => {
                    Transformed::no(Expr::ScalarFunction(ScalarFunction { func, args }))
                }
            })
        }
        expr => Ok(Transformed::no(expr)),
    })
}

/// Casts arguments of functions to the types that DataFusion 55 runs them on.
///
/// A router on an older version still sends plans with the types that DataFusion 46 accepted, while
/// a cluster is being upgraded, and workers don't coerce types in the plans they get.
fn cast_arguments_of_older_plans(plan: LogicalPlan) -> Result<LogicalPlan, DataFusionError> {
    let mut restored_types = false;
    let cast_plan = plan.transform_up_with_subqueries(|node| {
        // Nodes above were decoded with the types of arguments that are already cast.
        let node = if restored_types {
            node.recompute_schema()?
        } else {
            node
        };
        let mut has_calls = false;
        node.apply_expressions(|expr| {
            has_calls = expr.exists(|expr| Ok(takes_fewer_types(expr)))?;
            Ok(if has_calls {
                TreeNodeRecursion::Stop
            } else {
                TreeNodeRecursion::Continue
            })
        })?;
        if !has_calls {
            return Ok(Transformed::no(node));
        }
        let mut schema = merge_schema(&node.inputs());
        if let LogicalPlan::TableScan(scan) = &node {
            schema.merge(&DFSchema::try_from_qualified_schema(
                scan.table_name.clone(),
                &scan.source.schema(),
            )?);
        }
        let old_types = old_percentile_types(&node, &schema)?;
        restored_types |= old_types.iter().any(|t| t.is_some());
        let names = NamePreserver::new(&node);
        let node = node.map_expressions(|expr| {
            let name = names.save(&expr);
            let cast_expr = expr.transform_up(|expr| cast_arguments(expr, &schema))?;
            Ok(if cast_expr.transformed {
                cast_expr.update_data(|expr| name.restore(expr))
            } else {
                cast_expr
            })
        })?;
        node.map_data(|node| restore_types(node, old_types))
    })?;
    Ok(cast_plan.data)
}

/// The types that `approx_*` functions of an aggregate had, which are the types of their arguments.
/// The schema doesn't have them: DataFusion 55 computes it for arguments that are already cast.
fn old_percentile_types(
    node: &LogicalPlan,
    schema: &DFSchema,
) -> Result<Vec<Option<DataType>>, DataFusionError> {
    let LogicalPlan::Aggregate(aggregate) = node else {
        return Ok(Vec::new());
    };
    let old_type = |expr: &Expr| match expr.clone().unalias_nested().data {
        Expr::AggregateFunction(f) if f.func.name().starts_with("approx_") => {
            let old_type = f.params.args[0].get_type(schema)?;
            Ok(
                (takes_fewer_types(&Expr::AggregateFunction(f)) && old_type.is_integer())
                    .then_some(old_type),
            )
        }
        _ => Ok(None),
    };
    aggregate.aggr_expr.iter().map(old_type).collect()
}

/// Casts results of aggregate functions back to the types that the nodes above were planned with.
fn restore_types(
    node: LogicalPlan,
    old_types: Vec<Option<DataType>>,
) -> Result<LogicalPlan, DataFusionError> {
    if old_types.iter().all(|t| t.is_none()) {
        return Ok(node);
    }
    let schema = node.schema().clone();
    let group_columns = schema.fields().len() - old_types.len();
    let old_types = std::iter::repeat_n(None, group_columns).chain(old_types);
    let exprs = schema
        .iter()
        .zip(old_types)
        .map(|((table, field), old_type)| {
            let column = Expr::Column(Column::new(table.cloned(), field.name()));
            match old_type {
                Some(old_type) => {
                    cast(column, old_type).alias_qualified(table.cloned(), field.name())
                }
                None => column,
            }
        })
        .collect();
    Ok(LogicalPlan::Projection(Projection::try_new(
        exprs,
        Arc::new(node),
    )?))
}

/// Whether `expr` calls a function that ran on more argument types in DataFusion 46.
fn takes_fewer_types(expr: &Expr) -> bool {
    match expr {
        Expr::ScalarFunction(f) => {
            matches!(f.name(), "encode" | "decode" | "make_date")
        }
        Expr::AggregateFunction(f) => {
            let name = f.func.name();
            matches!(
                name,
                "corr"
                    | "covar_pop"
                    | "covar_samp"
                    | "stddev"
                    | "stddev_pop"
                    | "var"
                    | "var_pop"
                    | "approx_median"
                    | "approx_percentile_cont"
                    | "approx_percentile_cont_with_weight"
            ) || name.starts_with("regr_")
        }
        _ => false,
    }
}

fn cast_arguments(expr: Expr, schema: &DFSchema) -> Result<Transformed<Expr>, DataFusionError> {
    if !takes_fewer_types(&expr) {
        return Ok(Transformed::no(expr));
    }
    match expr {
        Expr::ScalarFunction(ScalarFunction { func, args }) => {
            let args = cast_to_signature(args, func.as_ref(), schema)?;
            Ok(args.update_data(|args| Expr::ScalarFunction(ScalarFunction { func, args })))
        }
        Expr::AggregateFunction(AggregateFunction { func, mut params }) => {
            let args = cast_to_signature(std::mem::take(&mut params.args), func.as_ref(), schema)?;
            Ok(args.update_data(|args| {
                params.args = args;
                Expr::AggregateFunction(AggregateFunction { func, params })
            }))
        }
        expr => Ok(Transformed::no(expr)),
    }
}

fn cast_to_signature<F: UDFCoercionExt>(
    args: Vec<Expr>,
    func: &F,
    schema: &DFSchema,
) -> Result<Transformed<Vec<Expr>>, DataFusionError> {
    let fields = args
        .iter()
        .map(|arg| Ok(arg.to_field(schema)?.1))
        .collect::<Result<Vec<_>, DataFusionError>>()?;
    let accepted = fields_with_udf(&fields, func)?;
    let mut transformed = false;
    let args = args
        .into_iter()
        .zip(fields.iter().zip(&accepted))
        .map(|(arg, (field, accepted))| {
            if field.data_type() == accepted.data_type() {
                return arg;
            }
            transformed = true;
            cast(arg, accepted.data_type().clone())
        })
        .collect();
    Ok(Transformed::new_transformed(args, transformed))
}

/// Builds a union with the schema that DataFusion 46 derived for it.
///
/// Its columns keep the names and table qualifiers of the first input. DataFusion 55 drops the
/// qualifiers and renames repeated columns.
fn union_of_older_versions(inputs: Vec<Arc<LogicalPlan>>) -> Result<Union, DataFusionError> {
    let mut union = Union::try_new_with_loose_types(inputs)?;
    let fields = union.inputs[0]
        .schema()
        .iter()
        .zip(union.schema.fields())
        .map(|((table, first), field)| {
            let field = field.as_ref().clone().with_name(first.name());
            (table.cloned(), Arc::new(field))
        })
        .collect();
    let metadata = union.schema.metadata().clone();
    union.schema = Arc::new(DFSchema::new_with_metadata(fields, metadata)?);
    Ok(union)
}

/// Whether the schemas of unions in a decoded plan are the ones it was planned with: columns used
/// above them exist, and their names are the ones that the physical plan gets from the first input.
fn has_planned_union_schemas(plan: &LogicalPlan) -> Result<bool, DataFusionError> {
    let mut matches = true;
    plan.apply_with_subqueries(|node| {
        let inputs = node.inputs();
        if let LogicalPlan::Union(union) = node {
            let first = inputs[0].schema().fields().iter();
            matches = first
                .zip(union.schema.fields())
                .all(|(first, field)| first.name() == field.name());
        } else if !inputs.is_empty() {
            node.apply_expressions(|expr| {
                matches = expr.column_refs().into_iter().all(|column| {
                    let mut schemas = inputs.iter().map(|input| input.schema());
                    schemas.any(|schema| schema.is_column_from_schema(column))
                });
                Ok(if matches {
                    TreeNodeRecursion::Continue
                } else {
                    TreeNodeRecursion::Stop
                })
            })?;
        }
        Ok(if matches {
            TreeNodeRecursion::Continue
        } else {
            TreeNodeRecursion::Stop
        })
    })?;
    Ok(matches)
}

/// The plan nests subqueries as deep as the whole budget allows, so it is over budget whatever
/// its exact depth is.
struct OverBudget;

/// Deepest expression tree carried by `node`, and the deepest plan reached through a subquery one
/// of those expressions carries, both measured from `node`'s expressions.
fn expression_depths(
    node: &LogicalPlan,
    subquery_budget: usize,
    measured: &mut HashMap<*const LogicalPlan, usize>,
) -> Result<(usize, usize), OverBudget> {
    let mut deepest_expression = 0;
    let mut deepest_subquery = 0;
    let mut over_budget = false;

    let _ = node.apply_expressions(|root| {
        let mut pending = vec![(root, 1usize)];
        while let Some((expr, depth)) = pending.pop() {
            deepest_expression = deepest_expression.max(depth);
            // A subquery is a whole plan hanging off the expression that carries it, and this is
            // the only step here that recurses -- once per level of subquery nesting.
            if let Expr::ScalarSubquery(subquery)
            | Expr::Exists(Exists { subquery, .. })
            | Expr::InSubquery(InSubquery { subquery, .. }) = expr
            {
                match logical_plan_depth(subquery.subquery.as_ref(), subquery_budget, measured) {
                    Ok(below) => deepest_subquery = deepest_subquery.max(depth + below),
                    Err(OverBudget) => {
                        over_budget = true;
                        return Ok(TreeNodeRecursion::Stop);
                    }
                }
            }
            match expr {
                // Mirrors datafusion-proto, which linearizes a same-operator left spine into
                // one node.
                Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
                    pending.push((right.as_ref(), depth + 1));
                    let mut operand = left.as_ref();
                    while let Expr::BinaryExpr(BinaryExpr {
                        left,
                        op: operand_op,
                        right,
                    }) = operand
                    {
                        if operand_op != op {
                            break;
                        }
                        pending.push((right.as_ref(), depth + 1));
                        operand = left.as_ref();
                    }
                    pending.push((operand, depth + 1));
                }
                _ => {
                    let _ = expr.apply_children(|child| {
                        pending.push((child, depth + 1));
                        Ok(TreeNodeRecursion::Continue)
                    });
                }
            }
        }
        Ok(TreeNodeRecursion::Continue)
    });

    if over_budget {
        Err(OverBudget)
    } else {
        Ok((deepest_expression, deepest_subquery))
    }
}

/// Longest root-to-leaf path in `plan`, counting a plan node, an expression node and a
/// subquery's root alike. A level of subquery nesting costs at least two levels of depth, so
/// exhausting `subquery_budget` in nesting alone already puts the plan over the limit.
fn logical_plan_depth(
    plan: &LogicalPlan,
    subquery_budget: usize,
    measured: &mut HashMap<*const LogicalPlan, usize>,
) -> Result<usize, OverBudget> {
    let Some(nested_budget) = subquery_budget.checked_sub(1) else {
        return Err(OverBudget);
    };
    let mut pending: Vec<(&LogicalPlan, bool)> = vec![(plan, false)];

    while let Some((node, inputs_visited)) = pending.pop() {
        let key = node as *const LogicalPlan;
        if !inputs_visited {
            if measured.contains_key(&key) {
                continue;
            }
            pending.push((node, true));
            pending.extend(node.inputs().into_iter().map(|input| (input, false)));
            continue;
        }

        let below = node
            .inputs()
            .into_iter()
            .filter_map(|input| measured.get(&(input as *const LogicalPlan)))
            .copied()
            .max()
            .unwrap_or(0);
        let (in_expression, in_subquery) = expression_depths(node, nested_budget, measured)?;
        measured.insert(key, 1 + below.max(in_expression).max(in_subquery));
    }

    Ok(measured
        .get(&(plan as *const LogicalPlan))
        .copied()
        .unwrap_or(1))
}

fn check_query_plan_depth(plan: &LogicalPlan, limit: usize) -> Result<(), CubeError> {
    let depth = match logical_plan_depth(plan, limit, &mut HashMap::new()) {
        Ok(depth) if depth <= limit => return Ok(()),
        Ok(depth) => depth.to_string(),
        Err(OverBudget) => format!("more than {}", limit),
    };
    Err(CubeError::user(format!(
        "Query plan is nested too deeply to execute: {} levels against a limit of {}. Reduce the \
         nesting the query asks for -- chained stages, nested subqueries and expressions all \
         count -- or raise CUBESTORE_MAX_QUERY_PLAN_DEPTH, together with \
         CUBESTORE_SELECT_WORKER_STACK_SIZE, which is the stack that has to hold it.",
        depth, limit
    )))
}

#[derive(Clone, Serialize, Deserialize, Debug, Default, Eq, PartialEq)]
pub struct RowRange {
    /// Inclusive lower bound.
    pub start: Option<Row>,
    /// Exclusive upper bound.
    pub end: Option<Row>,
}

impl RowRange {
    pub fn matches_all_rows(&self) -> bool {
        self.start.is_none() && self.end.is_none()
    }
}

#[derive(Clone, Serialize, Deserialize, Debug, Default)]
pub struct RowFilter {
    pub or_filters: Vec<RowRange>,
}

impl RowFilter {
    pub fn append_or(&mut self, r: RowRange) {
        if self.matches_all_rows() {
            return;
        }
        if r.matches_all_rows() {
            self.or_filters.clear();
            self.or_filters.push(r);
        } else {
            self.or_filters.push(r);
        }
    }

    pub fn matches_all_rows(&self) -> bool {
        self.or_filters.len() == 1 && self.or_filters[0].matches_all_rows()
    }
}

/// SerializedPlan, but before we actually serialize the LogicalPlan.
#[derive(Debug)]
pub struct PreSerializedPlan {
    logical_plan: LogicalPlan,
    schema_snapshot: Arc<SchemaSnapshot>,
    partition_ids_to_execute: Vec<(u64, RowFilter)>,
    inline_table_ids_to_execute: Vec<InlineTableId>,
    trace_obj: Option<String>,
    /// Carried from the configuration the plan was built under, so the check runs at the point
    /// the plan is encoded rather than wherever the configuration happens to be in reach.
    max_query_plan_depth: usize,
}

/// Bump it when nodes of this version and the previous one can't run each other's plans, or run
/// them with other results: after an upgrade of DataFusion, or with a field they must not ignore.
pub const SERIALIZED_PLAN_VERSION: u32 = 1;

/// Version of plans from before [SERIALIZED_PLAN_VERSION] was sent.
const UNKNOWN_PLAN_VERSION: u32 = 0;

#[derive(Clone, Serialize, Deserialize, Debug)]
pub struct SerializedPlan {
    #[serde(default)]
    version: u32,
    /// Sent as one byte string when `slim_select_plans()` is on: serialized element by element,
    /// flexbuffers builds a value per byte, which costs tens of times the plan size for every
    /// worker a select fans out to. Read in both encodings.
    #[serde(serialize_with = "serialize_plan_bytes")]
    #[serde(deserialize_with = "deserialize_plan_bytes")]
    logical_plan: Arc<Vec<u8>>,
    schema_snapshot: Arc<SchemaSnapshot>,
    partition_ids_to_execute: Vec<(u64, RowFilter)>,
    inline_table_ids_to_execute: Vec<InlineTableId>,
    trace_obj: Option<String>,
}

fn serialize_plan_bytes<S: serde::Serializer>(
    bytes: &Arc<Vec<u8>>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    write_plan_bytes(bytes.as_slice(), slim_select_plans(), serializer)
}

fn write_plan_bytes<S: serde::Serializer>(
    bytes: &[u8],
    as_blob: bool,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    if as_blob {
        serializer.serialize_bytes(bytes)
    } else {
        serializer.collect_seq(bytes)
    }
}

/// Also reads the element-by-element sequence older nodes send.
fn deserialize_plan_bytes<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Arc<Vec<u8>>, D::Error> {
    struct PlanBytes;
    impl<'de> serde::de::Visitor<'de> for PlanBytes {
        type Value = Vec<u8>;

        fn expecting(&self, f: &mut Formatter) -> std::fmt::Result {
            f.write_str("plan bytes")
        }

        fn visit_bytes<E: serde::de::Error>(self, v: &[u8]) -> Result<Vec<u8>, E> {
            Ok(v.to_vec())
        }

        fn visit_byte_buf<E: serde::de::Error>(self, v: Vec<u8>) -> Result<Vec<u8>, E> {
            Ok(v)
        }

        fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<Vec<u8>, A::Error> {
            let mut v = Vec::with_capacity(seq.size_hint().unwrap_or(0));
            while let Some(b) = seq.next_element()? {
                v.push(b);
            }
            Ok(v)
        }
    }
    deserializer.deserialize_bytes(PlanBytes).map(Arc::new)
}

#[derive(Clone, Serialize, Deserialize, Debug)]
pub struct SchemaSnapshot {
    index_snapshots: PlanningMeta,
}

#[derive(Clone, Serialize, Deserialize, Debug, PartialEq, Eq, Hash, PartialOrd)]
pub struct IndexSnapshot {
    pub table_path: TablePath,
    pub index: IdRow<Index>,
    pub partitions: Vec<PartitionSnapshot>,
    pub sort_on: Option<Vec<String>>,
}

impl IndexSnapshot {
    pub fn table_name(&self) -> String {
        self.table_path.table_name()
    }

    pub fn table(&self) -> &IdRow<Table> {
        &self.table_path.table
    }

    pub fn index(&self) -> &IdRow<Index> {
        &self.index
    }

    pub fn partitions(&self) -> &Vec<PartitionSnapshot> {
        &self.partitions
    }

    pub fn sort_on(&self) -> Option<&Vec<String>> {
        self.sort_on.as_ref()
    }
}

#[derive(Clone, Serialize, Deserialize, Debug, PartialEq, Eq, Hash, PartialOrd)]
pub struct PartitionSnapshot {
    pub partition: IdRow<Partition>,
    pub chunks: Vec<IdRow<Chunk>>,
}

impl PartitionSnapshot {
    pub fn partition(&self) -> &IdRow<Partition> {
        &self.partition
    }

    pub fn chunks(&self) -> &Vec<IdRow<Chunk>> {
        &self.chunks
    }
}

#[derive(Clone, Serialize, Deserialize, Debug, Hash, PartialEq, Eq, PartialOrd)]
pub struct InlineSnapshot {
    pub id: u64,
}

#[derive(Clone, Serialize, Deserialize, Debug)]
pub struct SerializedLogicalPlan {
    serialized_bytes: Arc<Vec<u8>>,
}

pub struct WorkerContext {
    remote_to_local_names: HashMap<String, String>,
    worker_partition_ids: Vec<(u64, RowFilter)>,
    inline_table_ids_to_execute: Vec<InlineTableId>,
    chunk_id_to_record_batches: HashMap<u64, Vec<RecordBatch>>,
    parquet_metadata_cache: Arc<dyn ParquetFileReaderFactory>,
}

fn is_empty_relation(plan: &LogicalPlan) -> Option<DFSchemaRef> {
    match plan {
        LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row,
            schema,
        }) => {
            if !produce_one_row {
                Some(schema.clone())
            } else {
                None
            }
        }
        _ => None,
    }
}

impl PreSerializedPlan {
    fn remove_unused_tables(
        plan: &LogicalPlan,
        partition_ids_to_execute: &Vec<(u64, RowFilter)>,
        inline_tables_to_execute: &Vec<InlineTableId>,
    ) -> Result<LogicalPlan, CubeError> {
        debug_assert!(partition_ids_to_execute
            .iter()
            .is_sorted_by_key(|(id, _)| id));
        let res = match plan {
            LogicalPlan::Projection(Projection {
                expr,
                input,
                schema,
                ..
            }) => {
                let input = PreSerializedPlan::remove_unused_tables(
                    &input,
                    partition_ids_to_execute,
                    inline_tables_to_execute,
                )?;
                if is_empty_relation(&input).is_some() {
                    LogicalPlan::EmptyRelation(EmptyRelation {
                        produce_one_row: false,
                        schema: schema.clone(),
                    })
                } else {
                    LogicalPlan::Projection(Projection::try_new_with_schema(
                        expr.clone(),
                        Arc::new(input),
                        schema.clone(),
                    )?)
                }
            }
            LogicalPlan::Filter(Filter {
                predicate, input, ..
            }) => {
                let input = PreSerializedPlan::remove_unused_tables(
                    &input,
                    partition_ids_to_execute,
                    inline_tables_to_execute,
                )?;

                if let Some(schema) = is_empty_relation(&input) {
                    LogicalPlan::EmptyRelation(EmptyRelation {
                        produce_one_row: false,
                        schema: schema.clone(),
                    })
                } else {
                    LogicalPlan::Filter(Filter::try_new(predicate.clone(), Arc::new(input))?)
                }
            }
            LogicalPlan::Aggregate(Aggregate {
                input,
                group_expr,
                aggr_expr,
                schema,
                ..
            }) => {
                let input = PreSerializedPlan::remove_unused_tables(
                    &input,
                    partition_ids_to_execute,
                    inline_tables_to_execute,
                )?;
                LogicalPlan::Aggregate(Aggregate::try_new_with_schema(
                    Arc::new(input),
                    group_expr.clone(),
                    aggr_expr.clone(),
                    schema.clone(),
                )?)
            }
            LogicalPlan::Sort(Sort { expr, input, fetch }) => {
                let input = PreSerializedPlan::remove_unused_tables(
                    &input,
                    partition_ids_to_execute,
                    inline_tables_to_execute,
                )?;

                if let Some(schema) = is_empty_relation(&input) {
                    LogicalPlan::EmptyRelation(EmptyRelation {
                        produce_one_row: false,
                        schema: schema.clone(),
                    })
                } else {
                    LogicalPlan::Sort(Sort {
                        expr: expr.clone(),
                        input: Arc::new(input),
                        fetch: *fetch,
                    })
                }
            }
            LogicalPlan::Union(Union { inputs, schema }) => {
                let mut new_inputs: Vec<LogicalPlan> = Vec::with_capacity(inputs.len());
                for input in inputs {
                    let i = PreSerializedPlan::remove_unused_tables(
                        &input,
                        partition_ids_to_execute,
                        inline_tables_to_execute,
                    )?;
                    if !is_empty_relation(&i).is_some() {
                        new_inputs.push(i);
                    }
                }

                let res = match new_inputs.len() {
                    0 => LogicalPlan::EmptyRelation(EmptyRelation {
                        produce_one_row: false,
                        schema: schema.clone(),
                    }),
                    1 => {
                        // Union _requires_ 2 or more inputs.
                        let plan = new_inputs.pop().unwrap();
                        apply_aliasing_projection_if_necessary(plan, schema)?
                    }
                    _ => {
                        let new_inputs = new_inputs.into_iter().map(Arc::new).collect();
                        // Only plans of older routers have qualifiers here.
                        let union = if schema.iter().any(|(table, _)| table.is_some()) {
                            union_of_older_versions(new_inputs)?
                        } else {
                            Union::try_new_with_loose_types(new_inputs)?
                        };
                        let plan = LogicalPlan::Union(union);
                        apply_aliasing_projection_if_necessary(plan, schema)?
                    }
                };
                res
            }
            LogicalPlan::TableScan(TableScan {
                table_name,
                source,
                projection,
                projected_schema,
                filters,
                fetch,
                statistics_requests,
            }) => {
                let is_empty = if let Some(default_source) =
                    source.as_any().downcast_ref::<DefaultTableSource>()
                {
                    if let Some(table) = default_source
                        .table_provider
                        .as_any()
                        .downcast_ref::<CubeTable>()
                    {
                        !table.has_partitions(partition_ids_to_execute)
                    } else if let Some(table) = default_source
                        .table_provider
                        .as_any()
                        .downcast_ref::<InlineTableProvider>()
                    {
                        !table.has_inline_table_id(inline_tables_to_execute)
                    } else {
                        return Err(CubeError::internal(
                            "remove_unused_tables called with unexpected table provider"
                                .to_string(),
                        ));
                    }
                } else {
                    return Err(CubeError::internal(
                        "remove_unused_tables called with unexpected table source".to_string(),
                    ));
                };
                if is_empty {
                    LogicalPlan::EmptyRelation(EmptyRelation {
                        produce_one_row: false,
                        schema: projected_schema.clone(),
                    })
                } else {
                    LogicalPlan::TableScan(TableScan {
                        table_name: table_name.clone(),
                        source: source.clone(),
                        projection: projection.clone(),
                        projected_schema: projected_schema.clone(),
                        filters: filters.clone(),
                        fetch: *fetch,
                        statistics_requests: statistics_requests.clone(),
                    })
                }
            }
            LogicalPlan::EmptyRelation(EmptyRelation {
                produce_one_row,
                schema,
            }) => LogicalPlan::EmptyRelation(EmptyRelation {
                produce_one_row: *produce_one_row,
                schema: schema.clone(),
            }),
            LogicalPlan::Limit(Limit { skip, fetch, input }) => {
                let input = PreSerializedPlan::remove_unused_tables(
                    input,
                    partition_ids_to_execute,
                    inline_tables_to_execute,
                )?;

                if let Some(schema) = is_empty_relation(&input) {
                    LogicalPlan::EmptyRelation(EmptyRelation {
                        produce_one_row: false,
                        schema: schema.clone(),
                    })
                } else {
                    LogicalPlan::Limit(Limit {
                        skip: skip.clone(),
                        fetch: fetch.clone(),
                        input: Arc::new(input),
                    })
                }
            }
            LogicalPlan::Join(Join {
                left,
                right,
                on,
                filter,
                join_type,
                join_constraint,
                schema,
                null_equality,
                null_aware,
            }) => {
                let left = PreSerializedPlan::remove_unused_tables(
                    left,
                    partition_ids_to_execute,
                    inline_tables_to_execute,
                )?;
                let right = PreSerializedPlan::remove_unused_tables(
                    right,
                    partition_ids_to_execute,
                    inline_tables_to_execute,
                )?;

                LogicalPlan::Join(Join {
                    left: Arc::new(left),
                    right: Arc::new(right),
                    on: on.clone(),
                    filter: filter.clone(),
                    join_type: join_type.clone(),
                    join_constraint: *join_constraint,
                    schema: schema.clone(),
                    null_equality: *null_equality,
                    null_aware: *null_aware,
                })
            }
            LogicalPlan::Repartition(Repartition {
                input,
                partitioning_scheme,
            }) => {
                let input = PreSerializedPlan::remove_unused_tables(
                    input,
                    partition_ids_to_execute,
                    inline_tables_to_execute,
                )?;

                if let Some(schema) = is_empty_relation(&input) {
                    LogicalPlan::EmptyRelation(EmptyRelation {
                        produce_one_row: false,
                        schema: schema.clone(),
                    })
                } else {
                    LogicalPlan::Repartition(Repartition {
                        input: Arc::new(input),
                        partitioning_scheme: partitioning_scheme.clone(),
                    })
                }
            }
            LogicalPlan::Subquery(Subquery {
                subquery,
                outer_ref_columns,
                spans,
            }) => {
                let subquery: LogicalPlan = PreSerializedPlan::remove_unused_tables(
                    subquery,
                    partition_ids_to_execute,
                    inline_tables_to_execute,
                )?;

                if is_empty_relation(&subquery).is_some() {
                    LogicalPlan::EmptyRelation(EmptyRelation {
                        produce_one_row: false,
                        schema: subquery.schema().clone(),
                    })
                } else {
                    LogicalPlan::Subquery(Subquery {
                        subquery: Arc::new(subquery),
                        outer_ref_columns: outer_ref_columns.clone(),
                        spans: spans.clone(),
                    })
                }
            }
            LogicalPlan::SubqueryAlias(SubqueryAlias {
                input,
                alias,
                schema,
                ..
            }) => {
                let input = PreSerializedPlan::remove_unused_tables(
                    input,
                    partition_ids_to_execute,
                    inline_tables_to_execute,
                )?;

                if is_empty_relation(&input).is_some() {
                    LogicalPlan::EmptyRelation(EmptyRelation {
                        produce_one_row: false,
                        schema: schema.clone(),
                    })
                } else {
                    LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(
                        Arc::new(input),
                        alias.clone(),
                    )?)
                }
            }
            // TODO upgrade DF: Figure out where CrossJoin went.
            // LogicalPlan::CrossJoin(CrossJoin {
            //     left,
            //     right,
            //     schema,
            // }) => {
            //     let left = PreSerializedPlan::remove_unused_tables(
            //         left,
            //         partition_ids_to_execute,
            //         inline_tables_to_execute,
            //     )?;
            //     let right = PreSerializedPlan::remove_unused_tables(
            //         right,
            //         partition_ids_to_execute,
            //         inline_tables_to_execute,
            //     )?;

            //     LogicalPlan::CrossJoin(CrossJoin {
            //         left: Arc::new(left),
            //         right: Arc::new(right),
            //         schema: schema.clone(),
            //     })
            // }
            LogicalPlan::Window(Window {
                input,
                window_expr,
                schema,
            }) => {
                let input = PreSerializedPlan::remove_unused_tables(
                    input,
                    partition_ids_to_execute,
                    inline_tables_to_execute,
                )?;
                if is_empty_relation(&input).is_some() {
                    LogicalPlan::EmptyRelation(EmptyRelation {
                        produce_one_row: false,
                        schema: schema.clone(),
                    })
                } else {
                    LogicalPlan::Window(Window {
                        input: Arc::new(input),
                        window_expr: window_expr.clone(),
                        schema: schema.clone(),
                    })
                }
            }
            LogicalPlan::Distinct(Distinct::All(input)) => {
                let schema = input.schema();
                let input = PreSerializedPlan::remove_unused_tables(
                    input,
                    partition_ids_to_execute,
                    inline_tables_to_execute,
                )?;
                if is_empty_relation(&input).is_some() {
                    LogicalPlan::EmptyRelation(EmptyRelation {
                        produce_one_row: false,
                        schema: schema.clone(),
                    })
                } else {
                    LogicalPlan::Distinct(Distinct::All(Arc::new(input)))
                }
            }
            LogicalPlan::Distinct(Distinct::On(DistinctOn {
                on_expr,
                select_expr,
                sort_expr,
                input,
                schema,
            })) => {
                let input = PreSerializedPlan::remove_unused_tables(
                    input,
                    partition_ids_to_execute,
                    inline_tables_to_execute,
                )?;
                if is_empty_relation(&input).is_some() {
                    LogicalPlan::EmptyRelation(EmptyRelation {
                        produce_one_row: false,
                        schema: schema.clone(),
                    })
                } else {
                    LogicalPlan::Distinct(Distinct::On(DistinctOn {
                        on_expr: on_expr.clone(),
                        select_expr: select_expr.clone(),
                        sort_expr: sort_expr.clone(),
                        input: Arc::new(input),
                        schema: schema.clone(),
                    }))
                }
            }
            LogicalPlan::RecursiveQuery(RecursiveQuery {
                name,
                static_term,
                recursive_term,
                is_distinct,
                schema,
            }) => {
                let static_term = PreSerializedPlan::remove_unused_tables(
                    static_term,
                    partition_ids_to_execute,
                    inline_tables_to_execute,
                )?;
                let recursive_term = PreSerializedPlan::remove_unused_tables(
                    recursive_term,
                    partition_ids_to_execute,
                    inline_tables_to_execute,
                )?;
                LogicalPlan::RecursiveQuery(RecursiveQuery {
                    name: name.clone(),
                    static_term: Arc::new(static_term),
                    recursive_term: Arc::new(recursive_term),
                    is_distinct: *is_distinct,
                    schema: schema.clone(),
                })
            }
            LogicalPlan::Values(Values { schema, values }) => LogicalPlan::Values(Values {
                schema: schema.clone(),
                values: values.clone(),
            }),
            LogicalPlan::Unnest(Unnest {
                input,
                exec_columns,
                list_type_columns,
                struct_type_columns,
                dependency_indices,
                schema,
                options,
            }) => {
                let input = PreSerializedPlan::remove_unused_tables(
                    input,
                    partition_ids_to_execute,
                    inline_tables_to_execute,
                )?;
                if is_empty_relation(&input).is_some() {
                    LogicalPlan::EmptyRelation(EmptyRelation {
                        produce_one_row: false,
                        schema: schema.clone(),
                    })
                } else {
                    LogicalPlan::Unnest(Unnest {
                        input: Arc::new(input),
                        exec_columns: exec_columns.clone(),
                        list_type_columns: list_type_columns.clone(),
                        struct_type_columns: struct_type_columns.clone(),
                        dependency_indices: dependency_indices.clone(),
                        schema: schema.clone(),
                        options: options.clone(),
                    })
                }
            }
            LogicalPlan::Extension(Extension { node }) => {
                if let Some(cluster_send) = node.as_any().downcast_ref::<ClusterSendNode>() {
                    let ClusterSendNode {
                        id,
                        input,
                        snapshots,
                        limit_and_reverse,
                        worker_sort_and_limit,
                    } = cluster_send;
                    let input = PreSerializedPlan::remove_unused_tables(
                        &input,
                        partition_ids_to_execute,
                        inline_tables_to_execute,
                    )?;
                    LogicalPlan::Extension(Extension {
                        node: Arc::new(ClusterSendNode {
                            id: *id,
                            input: Arc::new(input),
                            snapshots: snapshots.clone(),
                            limit_and_reverse: *limit_and_reverse,
                            worker_sort_and_limit: worker_sort_and_limit.clone(),
                        }),
                    })
                } else if let Some(panic_worker) = node.as_any().downcast_ref::<PanicWorkerNode>() {
                    let PanicWorkerNode {} = panic_worker; // (No fields to recurse; just clone the existing Arc `node`.)
                    LogicalPlan::Extension(Extension { node: node.clone() })
                } else if let Some(cluster_agg_topk) =
                    node.as_any().downcast_ref::<ClusterAggregateTopKUpper>()
                {
                    let ClusterAggregateTopKUpper {
                        limit,
                        input,
                        order_by,
                        having_expr,
                    } = cluster_agg_topk;
                    let input = PreSerializedPlan::remove_unused_tables(
                        input,
                        partition_ids_to_execute,
                        inline_tables_to_execute,
                    )?;
                    LogicalPlan::Extension(Extension {
                        node: Arc::new(ClusterAggregateTopKUpper {
                            limit: *limit,
                            input: Arc::new(input),
                            order_by: order_by.clone(),
                            having_expr: having_expr.clone(),
                        }),
                    })
                } else if let Some(cluster_agg_topk) =
                    node.as_any().downcast_ref::<ClusterAggregateTopKLower>()
                {
                    let ClusterAggregateTopKLower {
                        input,
                        group_expr,
                        aggregate_expr,
                        schema,
                        snapshots,
                    } = cluster_agg_topk;
                    let input = PreSerializedPlan::remove_unused_tables(
                        input,
                        partition_ids_to_execute,
                        inline_tables_to_execute,
                    )?;
                    LogicalPlan::Extension(Extension {
                        node: Arc::new(ClusterAggregateTopKLower {
                            input: Arc::new(input),
                            group_expr: group_expr.clone(),
                            aggregate_expr: aggregate_expr.clone(),
                            schema: schema.clone(),
                            snapshots: snapshots.clone(),
                        }),
                    })
                } else if let Some(rolling_window) =
                    node.as_any().downcast_ref::<RollingWindowAggregate>()
                {
                    let RollingWindowAggregate {
                        schema,
                        input,
                        dimension,
                        dimension_alias,
                        partition_by,
                        from,
                        to,
                        every,
                        rolling_aggs,
                        rolling_aggs_alias,
                        group_by_dimension,
                        aggs,
                        lower_bound,
                        upper_bound,
                        offset_to_end,
                        lower_bound_exclusive,
                        upper_bound_exclusive,
                    } = rolling_window;
                    let input = PreSerializedPlan::remove_unused_tables(
                        input,
                        partition_ids_to_execute,
                        inline_tables_to_execute,
                    )?;
                    LogicalPlan::Extension(Extension {
                        node: Arc::new(RollingWindowAggregate {
                            schema: schema.clone(),
                            input: Arc::new(input),
                            dimension: dimension.clone(),
                            partition_by: partition_by.clone(),
                            from: from.clone(),
                            to: to.clone(),
                            every: every.clone(),
                            rolling_aggs: rolling_aggs.clone(),
                            rolling_aggs_alias: rolling_aggs_alias.clone(),
                            group_by_dimension: group_by_dimension.clone(),
                            aggs: aggs.clone(),
                            lower_bound: lower_bound.clone(),
                            upper_bound: upper_bound.clone(),
                            dimension_alias: dimension_alias.clone(),
                            offset_to_end: *offset_to_end,
                            lower_bound_exclusive: *lower_bound_exclusive,
                            upper_bound_exclusive: *upper_bound_exclusive,
                        }),
                    })
                } else {
                    // TODO upgrade DF: Ensure any uture backported plan extensions are implemented.
                    return Err(CubeError::internal(format!(
                        "remove_unused_tables not handling Extension case: {:?}",
                        node
                    )));
                }
            }
            LogicalPlan::Explain(_)
            | LogicalPlan::Statement(_)
            | LogicalPlan::Analyze(_)
            | LogicalPlan::Dml(_)
            | LogicalPlan::Ddl(_)
            | LogicalPlan::Copy(_)
            | LogicalPlan::DescribeTable(_) => {
                return Err(CubeError::internal(format!(
                    "remove_unused_tables not handling case: {}",
                    pretty_printers::pp_plan(plan)
                )));
            } // TODO upgrade DF
              // SerializedLogicalPlan::CrossJoinAgg {
              //     left,
              //     right,
              //     on,
              //     join_schema,
              //     group_expr,
              //     agg_expr,
              //     schema,
              // } => {
              //     let left =
              //         left.remove_unused_tables(partition_ids_to_execute, inline_tables_to_execute);
              //     let right =
              //         right.remove_unused_tables(partition_ids_to_execute, inline_tables_to_execute);

              //     SerializedLogicalPlan::CrossJoinAgg {
              //         left: Arc::new(left),
              //         right: Arc::new(right),
              //         on: on.clone(),
              //         join_schema: join_schema.clone(),
              //         group_expr: group_expr.clone(),
              //         agg_expr: agg_expr.clone(),
              //         schema: schema.clone(),
              //     }
              // }
              // SerializedLogicalPlan::RollingWindowAgg {
              //     schema,
              //     input,
              //     dimension,
              //     partition_by,
              //     from,
              //     to,
              //     every,
              //     rolling_aggs,
              //     group_by_dimension,
              //     aggs,
              // } => {
              //     let input =
              //         input.remove_unused_tables(partition_ids_to_execute, inline_tables_to_execute);
              //     SerializedLogicalPlan::RollingWindowAgg {
              //         schema: schema.clone(),
              //         input: Arc::new(input),
              //         dimension: dimension.clone(),
              //         partition_by: partition_by.clone(),
              //         from: from.clone(),
              //         to: to.clone(),
              //         every: every.clone(),
              //         rolling_aggs: rolling_aggs.clone(),
              //         group_by_dimension: group_by_dimension.clone(),
              //         aggs: aggs.clone(),
              //     }
              // }
        };
        // Now, for this node, we go through every Expr in the node and remove unused tables from the Subquery.
        // This wraps a LogicalPlan::Subquery node and expects the same result.
        let res: LogicalPlan = res
            .map_subqueries(|node: LogicalPlan| {
                match node {
                    LogicalPlan::Subquery(Subquery {
                        subquery,
                        outer_ref_columns,
                        spans,
                    }) => {
                        let subquery: LogicalPlan = PreSerializedPlan::remove_unused_tables(
                            &subquery,
                            partition_ids_to_execute,
                            inline_tables_to_execute,
                        )?;

                        // We must return a LogicalPlan::Subquery.
                        Ok(Transformed::yes(LogicalPlan::Subquery(Subquery {
                            subquery: Arc::new(subquery),
                            outer_ref_columns,
                            spans,
                        })))
                    }
                    _ => Err(DataFusionError::Internal(
                        "map_subqueries should pass a subquery node".to_string(),
                    )),
                }
            })?
            .data;
        Ok(res)
    }
}

#[derive(Clone, Serialize, Deserialize, Debug)]
pub enum SerializedTableSource {
    CubeTable(CubeTable),
    InlineTable(InlineTableProvider),
}

impl PreSerializedPlan {
    pub fn to_serialized_plan(&self) -> Result<SerializedPlan, CubeError> {
        check_query_plan_depth(&self.logical_plan, self.max_query_plan_depth)?;
        let serialized_logical_plan =
            datafusion_proto::bytes::logical_plan_to_bytes_with_extension_codec(
                &self.logical_plan,
                &CubeExtensionCodec::new(None),
            )?;
        Ok(SerializedPlan {
            version: SERIALIZED_PLAN_VERSION,
            logical_plan: Arc::new(serialized_logical_plan.to_vec()),
            schema_snapshot: self.schema_snapshot.clone(),
            partition_ids_to_execute: self.partition_ids_to_execute.clone(),
            inline_table_ids_to_execute: self.inline_table_ids_to_execute.clone(),
            trace_obj: self.trace_obj.clone(),
        })
    }

    pub fn try_new(
        plan: LogicalPlan,
        index_snapshots: PlanningMeta,
        trace_obj: Option<String>,
        max_query_plan_depth: usize,
    ) -> Result<Self, CubeError> {
        Ok(PreSerializedPlan {
            logical_plan: plan,
            schema_snapshot: Arc::new(SchemaSnapshot { index_snapshots }),
            partition_ids_to_execute: Vec::new(),
            inline_table_ids_to_execute: Vec::new(),
            trace_obj,
            max_query_plan_depth,
        })
    }

    pub fn with_partition_id_to_execute(
        &self,
        partition_ids_to_execute: Vec<(u64, RowFilter)>,
        inline_table_ids_to_execute: Vec<InlineTableId>,
    ) -> Result<Self, CubeError> {
        let logical_plan = PreSerializedPlan::remove_unused_tables(
            &self.logical_plan,
            &partition_ids_to_execute,
            &inline_table_ids_to_execute,
        )?;
        Ok(Self {
            logical_plan,
            schema_snapshot: self.schema_snapshot.clone(),
            partition_ids_to_execute,
            inline_table_ids_to_execute,
            trace_obj: self.trace_obj.clone(),
            max_query_plan_depth: self.max_query_plan_depth,
        })
    }

    pub fn replace_logical_plan(&self, logical_plan: LogicalPlan) -> Result<Self, CubeError> {
        Ok(Self {
            logical_plan,
            schema_snapshot: self.schema_snapshot.clone(),
            partition_ids_to_execute: self.partition_ids_to_execute.clone(),
            inline_table_ids_to_execute: self.inline_table_ids_to_execute.clone(),
            trace_obj: self.trace_obj.clone(),
            max_query_plan_depth: self.max_query_plan_depth,
        })
    }

    /// Note: avoid during normal execution, workers must filter the partitions they execute.
    pub fn all_required_files(&self) -> Vec<(IdRow<Partition>, String, Option<u64>, Option<u64>)> {
        self.list_files_to_download(|_| true)
    }

    fn list_files_to_download(
        &self,
        include_partition: impl Fn(u64) -> bool,
    ) -> Vec<(
        IdRow<Partition>,
        /* file_name */ String,
        /* size */ Option<u64>,
        /* chunk_id */ Option<u64>,
    )> {
        let indexes = self.index_snapshots();
        Self::list_files_to_download_given_index_snapshots(indexes, include_partition)
    }

    fn list_files_to_download_given_index_snapshots(
        indexes: &Vec<IndexSnapshot>,
        include_partition: impl Fn(u64) -> bool,
    ) -> Vec<(
        IdRow<Partition>,
        /* file_name */ String,
        /* size */ Option<u64>,
        /* chunk_id */ Option<u64>,
    )> {
        let mut files = Vec::new();

        for index in indexes.iter() {
            for partition in index.partitions() {
                if !include_partition(partition.partition.get_id()) {
                    continue;
                }
                if let Some(file) = partition
                    .partition
                    .get_row()
                    .get_full_name(partition.partition.get_id())
                {
                    files.push((
                        partition.partition.clone(),
                        file,
                        partition.partition.get_row().file_size(),
                        None,
                    ));
                }

                for chunk in partition.chunks() {
                    if !chunk.get_row().in_memory() {
                        files.push((
                            partition.partition.clone(),
                            chunk.get_row().get_full_name(chunk.get_id()),
                            chunk.get_row().file_size(),
                            Some(chunk.get_id()),
                        ))
                    }
                }
            }
        }

        files
    }

    pub fn index_snapshots(&self) -> &Vec<IndexSnapshot> {
        &self.schema_snapshot.index_snapshots.indices
    }

    pub fn planning_meta(&self) -> &PlanningMeta {
        &self.schema_snapshot.index_snapshots
    }

    pub fn logical_plan(&self) -> &LogicalPlan {
        &self.logical_plan
    }
}

impl SerializedPlan {
    pub async fn try_new(
        plan: LogicalPlan,
        index_snapshots: PlanningMeta,
        trace_obj: Option<String>,
    ) -> Result<Self, CubeError> {
        let serialized_logical_plan =
            datafusion_proto::bytes::logical_plan_to_bytes_with_extension_codec(
                &plan,
                &CubeExtensionCodec::new(None),
            )?;
        Ok(SerializedPlan {
            version: SERIALIZED_PLAN_VERSION,
            logical_plan: Arc::new(serialized_logical_plan.to_vec()),
            schema_snapshot: Arc::new(SchemaSnapshot { index_snapshots }),
            partition_ids_to_execute: Vec::new(),
            inline_table_ids_to_execute: Vec::new(),
            trace_obj,
        })
    }

    /// `max_query_plan_depth` has to come from the caller's configuration: the router decodes a
    /// plan and encodes it again per worker, so a budget fixed here would cap every plan that
    /// goes out to a worker regardless of what the node was configured with.
    pub fn to_pre_serialized(
        &self,
        remote_to_local_names: HashMap<String, String>,
        chunk_id_to_record_batches: HashMap<u64, Vec<RecordBatch>>,
        parquet_metadata_cache: Arc<dyn ParquetFileReaderFactory>,
        max_query_plan_depth: usize,
    ) -> Result<PreSerializedPlan, CubeError> {
        let plan = self.logical_plan(
            remote_to_local_names,
            chunk_id_to_record_batches,
            parquet_metadata_cache,
        )?;
        Ok(PreSerializedPlan {
            logical_plan: plan,
            schema_snapshot: self.schema_snapshot.clone(),
            partition_ids_to_execute: self.partition_ids_to_execute.clone(),
            inline_table_ids_to_execute: self.inline_table_ids_to_execute.clone(),
            trace_obj: self.trace_obj.clone(),
            max_query_plan_depth,
        })
    }

    pub fn logical_plan(
        &self,
        remote_to_local_names: HashMap<String, String>,
        chunk_id_to_record_batches: HashMap<u64, Vec<RecordBatch>>,
        parquet_metadata_cache: Arc<dyn ParquetFileReaderFactory>,
    ) -> Result<LogicalPlan, CubeError> {
        self.check_version()?;

        // TODO upgrade DF: We might avoid constructing so many one-time-use SessionContexts.

        // We need registered Cube UDFs and UDAFs (and there are no UDWFs) to deserialize the plan,
        // but not much else.
        let session_context = SessionContext::new_with_state(
            QueryPlannerImpl::minimal_session_state_from_final_config(SessionConfig::new()).build(),
        );

        let codec = CubeExtensionCodec::new(Some(WorkerContext {
            remote_to_local_names,
            worker_partition_ids: self.partition_ids_to_execute.clone(),
            inline_table_ids_to_execute: self.inline_table_ids_to_execute.clone(),
            chunk_id_to_record_batches,
            parquet_metadata_cache,
        }));
        let logical_plan = self.decode_logical_plan(&session_context.task_ctx(), codec)?;
        Ok(cast_arguments_of_older_plans(
            expand_functions_without_execution(logical_plan)?,
        )?)
    }

    /// Plans of an unknown version are still tried: released nodes don't send one.
    pub fn check_version(&self) -> Result<(), CubeError> {
        match self.version {
            SERIALIZED_PLAN_VERSION | UNKNOWN_PLAN_VERSION => Ok(()),
            version => Err(CubeError::internal(format!(
                "Can't run a query plan of version {}: this node runs version {}. Nodes of the \
                 cluster run different versions of Cube Store.",
                version, SERIALIZED_PLAN_VERSION
            ))),
        }
    }

    /// The encoded plan has no schemas of unions, and doesn't tell the version that planned it. So
    /// this derives them as DataFusion 55 does, and as DataFusion 46 did if they don't fit the plan.
    /// That is a plan of a router on an older version, while a cluster is being upgraded.
    fn decode_logical_plan(
        &self,
        ctx: &TaskContext,
        mut codec: CubeExtensionCodec,
    ) -> Result<LogicalPlan, DataFusionError> {
        let decode = |codec: &CubeExtensionCodec| {
            logical_plan_from_bytes_with_extension_codec(self.logical_plan.as_slice(), ctx, codec)
        };
        let plan = decode(&codec);
        if !codec.has_unions.load(Ordering::Relaxed) {
            return plan;
        }
        let fits = match &plan {
            Ok(plan) => has_planned_union_schemas(plan)?,
            Err(_) => false,
        };
        if fits {
            return plan;
        }
        codec.older_unions = true;
        match decode(&codec) {
            Ok(older) if plan.is_err() || has_planned_union_schemas(&older)? => Ok(older),
            _ => plan,
        }
    }

    pub fn trace_obj(&self) -> Option<String> {
        self.trace_obj.clone()
    }

    pub fn index_snapshots(&self) -> &Vec<IndexSnapshot> {
        &self.schema_snapshot.index_snapshots.indices
    }

    pub fn planning_meta(&self) -> &PlanningMeta {
        &self.schema_snapshot.index_snapshots
    }

    pub fn files_to_download(&self) -> Vec<(IdRow<Partition>, String, Option<u64>, Option<u64>)> {
        let indexes: &Vec<IndexSnapshot> = self.index_snapshots();
        PreSerializedPlan::list_files_to_download_given_index_snapshots(indexes, |id| {
            self.partition_ids_to_execute
                .binary_search_by_key(&id, |(id, _)| *id)
                .is_ok()
        })
    }

    /// One entry per index snapshot that carries a pre-filter: its proto-encoded pushable
    /// predicate (from `PlanningMeta::pushable_chunk_filters`) paired with the ids of its
    /// in-memory chunks in executable partitions. Empty when no index carries a pre-filter.
    /// The worker uses this to trim chunks before IPC.
    pub fn in_memory_chunk_filter_groups(&self) -> Vec<(Vec<u8>, Vec<u64>)> {
        let pushable = &self.planning_meta().pushable_chunk_filters;
        if pushable.iter().all(|p| p.is_none()) {
            return Vec::new();
        }

        let executable = |partition: &PartitionSnapshot| {
            self.partition_ids_to_execute
                .binary_search_by_key(&partition.partition.get_id(), |(id, _)| *id)
                .is_ok()
        };

        // The subprocess shares in-memory batches by chunk id across scans (a self-join or
        // self-union of one index yields one snapshot per scan, all pointing at the same
        // chunks). Trimming a shared chunk in place would corrupt the rows seen by a scan
        // that re-applies a different predicate, or none at all. So count references across
        // ALL snapshots (predicate-bearing or not) and only pre-filter chunks referenced by
        // exactly one scan.
        let mut chunk_counts: HashMap<u64, usize> = HashMap::new();
        for index in self.index_snapshots().iter() {
            for partition in index.partitions().iter().filter(|p| executable(p)) {
                for chunk in partition.chunks() {
                    if chunk.get_row().in_memory() {
                        *chunk_counts.entry(chunk.get_id()).or_default() += 1;
                    }
                }
            }
        }

        let mut groups = Vec::new();
        for (idx, index) in self.index_snapshots().iter().enumerate() {
            let Some(bytes) = pushable.get(idx).and_then(|p| p.as_ref()) else {
                continue;
            };
            let mut chunk_ids = Vec::new();
            for partition in index.partitions().iter().filter(|p| executable(p)) {
                for chunk in partition.chunks() {
                    if chunk.get_row().in_memory() && chunk_counts.get(&chunk.get_id()) == Some(&1)
                    {
                        chunk_ids.push(chunk.get_id());
                    }
                }
            }
            if !chunk_ids.is_empty() {
                groups.push((bytes.clone(), chunk_ids));
            }
        }
        groups
    }

    pub fn in_memory_chunks_to_load(&self) -> Vec<(IdRow<Chunk>, IdRow<Partition>, IdRow<Index>)> {
        self.list_in_memory_chunks_to_load(|id| {
            self.partition_ids_to_execute
                .binary_search_by_key(&id, |(id, _)| *id)
                .is_ok()
        })
    }

    fn list_in_memory_chunks_to_load(
        &self,
        include_partition: impl Fn(u64) -> bool,
    ) -> Vec<(IdRow<Chunk>, IdRow<Partition>, IdRow<Index>)> {
        let indexes = self.index_snapshots();

        let mut chunk_ids = Vec::new();

        for index in indexes.iter() {
            for partition in index.partitions() {
                if !include_partition(partition.partition.get_id()) {
                    continue;
                }

                for chunk in partition.chunks() {
                    if chunk.get_row().in_memory() {
                        chunk_ids.push((
                            chunk.clone(),
                            partition.partition.clone(),
                            index.index.clone(),
                        ));
                    }
                }
            }
        }

        chunk_ids
    }

    pub fn is_data_select_query<'a>(plan: &'a LogicalPlan) -> bool {
        struct Visitor {
            seen_data_scans: bool,
        }
        impl<'n> TreeNodeVisitor<'n> for Visitor {
            type Node = LogicalPlan;

            fn f_down(
                &mut self,
                plan: &'n Self::Node,
            ) -> datafusion::common::Result<TreeNodeRecursion> {
                if let LogicalPlan::TableScan(TableScan {
                    source, table_name, ..
                }) = plan
                {
                    let table_provider = &source
                        .as_any()
                        .downcast_ref::<DefaultTableSource>()
                        .ok_or_else(|| {
                            DataFusionError::Plan(format!(
                                "Non DefaultTableSource source found for {}",
                                table_name
                            ))
                        })?
                        .table_provider;
                    if table_provider
                        .as_any()
                        .downcast_ref::<InfoSchemaTableProvider>()
                        .is_none()
                        && table_provider
                            .as_any()
                            .downcast_ref::<InfoSchemaQueryCacheTableProvider>()
                            .is_none()
                    {
                        self.seen_data_scans = true;
                        return Ok(TreeNodeRecursion::Stop);
                    }
                }
                Ok(TreeNodeRecursion::Continue)
            }

            fn f_up(
                &mut self,
                _node: &'n Self::Node,
            ) -> datafusion::common::Result<TreeNodeRecursion> {
                Ok(TreeNodeRecursion::Continue)
            }
        }

        let mut v = Visitor {
            seen_data_scans: false,
        };
        plan.visit(&mut v).expect("no failures possible");
        return v.seen_data_scans;
    }
}

impl Debug for CubeExtensionCodec {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "CubeExtensionCodec")
    }
}

struct CubeExtensionCodec {
    worker_context: Option<WorkerContext>,
    /// Decode unions as [union_of_older_versions].
    older_unions: bool,
    /// Set when a union is decoded.
    has_unions: AtomicBool,
}

impl CubeExtensionCodec {
    fn new(worker_context: Option<WorkerContext>) -> Self {
        Self {
            worker_context,
            older_unions: false,
            has_unions: AtomicBool::new(false),
        }
    }
}

impl LogicalExtensionCodec for CubeExtensionCodec {
    fn try_decode(
        &self,
        buf: &[u8],
        inputs: &[LogicalPlan],
        ctx: &datafusion::execution::TaskContext,
    ) -> datafusion::common::Result<Extension> {
        use serde::Deserialize;
        let r = flexbuffers::Reader::get_root(buf)
            .map_err(|e| DataFusionError::Execution(format!("try_decode: {}", e)))?;
        let serialized = ExtensionNodeSerialized::deserialize(r)
            .map_err(|e| DataFusionError::Execution(format!("try_decode: {}", e)))?;
        Ok(Extension {
            node: match serialized {
                ExtensionNodeSerialized::ClusterSend(serialized) => {
                    Arc::new(ClusterSendNode::from_serialized(inputs, serialized))
                }
                ExtensionNodeSerialized::PanicWorker(serialized) => {
                    Arc::new(PanicWorkerNode::from_serialized(inputs, serialized))
                }
                ExtensionNodeSerialized::RollingWindowAggregate(serialized) => Arc::new(
                    RollingWindowAggregate::from_serialized(serialized, inputs, ctx)?,
                ),
                ExtensionNodeSerialized::ClusterAggregateTopKUpper(serialized) => Arc::new(
                    ClusterAggregateTopKUpper::from_serialized(serialized, inputs, ctx)?,
                ),
                ExtensionNodeSerialized::ClusterAggregateTopKLower(serialized) => Arc::new(
                    ClusterAggregateTopKLower::from_serialized(serialized, inputs, ctx)?,
                ),
            },
        })
    }

    fn try_encode(&self, node: &Extension, buf: &mut Vec<u8>) -> datafusion::common::Result<()> {
        use serde::Serialize;
        let mut ser = flexbuffers::FlexbufferSerializer::new();
        let to_serialize = if let Some(cluster_send) =
            node.node.as_any().downcast_ref::<ClusterSendNode>()
        {
            ExtensionNodeSerialized::ClusterSend(cluster_send.to_serialized())
        } else if let Some(panic_worker) = node.node.as_any().downcast_ref::<PanicWorkerNode>() {
            ExtensionNodeSerialized::PanicWorker(panic_worker.to_serialized())
        } else if let Some(rolling_window_aggregate) =
            node.node.as_any().downcast_ref::<RollingWindowAggregate>()
        {
            ExtensionNodeSerialized::RollingWindowAggregate(
                rolling_window_aggregate.to_serialized()?,
            )
        } else if let Some(topk_aggregate) = node
            .node
            .as_any()
            .downcast_ref::<ClusterAggregateTopKUpper>()
        {
            ExtensionNodeSerialized::ClusterAggregateTopKUpper(topk_aggregate.to_serialized()?)
        } else if let Some(topk_aggregate) = node
            .node
            .as_any()
            .downcast_ref::<ClusterAggregateTopKLower>()
        {
            ExtensionNodeSerialized::ClusterAggregateTopKLower(topk_aggregate.to_serialized()?)
        } else {
            todo!("{:?}", node)
        };
        to_serialize
            .serialize(&mut ser)
            .map_err(|e| DataFusionError::Execution(format!("try_encode: {}", e)))?;
        buf.extend(ser.take_buffer());
        Ok(())
    }

    fn try_decode_union(&self, inputs: Vec<Arc<LogicalPlan>>) -> datafusion::common::Result<Union> {
        self.has_unions.store(true, Ordering::Relaxed);
        if self.older_unions {
            union_of_older_versions(inputs)
        } else {
            Union::try_new_with_loose_types(inputs)
        }
    }

    fn try_decode_table_provider(
        &self,
        buf: &[u8],
        _table_ref: &TableReference,
        _schema: SchemaRef,
        _ctx: &datafusion::execution::TaskContext,
    ) -> datafusion::common::Result<Arc<dyn TableProvider>> {
        use serde::Deserialize;
        let r = flexbuffers::Reader::get_root(buf)
            .map_err(|e| DataFusionError::Execution(format!("try_decode_table_provider: {}", e)))?;
        let serialized = SerializedTableProvider::deserialize(r)
            .map_err(|e| DataFusionError::Execution(format!("try_decode_table_provider: {}", e)))?;
        let provider: Arc<dyn TableProvider> = match serialized {
            SerializedTableProvider::CubeTable(table) => {
                let worker_context = self
                    .worker_context
                    .as_ref()
                    .expect("WorkerContext isn't set for try_decode_table_provider");
                Arc::new(table.to_worker_table(
                    worker_context.remote_to_local_names.clone(),
                    worker_context.worker_partition_ids.clone(),
                    worker_context.chunk_id_to_record_batches.clone(),
                    worker_context.parquet_metadata_cache.clone(),
                ))
            }
            SerializedTableProvider::CubeTableLogical(logical) => Arc::new(logical),
            SerializedTableProvider::InlineTableProvider(inline) => {
                let worker_context = self
                    .worker_context
                    .as_ref()
                    .expect("WorkerContext isn't set for try_decode_table_provider");
                Arc::new(inline.to_worker_table(worker_context.inline_table_ids_to_execute.clone()))
            }
        };
        Ok(provider)
    }

    fn try_encode_table_provider(
        &self,
        table_ref: &TableReference,
        node: Arc<dyn TableProvider>,
        buf: &mut Vec<u8>,
    ) -> datafusion::common::Result<()> {
        let to_serialize = if let Some(cube_table) = node.as_any().downcast_ref::<CubeTable>() {
            SerializedTableProvider::CubeTable(cube_table.clone())
        } else if let Some(cube_table_logical) = node.as_any().downcast_ref::<CubeTableLogical>() {
            SerializedTableProvider::CubeTableLogical(cube_table_logical.clone())
        } else if let Some(inline_table) = node.as_any().downcast_ref::<InlineTableProvider>() {
            SerializedTableProvider::InlineTableProvider(inline_table.clone())
        } else {
            return Err(DataFusionError::Execution(format!(
                "Can't encode table provider for {}",
                table_ref
            )));
        };

        use serde::Serialize;
        let mut ser = flexbuffers::FlexbufferSerializer::new();
        to_serialize
            .serialize(&mut ser)
            .map_err(|e| DataFusionError::Execution(format!("try_encode_table_provider: {}", e)))?;
        buf.extend(ser.take_buffer());
        Ok(())
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub enum SerializedTableProvider {
    CubeTable(CubeTable),
    CubeTableLogical(CubeTableLogical),
    InlineTableProvider(InlineTableProvider),
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::common::ScalarValue;
    use datafusion::functions::core::expr_fn::{coalesce, nvl, nvl2};
    use datafusion::functions::expr_fn::{encode, md5};
    use datafusion::functions_aggregate::expr_fn::{
        approx_percentile_cont, corr, max, stddev_pop, sum, var_pop,
    };
    use datafusion::logical_expr::{col, lit, JoinType, LogicalPlanBuilder};
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::physical_planner::{DefaultPhysicalPlanner, PhysicalPlanner};
    use datafusion::sql::parser::Statement as DFStatement;

    use crate::cluster::message::NetworkMessage;
    use crate::cluster::{Cluster, PlanningFlags, WorkerPlanningParams};
    use crate::config::{
        Config, CubeServices, TopKAggregateStrategy, DEFAULT_MAX_QUERY_PLAN_DEPTH as DEFAULT_LIMIT,
    };
    use crate::metastore::{self, ColumnType};
    use crate::queryplanner::metadata_cache::NoopParquetMetadataCache;
    use crate::queryplanner::planning::CubeExtensionPlanner;
    use crate::queryplanner::query_executor::{batches_to_dataframe, QueryExecutor};
    use crate::queryplanner::rolling::RollingWindowPlanner;
    use crate::queryplanner::topk::SortColumn;
    use crate::queryplanner::udfs::registerable_scalar_udfs_iter;
    use crate::queryplanner::{QueryPlan, QueryPlanner};
    use crate::remotefs::RemoteFs;
    use crate::sql::parser::{CubeStoreParser, Statement as CubeStoreStatement};
    use crate::sql::{InlineTable, InlineTables, SqlQueryContext};
    use crate::store::DataFrame;
    use crate::table::TableValue;

    /// The shape Cube Store gets from a chain of multi-stage stages: a CTE body inlined at each
    /// reference, so one stage becomes a projection under a subquery alias.
    fn chained_stage_plan(stages: usize) -> LogicalPlan {
        let mut builder = LogicalPlanBuilder::values(vec![vec![lit(1i64)]]).unwrap();
        for stage in 0..stages {
            builder = builder
                .project(vec![col("column1")])
                .unwrap()
                .alias(format!("stage_{}", stage))
                .unwrap();
        }
        builder.build().unwrap()
    }

    fn pre_serialized_with_limit(plan: LogicalPlan, limit: usize) -> PreSerializedPlan {
        PreSerializedPlan::try_new(
            plan,
            PlanningMeta {
                indices: Vec::new(),
                multi_part_subtree: HashMap::new(),
                pushable_chunk_filters: Vec::new(),
            },
            None,
            limit,
        )
        .unwrap()
    }

    fn pre_serialized(plan: LogicalPlan) -> PreSerializedPlan {
        PreSerializedPlan::try_new(
            plan,
            PlanningMeta {
                indices: Vec::new(),
                multi_part_subtree: HashMap::new(),
                pushable_chunk_filters: Vec::new(),
            },
            None,
            DEFAULT_LIMIT,
        )
        .unwrap()
    }

    /// The stack the budget is sized against: the select worker's default
    /// (`CUBESTORE_SELECT_WORKER_STACK_SIZE`). A debug build spends several times more stack per
    /// level, so only a release run holds the budget to its claim.
    #[cfg(not(debug_assertions))]
    const WORKER_STACK: usize = 4 * 1024 * 1024;
    #[cfg(debug_assertions)]
    const WORKER_STACK: usize = 32 * 1024 * 1024;

    /// Depth of a plan that is known to be inside the budget, so the walk cannot bail.
    fn depth_of(plan: &LogicalPlan) -> usize {
        logical_plan_depth(plan, DEFAULT_LIMIT, &mut HashMap::new())
            .unwrap_or_else(|OverBudget| panic!("plan unexpectedly past the budget"))
    }

    fn on_a_worker_stack<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
        std::thread::Builder::new()
            .stack_size(WORKER_STACK)
            .spawn(f)
            .unwrap()
            .join()
            .expect("serialization must not exhaust the stack")
    }

    fn roundtrip(plan: &LogicalPlan) -> Result<LogicalPlan, CubeError> {
        let serialized = pre_serialized(plan.clone()).to_serialized_plan()?;
        Ok(serialized.logical_plan(
            HashMap::new(),
            HashMap::new(),
            crate::queryplanner::metadata_cache::NoopParquetMetadataCache::new(),
        )?)
    }

    /// The plan an older router sends: unlike the ones planned here, it still calls the functions.
    #[tokio::test]
    async fn decoded_plans_run_functions_that_need_expanding() {
        let row = |a: Option<i64>, b: i64| vec![lit(ScalarValue::Int64(a)), lit(b)];
        let plan = LogicalPlanBuilder::values(vec![row(None, 1), row(Some(5), 2), row(None, 9)])
            .unwrap()
            .filter(coalesce(vec![col("column1"), col("column2")]).lt(lit(9i64)))
            .unwrap()
            .aggregate(
                vec![coalesce(vec![
                    col("column1"),
                    nvl(col("column1"), lit(7i64)),
                ])],
                vec![sum(nvl2(col("column1"), col("column2"), lit(100i64)))],
            )
            .unwrap()
            .sort(vec![
                col("sum(nvl2(column1,column2,Int64(100)))").sort(true, false)
            ])
            .unwrap()
            .build()
            .unwrap();

        let decoded = roundtrip(&plan).unwrap();
        assert_eq!(decoded.schema().field_names(), plan.schema().field_names());

        let context = SessionContext::new_with_state(
            QueryPlannerImpl::minimal_session_state_from_final_config(SessionConfig::new()).build(),
        );
        let state = context.state();
        let physical = state
            .query_planner()
            .create_physical_plan(&decoded, &state)
            .await
            .unwrap();
        let batches = datafusion::physical_plan::collect(physical, state.task_ctx())
            .await
            .unwrap();
        let rows = datafusion::arrow::util::pretty::pretty_format_batches(&batches)
            .unwrap()
            .to_string();
        let rows = rows.lines().skip(3).collect::<Vec<_>>();
        let values = |line: &str| {
            line.split(|c: char| !c.is_ascii_digit())
                .filter_map(|v| v.parse::<i64>().ok())
                .collect::<Vec<_>>()
        };
        assert_eq!(values(rows[0]), vec![5, 2]);
        assert_eq!(values(rows[1]), vec![7, 100]);
    }

    /// The types an older router plans these functions with. It coerces arguments itself, so its
    /// plan is built here without coercion.
    #[tokio::test]
    async fn decoded_plans_run_functions_on_types_of_older_versions() {
        let decimal = DataType::Decimal128(18, 5);
        let row = |n: i64, d: f64| vec![lit(n), cast(lit(d), decimal.clone())];
        let input = LogicalPlanBuilder::values(vec![row(2, 1.5), row(3, 2.5), row(4, 3.5)])
            .unwrap()
            .build()
            .unwrap();
        let (int, decimal) = (col("column1"), col("column2"));
        let power = registerable_scalar_udfs_iter()
            .find(|f| f.name() == "power")
            .unwrap();
        let power = |exponent: i64| power.call(vec![int.clone(), lit(exponent)]);
        let plan = LogicalPlanBuilder::from(input)
            .filter(power(2).gt(lit(4i64)))
            .unwrap()
            .project(vec![int.clone(), decimal.clone(), power(3).alias("cube")])
            .unwrap()
            .aggregate(
                Vec::<Expr>::new(),
                vec![
                    sum(col("cube") + lit(1i64)),
                    max(md5(encode(cast(int.clone(), DataType::Utf8), lit("hex")))),
                    var_pop(decimal.clone()),
                    stddev_pop(int.clone()),
                    corr(int.clone(), int.clone()),
                    approx_percentile_cont(int.sort(true, false), lit(1.0f64), None),
                ],
            )
            .unwrap()
            .build()
            .unwrap();

        let decoded = roundtrip(&plan).unwrap();
        assert_eq!(decoded.schema().field_names(), plan.schema().field_names());
        let float = |f: f64| TableValue::Float(f.into());
        assert_eq!(
            &rows(&decoded).await,
            &vec![Row::new(vec![
                TableValue::Int(28 + 65),
                TableValue::String("e369853df766fa44e1ed0ff613f563bd".to_string()),
                float(0.25),
                float(0.5),
                float(1.0),
                TableValue::Int(4),
            ])]
        );
    }

    #[tokio::test]
    async fn decoded_plans_keep_types_of_percentiles() {
        let percentile =
            approx_percentile_cont(col("column1").sort(true, false), lit(1.0f64), None);
        let plan = LogicalPlanBuilder::values(vec![vec![lit(2i64)], vec![lit(4i64)]])
            .unwrap()
            .aggregate(Vec::<Expr>::new(), vec![percentile.alias("p")])
            .unwrap()
            .filter(col("p").gt(lit(3i64)))
            .unwrap()
            .alias("z")
            .unwrap()
            .aggregate(
                Vec::<Expr>::new(),
                vec![max(col("z.p")), sum(col("z.p") + lit(1i64))],
            )
            .unwrap()
            .build()
            .unwrap();

        let decoded = roundtrip(&plan).unwrap();
        assert_eq!(
            rows(&decoded).await,
            vec![Row::new(vec![TableValue::Int(4), TableValue::Int(5)])]
        );
    }

    async fn rows(plan: &LogicalPlan) -> Vec<Row> {
        let context = SessionContext::new_with_state(
            QueryPlannerImpl::minimal_session_state_from_final_config(SessionConfig::new()).build(),
        );
        let state = context.state();
        let physical = state
            .query_planner()
            .create_physical_plan(plan, &state)
            .await
            .unwrap();
        let batches = datafusion::physical_plan::collect(physical, state.task_ctx())
            .await
            .unwrap();
        batches_to_dataframe(batches).unwrap().get_rows().clone()
    }

    async fn decode_and_plan(plan: LogicalPlan) -> (Arc<dyn ExecutionPlan>, SessionContext) {
        let decoded = roundtrip(&plan).unwrap();
        assert_eq!(decoded.schema(), plan.schema());
        // Planning accepts the functions, only running them fails.
        decoded
            .apply_with_subqueries(|node| {
                node.apply_expressions(|root| {
                    root.apply(|expr| {
                        if let Expr::ScalarFunction(f) = expr {
                            assert!(f.name() != "coalesce", "not expanded: {root}");
                        }
                        Ok(TreeNodeRecursion::Continue)
                    })
                })
            })
            .unwrap();
        let planner = DefaultPhysicalPlanner::with_extension_planners(vec![
            Arc::new(CubeExtensionPlanner {
                cluster: None,
                worker_partition_count: Some(1),
                serialized_plan: Arc::new(pre_serialized(decoded.clone())),
                planning_flags: PlanningFlags {
                    group_by_limit_factor: 1,
                    topk_strategy: TopKAggregateStrategy::VectorizedStreaming,
                },
            }),
            Arc::new(RollingWindowPlanner {}),
        ]);
        let context = SessionContext::new_with_state(
            QueryPlannerImpl::minimal_session_state_from_final_config(SessionConfig::new()).build(),
        );
        let physical = planner
            .create_physical_plan(&decoded, &context.state())
            .await
            .unwrap();
        (physical, context)
    }

    fn sum_of_coalesce() -> Expr {
        sum(coalesce(vec![col("column2"), lit(0i64)]))
    }

    #[tokio::test]
    async fn decoded_top_k_plans_expand_functions_in_aggregates() {
        let input = LogicalPlanBuilder::values(vec![vec![lit(1i64), lit(5i64)]])
            .unwrap()
            .build()
            .unwrap();
        let (group_expr, aggregate_expr) = (vec![col("column1")], vec![sum_of_coalesce()]);
        let aggregate = Aggregate::try_new(
            Arc::new(input.clone()),
            group_expr.clone(),
            aggregate_expr.clone(),
        )
        .unwrap();
        let lower = LogicalPlan::Extension(Extension {
            node: Arc::new(ClusterAggregateTopKLower {
                input: Arc::new(input),
                group_expr,
                aggregate_expr,
                schema: aggregate.schema,
                snapshots: Vec::new(),
            }),
        });
        let upper = LogicalPlan::Extension(Extension {
            node: Arc::new(ClusterAggregateTopKUpper {
                input: Arc::new(lower),
                limit: 1,
                order_by: vec![SortColumn {
                    agg_index: 0,
                    asc: false,
                    nulls_first: false,
                }],
                having_expr: Some(sum_column().gt(lit(1i64))),
            }),
        });

        let (physical, _) = decode_and_plan(upper).await;
        assert_eq!(physical.name(), "AggregateTopKExec");
    }

    fn sum_column() -> Expr {
        Expr::Column(datafusion::common::Column::new_unqualified(
            sum_of_coalesce().schema_name().to_string(),
        ))
    }

    #[tokio::test]
    async fn decoded_rolling_windows_expand_functions_in_aggregates() {
        let row = |day: i64, n: Option<i64>| vec![lit(day), lit(ScalarValue::Int64(n))];
        let input =
            LogicalPlanBuilder::values(vec![row(1, Some(5)), row(2, None), row(3, Some(4))])
                .unwrap()
                .build()
                .unwrap();
        let dimension = datafusion::common::Column::from_name("column1");
        let (from, rolling_aggs) = (lit(1i64), vec![sum_of_coalesce()]);
        let (dimension_alias, rolling_aggs_alias) = ("day".to_string(), vec!["n".to_string()]);
        let schema = RollingWindowAggregate::schema_from(
            &input,
            &dimension,
            &Vec::new(),
            &rolling_aggs,
            &dimension_alias,
            &rolling_aggs_alias,
            &from,
        )
        .unwrap();
        let rolling = LogicalPlan::Extension(Extension {
            node: Arc::new(RollingWindowAggregate {
                schema,
                input: Arc::new(input),
                dimension,
                dimension_alias,
                from,
                to: lit(3i64),
                every: lit(1i64),
                partition_by: Vec::new(),
                rolling_aggs,
                rolling_aggs_alias,
                group_by_dimension: None,
                aggs: Vec::new(),
                lower_bound: Some(lit(-1i64)),
                upper_bound: Some(lit(0i64)),
                offset_to_end: false,
                lower_bound_exclusive: false,
                upper_bound_exclusive: false,
            }),
        });

        let (physical, context) = decode_and_plan(rolling).await;
        let batches = datafusion::physical_plan::collect(physical, context.task_ctx())
            .await
            .unwrap();
        let rows = batches_to_dataframe(batches).unwrap();
        let values = |day, n| Row::new(vec![TableValue::Int(day), TableValue::Int(n)]);
        assert_eq!(
            rows.get_rows(),
            &vec![values(1, 5), values(2, 5), values(3, 4)]
        );
    }

    /// A plan of exactly the budget is served all the way through the roundtrip. The boundary is
    /// the budget itself, not one short of it, and this is the deepest plan the budget admits,
    /// so it is the one whose decoding has to fit the smallest stack that decodes.
    ///
    /// It also nests the encoding far past prost's own 100-level decode budget, which is what
    /// used to refuse it.
    #[test]
    fn plan_at_the_depth_limit_survives_the_serialization_roundtrip() {
        let plan = chained_stage_plan(74); // the values leaf plus 2 nodes a stage
        assert_eq!(depth_of(&plan), DEFAULT_LIMIT);
        let decoded = on_a_worker_stack(move || roundtrip(&plan)).unwrap();
        assert_eq!(
            format!("{}", decoded.display_indent()).lines().count(),
            149,
            "the decoded plan must be the one that was encoded"
        );
    }

    /// Physical planning and execution recurse per node on the same stack as decoding, so a plan
    /// at the budget has to survive all of it, not just the decode.
    #[test]
    fn a_plan_at_the_depth_limit_executes_on_a_worker_stack() {
        let plan = chained_stage_plan(74);
        assert_eq!(depth_of(&plan), DEFAULT_LIMIT);

        let rows = on_a_worker_stack(move || {
            let decoded = roundtrip(&plan)?;
            let context = SessionContext::new_with_state(
                QueryPlannerImpl::minimal_session_state_from_final_config(SessionConfig::new())
                    .build(),
            );
            let state = context.state();
            let physical = futures::executor::block_on(
                state.query_planner().create_physical_plan(&decoded, &state),
            )?;
            let batches = futures::executor::block_on(datafusion::physical_plan::collect(
                physical,
                state.task_ctx(),
            ))?;
            Ok::<_, CubeError>(batches.iter().map(|b| b.num_rows()).sum::<usize>())
        })
        .expect("a plan at the budget must plan and execute, not just decode");
        assert_eq!(rows, 1);
    }

    /// A raised budget has to survive the trip the router takes: it decodes the plan it just
    /// encoded and encodes it again for each worker, so a budget that did not come along would
    /// cap every dispatched plan at the default no matter what the node was configured with.
    #[test]
    fn a_raised_budget_survives_the_router_round_trip() {
        let raised = DEFAULT_LIMIT * 2;
        let plan = chained_stage_plan(100); // 201 levels: past the default, inside the raised one
        assert!(depth_of(&plan) > DEFAULT_LIMIT);

        let dispatched = on_a_worker_stack(move || {
            let serialized = pre_serialized_with_limit(plan, raised).to_serialized_plan()?;
            serialized
                .to_pre_serialized(
                    HashMap::new(),
                    HashMap::new(),
                    crate::queryplanner::metadata_cache::NoopParquetMetadataCache::new(),
                    raised,
                )?
                .to_serialized_plan()
        });
        assert!(
            dispatched.is_ok(),
            "a plan inside the raised budget must still be dispatched, got: {:?}",
            dispatched.err()
        );
    }

    /// Past the budget the query has to be refused with depth named, rather than crash the node
    /// somewhere inside the protobuf recursion.
    #[test]
    fn plan_over_the_depth_limit_names_depth() {
        let plan = chained_stage_plan(75);
        let depth = depth_of(&plan);
        assert!(depth > DEFAULT_LIMIT);
        let err = on_a_worker_stack(move || pre_serialized(plan).to_serialized_plan())
            .map(|_| ())
            .expect_err("a plan past the depth limit must not be serialized");

        let message = err.to_string();
        assert!(
            message.contains(&format!(
                "{} levels against a limit of {}",
                depth, DEFAULT_LIMIT
            )),
            "message must name the depth reached and the budget, got: {}",
            message
        );
        assert!(
            message.contains("CUBESTORE_MAX_QUERY_PLAN_DEPTH"),
            "message must name the knob that raises the budget, got: {}",
            message
        );
        assert_eq!(
            err.cause,
            crate::CubeErrorCauseType::User,
            "a query the user has to flatten is not an internal error"
        );
    }

    /// A nested expression nests the encoding the same way a chain of plan nodes does, on a
    /// plan of two nodes that counting nodes alone reads as trivially shallow. Nothing bounds
    /// the decoding of it any more, so the budget has to.
    ///
    /// The operator has to alternate: a run of one operator is linearized into a single node.
    #[test]
    fn depth_counts_nested_expressions() {
        let mut deep = col("column1");
        for level in 0..DEFAULT_LIMIT {
            deep = if level % 2 == 0 {
                deep + lit(1i64)
            } else {
                deep * lit(2i64)
            };
        }
        let plan = LogicalPlanBuilder::values(vec![vec![lit(1i64)]])
            .unwrap()
            .project(vec![deep.alias("deep")])
            .unwrap()
            .build()
            .unwrap();
        assert_eq!(plan.inputs().len(), 1);

        let err = on_a_worker_stack(move || pre_serialized(plan).to_serialized_plan())
            .map(|_| ())
            .expect_err("an expression past the depth limit must not be serialized");
        assert!(
            err.to_string().contains("nested too deeply to execute"),
            "message must name depth as the cause, got: {}",
            err
        );
    }

    /// A filter over many values renders as one long `OR` run, which the encoding linearizes
    /// into a single node. Counting each of them would refuse a query that encodes flat.
    #[test]
    fn a_long_run_of_one_operator_is_one_level() {
        let mut chain = col("column1").eq(lit(0i64));
        for value in 1..(DEFAULT_LIMIT * 4) {
            chain = chain.or(col("column1").eq(lit(value as i64)));
        }
        let plan = LogicalPlanBuilder::values(vec![vec![lit(1i64)]])
            .unwrap()
            .filter(chain)
            .unwrap()
            .build()
            .unwrap();

        assert!(
            depth_of(&plan) <= DEFAULT_LIMIT,
            "a linearized run must not count as one level apiece, got depth {}",
            depth_of(&plan)
        );
        on_a_worker_stack(move || pre_serialized(plan).to_serialized_plan())
            .expect("a query that encodes flat must not be refused");
    }

    /// The walk that measures depth recurses once per level of subquery nesting, so it has to
    /// stay inside the budget it is taken for: measuring a plan must not be what overflows the
    /// stack. Far past anything the parser would admit, to pin the bound rather than the parser.
    #[test]
    fn measuring_a_deeply_nested_subquery_reports_rather_than_overflows() {
        let mut plan = LogicalPlanBuilder::values(vec![vec![lit(1i64)]])
            .unwrap()
            .build()
            .unwrap();
        for _ in 0..5_000 {
            plan = LogicalPlanBuilder::values(vec![vec![lit(1i64)]])
                .unwrap()
                .project(vec![Expr::ScalarSubquery(Subquery {
                    subquery: Arc::new(plan),
                    outer_ref_columns: vec![],
                    spans: Default::default(),
                })
                .alias("nested")])
                .unwrap()
                .build()
                .unwrap();
        }

        let err = on_a_worker_stack(move || pre_serialized(plan).to_serialized_plan())
            .map(|_| ())
            .expect_err("a plan this deeply nested must not be serialized");
        assert!(
            err.to_string()
                .contains(&format!("more than {} levels", DEFAULT_LIMIT)),
            "message must say the plan is past the budget without claiming an exact depth, \
             got: {}",
            err
        );
    }

    /// Subqueries carried in expressions are separate plans that nest the encoding just as
    /// deep, so counting plan inputs alone would let them through.
    #[test]
    fn depth_counts_subqueries_in_expressions() {
        let plan = LogicalPlanBuilder::values(vec![vec![lit(1i64)]])
            .unwrap()
            .filter(Expr::Exists(Exists::new(
                Subquery {
                    subquery: Arc::new(chained_stage_plan(DEFAULT_LIMIT)),
                    outer_ref_columns: vec![],
                    spans: Default::default(),
                },
                false,
            )))
            .unwrap()
            .build()
            .unwrap();
        assert_eq!(plan.inputs().len(), 1);

        let err = on_a_worker_stack(move || pre_serialized(plan).to_serialized_plan())
            .map(|_| ())
            .expect_err("a subquery past the depth limit must not be serialized");
        assert!(
            err.to_string().contains("nested too deeply to execute"),
            "message must name depth as the cause, got: {}",
            err
        );
    }

    /// `SerializedPlan` with the legacy element-by-element encoding of its plan bytes.
    #[derive(Serialize)]
    struct SerializedPlanBefore {
        version: u32,
        logical_plan: Arc<Vec<u8>>,
        schema_snapshot: Arc<SchemaSnapshot>,
        partition_ids_to_execute: Vec<(u64, RowFilter)>,
        inline_table_ids_to_execute: Vec<InlineTableId>,
        trace_obj: Option<String>,
    }

    fn write_blob<S: serde::Serializer>(bytes: &Arc<Vec<u8>>, s: S) -> Result<S::Ok, S::Error> {
        write_plan_bytes(bytes.as_slice(), true, s)
    }

    /// `SerializedPlan` with its plan bytes as a blob whatever the switch says.
    #[derive(Serialize)]
    struct SerializedPlanBlob {
        version: u32,
        #[serde(serialize_with = "write_blob")]
        logical_plan: Arc<Vec<u8>>,
        schema_snapshot: Arc<SchemaSnapshot>,
        partition_ids_to_execute: Vec<(u64, RowFilter)>,
        inline_table_ids_to_execute: Vec<InlineTableId>,
        trace_obj: Option<String>,
    }

    fn to_flexbuffers<T: serde::Serialize>(v: &T) -> Vec<u8> {
        let mut ser = flexbuffers::FlexbufferSerializer::new();
        serde::Serialize::serialize(v, &mut ser).unwrap();
        ser.take_buffer()
    }

    fn from_flexbuffers(buf: &[u8]) -> SerializedPlan {
        serde::Deserialize::deserialize(flexbuffers::Reader::get_root(buf).unwrap()).unwrap()
    }

    #[test]
    fn plan_bytes_are_a_blob_and_read_both_encodings() {
        // Wide and shallow: plan size without recursion depth, which debug builds overflow on.
        let rows = (0..2_000i64).map(|i| vec![lit(i)]).collect::<Vec<_>>();
        let values = LogicalPlanBuilder::values(rows).unwrap().build().unwrap();
        let plan = pre_serialized(values).to_serialized_plan().unwrap();
        let before = SerializedPlanBefore {
            version: plan.version,
            logical_plan: plan.logical_plan.clone(),
            schema_snapshot: plan.schema_snapshot.clone(),
            partition_ids_to_execute: plan.partition_ids_to_execute.clone(),
            inline_table_ids_to_execute: plan.inline_table_ids_to_execute.clone(),
            trace_obj: plan.trace_obj.clone(),
        };
        let plan_bytes = plan.logical_plan.len();

        let mut blob = flexbuffers::FlexbufferSerializer::new();
        write_plan_bytes(plan.logical_plan.as_slice(), true, &mut blob).unwrap();
        let blob = blob.take_buffer();
        assert!(
            blob.len() < plan_bytes + 64,
            "{} plan bytes encoded into {}",
            plan_bytes,
            blob.len()
        );

        let encoded_blob = to_flexbuffers(&SerializedPlanBlob {
            version: plan.version,
            logical_plan: plan.logical_plan.clone(),
            schema_snapshot: plan.schema_snapshot.clone(),
            partition_ids_to_execute: plan.partition_ids_to_execute.clone(),
            inline_table_ids_to_execute: plan.inline_table_ids_to_execute.clone(),
            trace_obj: plan.trace_obj.clone(),
        });
        let encoded = to_flexbuffers(&plan);
        let encoded_before = to_flexbuffers(&before);
        assert!(encoded_before.len() > 2 * plan_bytes);
        if slim_select_plans() {
            assert!(encoded.len() < plan_bytes + 1024);
        } else {
            assert_eq!(encoded, encoded_before);
        }

        assert!(encoded_blob.len() < plan_bytes + 1024);
        for buf in [&encoded_blob, &encoded, &encoded_before] {
            let read = from_flexbuffers(buf);
            assert_eq!(read.logical_plan, plan.logical_plan);
            read.logical_plan(
                HashMap::new(),
                HashMap::new(),
                NoopParquetMetadataCache::new(),
            )
            .unwrap();
        }

        let mut legacy = flexbuffers::FlexbufferSerializer::new();
        write_plan_bytes(plan.logical_plan.as_slice(), false, &mut legacy).unwrap();
        assert_eq!(
            legacy.take_buffer(),
            to_flexbuffers(plan.logical_plan.as_ref()),
            "with slim plans off, plan bytes are encoded as before"
        );

        let ipc = bincode::serialize(&plan).unwrap();
        assert_eq!(ipc, bincode::serialize(&before).unwrap());
        let read: SerializedPlan = bincode::deserialize(&ipc).unwrap();
        assert_eq!(read.logical_plan, plan.logical_plan);
    }

    /// `SerializedPlan` as released nodes read and write it.
    #[derive(Serialize, Deserialize)]
    struct SerializedPlanWithoutVersion {
        logical_plan: Arc<Vec<u8>>,
        schema_snapshot: Arc<SchemaSnapshot>,
        partition_ids_to_execute: Vec<(u64, RowFilter)>,
        inline_table_ids_to_execute: Vec<InlineTableId>,
        trace_obj: Option<String>,
    }

    fn decode(plan: &SerializedPlan) -> Result<LogicalPlan, CubeError> {
        plan.logical_plan(
            HashMap::new(),
            HashMap::new(),
            NoopParquetMetadataCache::new(),
        )
    }

    #[test]
    fn plans_of_another_version_are_refused() {
        let mut plan = pre_serialized(chained_stage_plan(1))
            .to_serialized_plan()
            .unwrap();
        assert_eq!(plan.version, SERIALIZED_PLAN_VERSION);
        decode(&from_flexbuffers(&to_flexbuffers(&plan))).unwrap();

        plan.version = SERIALIZED_PLAN_VERSION + 1;
        let err = decode(&from_flexbuffers(&to_flexbuffers(&plan))).unwrap_err();
        let versions = format!(
            "plan of version {}: this node runs version {}",
            SERIALIZED_PLAN_VERSION + 1,
            SERIALIZED_PLAN_VERSION
        );
        assert!(err.message.contains(&versions), "{}", err.message);
    }

    #[test]
    fn released_nodes_exchange_plans_without_a_version() {
        let plan = pre_serialized(chained_stage_plan(1))
            .to_serialized_plan()
            .unwrap();
        let released: SerializedPlanWithoutVersion = serde::Deserialize::deserialize(
            flexbuffers::Reader::get_root(to_flexbuffers(&plan).as_slice()).unwrap(),
        )
        .unwrap();
        assert_eq!(released.logical_plan, plan.logical_plan);

        let received = from_flexbuffers(&to_flexbuffers(&released));
        assert_eq!(received.version, UNKNOWN_PLAN_VERSION);
        decode(&received).unwrap();
    }

    #[tokio::test]
    async fn workers_refuse_plans_of_another_version_before_downloads() {
        // Reports `cs.tables.deactivated`, which a metastore test asserts on.
        let _exclusive = crate::util::metrics::test_capture::exclusive().await;
        let test = |services: CubeServices| async move {
            for sql in [
                "CREATE SCHEMA s",
                "CREATE TABLE s.t (id int)",
                "INSERT INTO s.t (id) VALUES (1)",
            ] {
                services.sql_service.exec_query(sql).await?;
            }
            let statement = CubeStoreParser::new("SELECT id FROM s.t", None)?.parse_statement()?;
            let CubeStoreStatement::Statement(statement) = statement else {
                panic!("not a query: {:?}", statement)
            };
            let statement = DFStatement::Statement(Box::new(statement));
            let planner = services
                .injector
                .get_service_typed::<dyn QueryPlanner>()
                .await;
            let QueryPlan::Select(plan, _) = planner
                .logical_plan(statement, &InlineTables::new(), None)
                .await?
            else {
                panic!("not a select")
            };
            let partitions = plan.index_snapshots()[0]
                .partitions()
                .iter()
                .map(|p| (p.partition().get_id(), RowFilter::default()))
                .collect();
            let mut plan = plan
                .with_partition_id_to_execute(partitions, Vec::new())?
                .to_serialized_plan()?;

            let files = plan.files_to_download();
            assert!(!files.is_empty());
            let remote_fs = services.injector.get_service_typed::<dyn RemoteFs>().await;
            for (_, file, _, _) in files {
                remote_fs.delete_file(file).await?;
            }

            let params = WorkerPlanningParams {
                worker_partition_count: 1,
                flags: None,
            };
            let errors = async |plan: &SerializedPlan| {
                let mut errors = Vec::new();
                for message in [
                    NetworkMessage::Select(plan.clone(), params),
                    NetworkMessage::ExplainAnalyze(plan.clone(), params),
                ] {
                    let response = services.cluster.process_message_on_worker(message).await;
                    errors.push(response.error().unwrap().message.clone());
                }
                errors
            };
            let is_refusal = |error: &String| error.contains("Can't run a query plan of version");
            let missing_files = errors(&plan).await;
            assert!(!missing_files.iter().any(is_refusal), "{missing_files:?}");
            plan.version = SERIALIZED_PLAN_VERSION + 1;
            let refused = errors(&plan).await;
            assert!(refused.iter().all(is_refusal), "{refused:?}");
            Ok(())
        };
        Config::test("refuse_plans_before_downloads")
            .start_test(test)
            .await;
    }

    /// Plans that a router on DataFusion 46 sends. See the README next to them.
    fn union_plan_of_older_version(name: &str) -> SerializedPlan {
        let path = format!("testing-fixtures/union_plans_df46/{name}.plan");
        from_flexbuffers(&std::fs::read(path).unwrap())
    }

    /// The queries that the plans were made from.
    fn union_queries() -> Vec<(&'static str, &'static str)> {
        include_str!("../../testing-fixtures/union_plans_df46/queries.tsv")
            .lines()
            .map(|line| line.split_once('\t').unwrap())
            .collect()
    }

    /// The tables that the plans carry. The amounts are `first`, `first + 1` and so on.
    fn union_table(id: u64, first: i64) -> InlineTable {
        let columns = vec![
            metastore::Column::new("orders__event".to_string(), ColumnType::String, 0),
            metastore::Column::new("orders__amount".to_string(), ColumnType::Int, 1),
        ];
        let rows = (first..).zip(["view", "click", "view", "buy"]);
        let rows = rows
            .map(|(n, event)| {
                Row::new(vec![
                    TableValue::String(event.to_string()),
                    TableValue::Int(n),
                ])
            })
            .collect();
        let data = Arc::new(DataFrame::new(columns, rows));
        InlineTable::new(id, format!("orders_{id}"), data)
    }

    async fn execute(services: &CubeServices, plan: SerializedPlan) -> Result<Vec<Row>, CubeError> {
        let executor = services
            .injector
            .get_service_typed::<dyn QueryExecutor>()
            .await;
        let (_, batches) = executor
            .execute_router_plan(plan, services.cluster.clone())
            .await?;
        Ok(batches_to_dataframe(batches)?.get_rows().clone())
    }

    fn sorted(rows: &[Row]) -> Vec<Row> {
        let mut rows = rows.to_vec();
        rows.sort_by_key(|row| format!("{row:?}"));
        rows
    }

    fn event_row(event: &str, n: i64) -> Row {
        Row::new(vec![
            TableValue::String(event.to_string()),
            TableValue::Int(n),
        ])
    }

    #[tokio::test]
    async fn unions_of_older_and_current_routers_return_the_same_rows() {
        let config = Config::test("unions_of_older_and_current_routers");
        let test = |services: CubeServices| async move {
            let tables = vec![union_table(1, 1), union_table(2, 11), union_table(3, 21)];
            let context = SqlQueryContext::default().with_inline_tables(&tables);
            for (name, sql) in union_queries() {
                let current = services
                    .sql_service
                    .exec_query_with_context(context.clone(), sql)
                    .await?
                    .collect()
                    .await?;
                let older = execute(&services, union_plan_of_older_version(name)).await?;
                assert!(!older.is_empty(), "{name}");
                if sql.contains("ORDER BY") {
                    assert_eq!(&older, current.get_rows(), "{name}");
                } else {
                    assert_eq!(sorted(&older), sorted(current.get_rows()), "{name}");
                }
            }
            Ok(())
        };
        config.start_test(test).await;
    }

    /// A worker that runs the upper part of a plan sends each worker only the tables it has.
    #[tokio::test]
    async fn unions_of_older_routers_lose_tables_without_partitions() {
        let config = Config::test("unions_of_older_routers_lose_tables");
        let test = |services: CubeServices| async move {
            let pruned = |name: &str, tables: Vec<InlineTableId>| {
                union_plan_of_older_version(name)
                    .to_pre_serialized(
                        HashMap::new(),
                        HashMap::new(),
                        NoopParquetMetadataCache::new(),
                        DEFAULT_LIMIT,
                    )?
                    .with_partition_id_to_execute(Vec::new(), tables)?
                    .to_serialized_plan()
            };
            let without_first = pruned("aggregate", vec![2, 3])?;
            assert_eq!(
                sorted(&execute(&services, without_first).await?),
                vec![
                    event_row("buy", 14 + 24),
                    event_row("click", 12 + 22),
                    event_row("view", 11 + 13 + 21 + 23),
                ]
            );
            let only_last = pruned("aggregate", vec![3])?;
            assert_eq!(
                sorted(&execute(&services, only_last).await?),
                vec![
                    event_row("buy", 24),
                    event_row("click", 22),
                    event_row("view", 21 + 23),
                ]
            );
            let all = union_plan_of_older_version("duplicate_names");
            let unpruned = pruned("duplicate_names", vec![1, 2, 3])?;
            assert_eq!(
                sorted(&execute(&services, unpruned).await?),
                sorted(&execute(&services, all).await?)
            );
            Ok(())
        };
        config.start_test(test).await;
    }

    /// Unions planned by this version have no qualifiers, and stay that way.
    #[tokio::test]
    async fn unions_of_current_routers_keep_their_schemas() {
        let row = |a: i64, b: i64| vec![lit(a), lit(b)];
        let values = |alias: &str, rows| {
            LogicalPlanBuilder::values(rows)
                .unwrap()
                .alias(alias)
                .unwrap()
        };
        let first = values("t1", vec![row(1, 10), row(2, 20)]);
        let second = values("t2", vec![row(3, 30)]).build().unwrap();
        let plan = first
            .union(second)
            .unwrap()
            .filter(col("column1").gt(lit(1i64)))
            .unwrap()
            .project(vec![col("column1").alias("k"), col("column2").alias("n")])
            .unwrap()
            .join_on(
                values("t1", vec![row(2, 200), row(3, 300)])
                    .build()
                    .unwrap(),
                JoinType::Inner,
                vec![col("n").lt(col("t1.column2"))],
            )
            .unwrap()
            .aggregate(vec![col("n")], vec![sum(col("t1.column2"))])
            .unwrap()
            .build()
            .unwrap();

        let decoded = roundtrip(&plan).unwrap();
        assert_eq!(
            decoded.display_indent_schema().to_string(),
            plan.display_indent_schema().to_string()
        );
        let schemas = |plan: &LogicalPlan| {
            let mut schemas = Vec::new();
            plan.apply(|node| {
                schemas.push(node.schema().clone());
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();
            schemas
        };
        assert_eq!(schemas(&decoded), schemas(&plan));
        let n = |n, sum| Row::new(vec![TableValue::Int(n), TableValue::Int(sum)]);
        assert_eq!(sorted(&rows(&decoded).await), vec![n(20, 500), n(30, 500)]);
    }
}
