//! Tells whether two stages return the same rows, by the names of the files that they read. A file
//! of an Iceberg table never changes. One of a Hive table can be replaced under the same name, so
//! the key has its version too, which the split carries as the data sequence number.

use crate::iceberg::broadcast_join::BroadcastJoinExec;
use crate::iceberg::distributed::iceberg_scan;
use crate::iceberg::join_filters::filters_set_by;
use crate::iceberg::spilling_aggregate::SpillingAggregateExec;
use crate::iceberg::spilling_join::SpillingJoinExec;
use crate::iceberg::spilling_sort::SpillingSortExec;
use crate::iceberg::splits::IcebergSplits;
use datafusion::arrow::datatypes::Schema;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::error::{DataFusionError, Result};
use datafusion::physical_expr::expressions::{
    lit, BinaryExpr, CaseExpr, CastExpr, Column, DynamicFilterPhysicalExpr, InListExpr,
    IsNotNullExpr, IsNullExpr, LikeExpr, Literal, NegativeExpr, NotExpr, TryCastExpr,
};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use datafusion::physical_expr_common::physical_expr::is_volatile;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::ExecutionPlan;
use datafusion_distributed::{BroadcastExec, DistributedLeafExec, NetworkBoundaryExt};
use datafusion_proto::physical_plan::to_proto::serialize_physical_expr_with_converter;
use datafusion_proto::physical_plan::{
    AsExecutionPlan, DefaultPhysicalExtensionCodec, PhysicalExtensionCodec,
    PhysicalPlanDecodeContext, PhysicalPlanNodeExt, PhysicalProtoConverterExtension,
};
use datafusion_proto::protobuf::{PhysicalExprNode, PhysicalPlanNode};
use iceberg::scan::FileScanTask;
use sha2::{Digest, Sha256};
use std::cell::OnceCell;
use std::sync::Arc;

/// The steps of a stage without the files and the other stages that they read.
pub struct Steps {
    bytes: Vec<u8>,
    scans: Vec<Scan>,
    /// Filters of the scans that joins in other stages set.
    filters: Vec<ScanFilter>,
}

struct ScanFilter {
    id: u64,
    /// The scan and the columns that it reads.
    place: String,
}

/// A scan with the splits of each task.
struct Scan {
    source: Vec<u8>,
    filters: Vec<Arc<dyn PhysicalExpr>>,
    tasks: Vec<IcebergSplits>,
    /// Keys of these splits, computed on first use.
    keys: OnceCell<Vec<Vec<String>>>,
}

impl Steps {
    /// `None` if another run of the steps may return something else, or if it can't be told.
    pub fn of(plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Self>> {
        if !is_repeatable(plan)? {
            return Ok(None);
        }
        let mut scans = Vec::new();
        let mut is_known = true;
        let mut read = Vec::new();
        let steps = plan
            .clone()
            .transform_down(|mut plan| {
                // One of these can be right below another.
                while let [input] = plan.children().as_slice() {
                    if plan.is::<BroadcastExec>() {
                        // Has no encoded form.
                        let partitions = plan.properties().partitioning.partition_count();
                        read.push(format!("{} {}", plan.name(), partitions));
                    } else if !plan.is::<SpillingJoinExec>()
                        && !plan.is::<SpillingAggregateExec>()
                        && !plan.is::<BroadcastJoinExec>()
                        && !plan.is::<SpillingSortExec>()
                    {
                        break;
                    }
                    // The others use the disk or set a filter for other stages, but return the same.
                    plan = (*input).clone();
                }
                if let Some(boundary) = plan.as_network_boundary() {
                    let partitioning = &boundary.properties().partitioning;
                    read.push(format!("{} {:?}", plan.name(), partitioning));
                } else if let Some(leaf) = plan.downcast_ref::<DistributedLeafExec>() {
                    scans.push(Scan::of(leaf.variants())?);
                } else if iceberg_scan(plan.as_ref()).is_some() {
                    scans.push(Scan::of(std::slice::from_ref(&plan))?);
                } else {
                    return Ok(Transformed::yes(plan));
                }
                Ok(Transformed::yes(
                    Arc::new(EmptyExec::new(plan.schema())) as _
                ))
            })
            .data()?;
        let mut filters = Vec::new();
        for (index, scan) in scans.iter().flatten().enumerate() {
            filters.extend(scan_filters(index, &scan.filters)?);
        }
        let own = filters_set_by(plan)?;
        // The rows that these skip don't get out of this stage either way.
        filters.retain(|filter| !own.contains(&filter.id));
        let scans = scans.into_iter().map(|scan| {
            is_known &= scan.is_some();
            scan
        });
        let scans = scans.flatten().collect::<Vec<_>>();
        let steps =
            StepsConverter.execution_plan_to_proto(&steps, &DefaultPhysicalExtensionCodec {});
        // Steps of this crate can't be encoded this way, such as those that write tables.
        let (true, Ok(steps)) = (is_known, steps) else {
            return Ok(None);
        };
        let mut bytes = read.join("\n").into_bytes();
        steps.try_encode(&mut bytes)?;
        Ok(Some(Self {
            bytes,
            scans,
            filters,
        }))
    }

    /// Filters that others set change what the steps return. `key_of` identifies the values of
    /// each. `None` if it can't tell.
    pub fn with_filters(
        mut self,
        mut key_of: impl FnMut(u64) -> Result<Option<String>>,
    ) -> Result<Option<Self>> {
        for filter in std::mem::take(&mut self.filters) {
            let Some(key) = key_of(filter.id)? else {
                return Ok(None);
            };
            self.bytes = hash(&[&self.bytes, key.as_bytes(), filter.place.as_bytes()]).into();
        }
        Ok(Some(self))
    }

    /// Filters that joins in other stages set.
    pub fn filters(&self) -> impl Iterator<Item = u64> + '_ {
        self.filters.iter().map(|filter| filter.id)
    }

    /// Identifies what all tasks return together.
    pub fn whole_key(&self, inputs: &[String]) -> Result<String> {
        let mut parts = vec![self.bytes.clone()];
        parts.extend(inputs.iter().map(|input| input.clone().into_bytes()));
        for scan in &self.scans {
            let mut keys = scan.keys()?.concat();
            keys.sort();
            parts.push(scan.source.clone());
            parts.push(keys.concat().into_bytes());
        }
        Ok(hash(&parts))
    }

    pub fn steps_key(&self) -> String {
        hash(&[&self.bytes])
    }

    /// Identifies steps that read a single table, without the files, and the splits of each task.
    pub fn parts(&self) -> Result<Option<(String, Vec<Vec<String>>)>> {
        let [scan] = self.scans.as_slice() else {
            return Ok(None);
        };
        let steps = hash(&[b"parts", self.bytes.as_slice(), &scan.source]);
        Ok(Some((steps, scan.keys()?.clone())))
    }

    /// Identifies what a task returns. `inputs` are the stages it reads.
    pub fn key(&self, task: usize, tasks: usize, inputs: &[String]) -> Result<Option<String>> {
        let mut parts = vec![self.bytes.clone()];
        if !inputs.is_empty() {
            // Its part of what the other stages return.
            parts.push(format!("{} of {}", task, tasks).into_bytes());
        }
        parts.extend(inputs.iter().map(|input| input.clone().into_bytes()));
        for scan in &self.scans {
            let Some(keys) = scan.keys()?.get(task) else {
                return Ok(None);
            };
            parts.push(scan.source.clone());
            // Which partition reads a split makes no difference.
            let mut keys = keys.clone();
            keys.sort();
            parts.push(keys.concat().into_bytes());
        }
        Ok(Some(hash(&parts)))
    }
}

/// Encodes steps without the filters that they set while they run.
struct StepsConverter;

impl PhysicalProtoConverterExtension for StepsConverter {
    fn proto_to_execution_plan(
        &self,
        proto: &PhysicalPlanNode,
        ctx: &PhysicalPlanDecodeContext<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.default_proto_to_execution_plan(proto, ctx)
    }

    fn execution_plan_to_proto(
        &self,
        plan: &Arc<dyn ExecutionPlan>,
        codec: &dyn PhysicalExtensionCodec,
    ) -> Result<PhysicalPlanNode> {
        PhysicalPlanNode::try_from_physical_plan_with_converter(plan.clone(), codec, self)
    }

    fn proto_to_physical_expr(
        &self,
        proto: &PhysicalExprNode,
        input_schema: &Schema,
        ctx: &PhysicalPlanDecodeContext<'_>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        self.default_proto_to_physical_expr(proto, input_schema, ctx)
    }

    fn physical_expr_to_proto(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        codec: &dyn PhysicalExtensionCodec,
    ) -> Result<PhysicalExprNode> {
        if expr.is::<DynamicFilterPhysicalExpr>() {
            // Has an id that is new in every query.
            return serialize_physical_expr_with_converter(&lit(true), codec, self);
        }
        serialize_physical_expr_with_converter(expr, codec, self)
    }
}

impl Scan {
    /// `None` for tables that are not in Iceberg and those whose source is not known.
    fn of(tasks: &[Arc<dyn ExecutionPlan>]) -> Result<Option<Self>> {
        let scans = tasks.iter().map(|task| iceberg_scan(task.as_ref()));
        let Some(scans) = scans.collect::<Option<Vec<_>>>() else {
            return Ok(None);
        };
        let Some(source) = scans.iter().find_map(|(_, splits)| splits.source()) else {
            return Ok(None);
        };
        let limits = scans.iter().map(|(source, _)| source.limit());
        let mut limits = limits.collect::<Vec<_>>();
        // The same steps in another number of tasks.
        limits.dedup();
        let mut settings = to_json(&limits)?;
        settings.extend(source);
        // The Iceberg types have more than those of the steps, such as defaults for old files.
        if let Some(file) = scans.iter().find_map(|(_, splits)| splits.first()) {
            let fields = file.project_field_ids().iter();
            let fields = fields.map(|id| file.schema().field_by_id(*id));
            settings.extend(to_json(&fields.collect::<Vec<_>>())?);
        }
        Ok(Some(Self {
            source: settings,
            filters: scans
                .first()
                .map_or(vec![], |(s, _)| s.filters().exprs().to_vec()),
            tasks: scans.into_iter().map(|(_, s)| s.clone()).collect(),
            keys: OnceCell::new(),
        }))
    }

    /// Keys of the splits of each task.
    fn keys(&self) -> Result<&Vec<Vec<String>>> {
        if let Some(keys) = self.keys.get() {
            return Ok(keys);
        }
        let keys = self.tasks.iter().map(|splits| {
            let splits = splits.groups().iter().flatten();
            splits.map(split_key).collect::<Result<Vec<_>>>()
        });
        let keys = keys.collect::<Result<Vec<_>>>()?;
        Ok(self.keys.get_or_init(|| keys))
    }
}

fn scan_filters(scan: usize, filters: &[Arc<dyn PhysicalExpr>]) -> Result<Vec<ScanFilter>> {
    let mut found = Vec::new();
    for filter in filters {
        filter.apply(|expr| {
            let id = expr.expression_id();
            if let Some(id) = id.filter(|_| expr.is::<DynamicFilterPhysicalExpr>()) {
                let columns = expr.children().into_iter().map(|c| c.to_string());
                let columns = columns.collect::<Vec<_>>().join(", ");
                let place = format!("{}: {}", scan, columns);
                found.push(ScanFilter { id, place });
                return Ok(TreeNodeRecursion::Jump);
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
    }
    Ok(found)
}

/// Whether the expressions of all steps give the same for the same row in every query.
fn is_repeatable(plan: &Arc<dyn ExecutionPlan>) -> Result<bool> {
    let mut all = true;
    plan.apply(|plan| {
        if plan.is_network_boundary() {
            // The stage that it reads has a key of its own.
            return Ok(TreeNodeRecursion::Jump);
        }
        if plan.is::<DistributedLeafExec>() || iceberg_scan(plan.as_ref()).is_some() {
            // Their filters are part of the key.
            return Ok(TreeNodeRecursion::Continue);
        }
        // A step can set a filter for the steps below it, to skip rows that it doesn't need. What
        // it returns stays the same. Steps that read such a filter are not repeatable.
        let own = plan.dynamic_expressions_produced();
        let own = own.iter().map(|e| e.expression_id()).collect::<Vec<_>>();
        plan.apply_expressions(&mut |expr| {
            if expr.is::<DynamicFilterPhysicalExpr>() && own.contains(&expr.expression_id()) {
                return Ok(TreeNodeRecursion::Continue);
            }
            all &= !is_volatile(expr) && !expr.exists(|e| Ok(!is_known(e.as_ref())))?;
            Ok(TreeNodeRecursion::Continue)
        })
    })?;
    Ok(all)
}

/// Other expressions can have a state that their serialized form lacks, such as the result of a
/// subquery or a filter that a join sets.
fn is_known(expr: &dyn PhysicalExpr) -> bool {
    expr.is::<Column>()
        || expr.is::<Literal>()
        || expr.is::<BinaryExpr>()
        || expr.is::<CaseExpr>()
        || expr.is::<CastExpr>()
        || expr.is::<TryCastExpr>()
        || expr.is::<InListExpr>()
        || expr.is::<IsNullExpr>()
        || expr.is::<IsNotNullExpr>()
        || expr.is::<LikeExpr>()
        || expr.is::<NegativeExpr>()
        || expr.is::<NotExpr>()
        || expr.is::<ScalarFunctionExpr>()
}

/// Identifies the rows of a part of a file that are not deleted.
pub fn split_key(split: &FileScanTask) -> Result<String> {
    // Planning gives the deletes in no fixed order.
    let deletes = split.deletes().iter().map(to_json);
    let mut deletes = deletes.collect::<Result<Vec<_>>>()?;
    deletes.sort();
    let part = to_json(&(
        split.data_file_path(),
        split.file_size_in_bytes(),
        split.start(),
        split.length(),
        split.first_row_id(),
        split.data_sequence_number(),
        split.project_field_ids(),
        split.predicate(),
    ))?;
    let partition = to_json(&(
        split.partition_spec(),
        split.unified_partition_type(),
        split.name_mapping(),
    ))?;
    // Has no serialized form.
    let values = format!("{:?}", split.partition()).into_bytes();
    let mut parts = vec![part, partition, values];
    parts.extend(deletes);
    Ok(hash(&parts))
}

fn to_json(value: &(impl serde::Serialize + ?Sized)) -> Result<Vec<u8>> {
    serde_json::to_vec(value).map_err(|e| DataFusionError::External(Box::new(e)))
}

pub fn hash(parts: &[impl AsRef<[u8]>]) -> String {
    let mut hasher = Sha256::new();
    // Files stay when Cube Store is updated, and other versions may compute something else.
    for part in [crate::VERSION.as_bytes()]
        .into_iter()
        .chain(parts.iter().map(|p| p.as_ref()))
    {
        hasher.update((part.len() as u64).to_le_bytes());
        hasher.update(part);
    }
    format!("{:x}", hasher.finalize())
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::error::DataFusionError;
    use datafusion::physical_expr::expressions::Column;

    #[test]
    fn parts_of_keys_do_not_run_together() {
        assert_ne!(hash(&["ab", "c"]), hash(&["a", "bc"]));
        assert_eq!(hash(&["ab", "c"]), hash(&["ab", "c"]));
    }

    #[test]
    fn the_same_filter_differs_by_scan() -> Result<()> {
        let column = Arc::new(Column::new("id", 0)) as Arc<dyn PhysicalExpr>;
        let filter = DynamicFilterPhysicalExpr::new(vec![column], lit(true));
        let filters = [Arc::new(filter) as Arc<dyn PhysicalExpr>];
        let of_scan = |scan| Ok::<_, DataFusionError>(scan_filters(scan, &filters)?.remove(0));
        let (first, second) = (of_scan(0)?, of_scan(1)?);
        assert_eq!(first.id, second.id);
        assert_ne!(first.place, second.place);
        Ok(())
    }
}
