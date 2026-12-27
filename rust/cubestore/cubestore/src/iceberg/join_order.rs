use crate::iceberg::estimates::{
    distinct, distinct_keys, join_filter_part, kept_keys, matched_part, rest, rows,
    statistics_registry, table_rows, width,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{ColumnStatistics, JoinSide, JoinType, NullEquality};
use datafusion::config::ConfigOptions;
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{
    BinaryExpr, CastExpr, Column, IsNotNullExpr, IsNullExpr, Literal, NotExpr, TryCastExpr,
};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr_common::physical_expr::is_volatile;
use datafusion::physical_optimizer::{
    ConfigOnlyContext, PhysicalOptimizerContext, PhysicalOptimizerRule,
};
use datafusion::physical_plan::joins::utils::{ColumnIndex, JoinFilter};
use datafusion::physical_plan::joins::{HashJoinExec, HashJoinExecBuilder};
use datafusion::physical_plan::operator_statistics::StatisticsRegistry;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::ExecutionPlan;
use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::Arc;

/// Up to this many inputs, all orders are compared. That takes 3 times longer for each one more.
const MAX_COMPARED_INPUTS: usize = 10;
/// The part of the cost of the order in the query that another one may have. Estimates are rough,
/// and whoever wrote the query may know better.
const WORTHWHILE_COST: f64 = 0.8;
/// What a row costs besides its values, in bytes.
const ROW_SIZE: f64 = 16.0;
/// How much more it costs to put a byte into a hash table than to look one up there.
const BUILD_COST: f64 = 3.0;

/// Joins tables in the order that is estimated to have the smallest intermediate results. Only
/// joins on equal columns move, if they are inner joins or come from `IN` or `EXISTS`. Each result
/// of other joins stays together, like a table.
#[derive(Debug)]
pub struct JoinOrder;

impl PhysicalOptimizerRule for JoinOrder {
    fn name(&self) -> &str {
        "JoinOrder"
    }

    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.optimize_with_context(plan, &ConfigOnlyContext::new(config))
    }

    fn optimize_with_context(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        context: &dyn PhysicalOptimizerContext,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let default = statistics_registry();
        let registry = context.statistics_registry().unwrap_or(&default);
        let options = &context.config_options().optimizer;
        let broadcast_size = options.hash_join_single_partition_threshold as f64;
        plan.transform_up(|plan| {
            Ok(match reorder(&plan, registry, broadcast_size)? {
                Some(reordered) => Transformed::yes(reordered),
                None => Transformed::no(plan),
            })
        })
        .data()
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Changes the order of the joins that `plan` ends with. Those further down have theirs already.
fn reorder(
    plan: &Arc<dyn ExecutionPlan>,
    registry: &StatisticsRegistry,
    broadcast_size: f64,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    if movable_join(plan.as_ref()).is_none() {
        return Ok(None);
    }
    let mut joins = Joins::default();
    let Some((order, output)) = joins.collect(plan)? else {
        return Ok(None);
    };
    // Joins of two inputs have only sides to choose, which happens later.
    if joins.inputs.len() < 3 || joins.inputs.len() > Inputs::BITS as usize {
        return Ok(None);
    }
    let Some(sizes) = Sizes::estimate(&joins, &output, registry, broadcast_size)? else {
        return Ok(None);
    };
    let best = sizes.best_order(joins.inputs.len());
    if sizes.cost(&best) >= sizes.cost(&order) * WORTHWHILE_COST {
        return Ok(None);
    }
    joins.build(&best, &output, &sizes, plan).map(Some)
}

fn movable_join(plan: &dyn ExecutionPlan) -> Option<&HashJoinExec> {
    let is_column = |key: &Arc<dyn PhysicalExpr>| key.is::<Column>();
    plan.downcast_ref::<HashJoinExec>().filter(|join| {
        let is_inner = *join.join_type() == JoinType::Inner;
        (is_inner || kept_side(join).is_some())
            && join.null_equality() == NullEquality::NullEqualsNothing
            && join.fetch().is_none()
            && !join.on().is_empty()
            && join.on().iter().all(|(l, r)| is_column(l) && is_column(r))
            && join.filter().is_none_or(|filter| {
                let sides = filter.column_indices().iter().map(|used| used.side);
                // A filter of one side belongs to no step of another order.
                let has_both = sides.clone().any(|side| side == JoinSide::Left)
                    && sides.clone().any(|side| side == JoinSide::Right);
                (has_both || !is_inner) && can_move(filter.expression(), filter.schema())
            })
    })
}

/// The side whose rows a join for `IN` or `EXISTS`, or their opposites, returns or drops.
fn kept_side(join: &HashJoinExec) -> Option<JoinSide> {
    match join.join_type() {
        // `NOT IN` returns nothing if the other side has a NULL, so its place matters.
        _ if join.null_aware => None,
        JoinType::LeftSemi | JoinType::LeftAnti => Some(JoinSide::Left),
        JoinType::RightSemi | JoinType::RightAnti => Some(JoinSide::Right),
        _ => None,
    }
}

/// Whether an expression can see other rows than in the order of the query. It would fail the
/// query if it fails for one that another join drops.
fn can_move(expr: &Arc<dyn PhysicalExpr>, schema: &Schema) -> bool {
    !is_volatile(expr) && never_fails(expr, schema)
}

fn never_fails(expr: &Arc<dyn PhysicalExpr>, schema: &Schema) -> bool {
    let type_of = |expr: &Arc<dyn PhysicalExpr>| expr.data_type(schema);
    let is_safe = if let Some(binary) = expr.downcast_ref::<BinaryExpr>() {
        match binary.op() {
            Operator::And | Operator::Or => true,
            Operator::Eq | Operator::NotEq => true,
            Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq => true,
            Operator::IsDistinctFrom | Operator::IsNotDistinctFrom => true,
            // These wrap around, unlike those of decimals.
            Operator::Plus | Operator::Minus | Operator::Multiply => {
                let is_plain =
                    |expr| type_of(expr).is_ok_and(|t| t.is_integer() || t.is_floating());
                is_plain(binary.left()) && is_plain(binary.right())
            }
            _ => false,
        }
    } else if let Some(cast) = expr.downcast_ref::<CastExpr>() {
        cast.cast_options().safe
            || type_of(cast.expr()).is_ok_and(|from| is_widening(&from, cast.cast_type()))
    } else {
        expr.is::<Column>()
            || expr.is::<Literal>()
            || expr.is::<TryCastExpr>()
            || expr.is::<IsNullExpr>()
            || expr.is::<IsNotNullExpr>()
            || expr.is::<NotExpr>()
    };
    is_safe && expr.children().into_iter().all(|e| never_fails(e, schema))
}

/// Whether every value of a type has one in the other.
fn is_widening(from: &DataType, to: &DataType) -> bool {
    match (from, to) {
        (DataType::Decimal128(p, s), DataType::Decimal128(to_p, to_s)) => {
            let whole = |p: &u8, s: &i8| i16::from(*p) - i16::from(*s);
            to_s >= s && whole(to_p, to_s) >= whole(p, s)
        }
        (DataType::Int32, DataType::Decimal128(p, s)) => i16::from(*p) - i16::from(*s) >= 10,
        (DataType::Int64, DataType::Decimal128(p, s)) => i16::from(*p) - i16::from(*s) >= 19,
        (DataType::Timestamp(_, None), DataType::Date32) => true,
        (from, DataType::Float32 | DataType::Float64) if from.is_integer() => true,
        (DataType::Float32, DataType::Float64) => true,
        _ => CastExpr::check_bigger_cast(to, from),
    }
}

/// A set of inputs, a bit for each.
type Inputs = u64;

fn contains(inputs: Inputs, input: usize) -> bool {
    inputs & (1 << input) != 0
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct InputColumn {
    input: usize,
    index: usize,
}

#[derive(Debug, Clone, PartialEq)]
enum Order {
    Input(usize),
    Join(Box<Order>, Box<Order>),
}

impl Order {
    fn inputs(&self) -> Inputs {
        match self {
            Order::Input(input) => 1 << input,
            Order::Join(left, right) => left.inputs() | right.inputs(),
        }
    }
}

struct Input {
    plan: Arc<dyn ExecutionPlan>,
    /// Columns that a step between the joins computed from this input.
    computed: Vec<ProjectionExpr>,
}

impl Input {
    /// The input with its computed columns.
    fn plan(&self) -> Result<Arc<dyn ExecutionPlan>> {
        if self.computed.is_empty() {
            return Ok(self.plan.clone());
        }
        let schema = self.plan.schema();
        let own = schema.fields().iter().enumerate();
        let own = own.map(|(index, field)| column(field.name(), index));
        let columns = own.chain(self.computed.iter().cloned());
        let plan = ProjectionExec::try_new(columns.collect::<Vec<_>>(), self.plan.clone())?;
        Ok(Arc::new(plan))
    }
}

fn column(name: &str, index: usize) -> ProjectionExpr {
    ProjectionExpr {
        expr: Arc::new(Column::new(name, index)),
        alias: name.to_string(),
    }
}

struct Filter {
    filter: JoinFilter,
    columns: Vec<InputColumn>,
}

impl Filter {
    fn inputs(&self) -> Inputs {
        let inputs = self.columns.iter().map(|column| 1 << column.input);
        inputs.fold(0, |all: Inputs, input: Inputs| all | input)
    }
}

/// An input that only decides which rows of others stay, as those of `IN` and `EXISTS` do. None of
/// its columns are returned. It can be joined as soon as all columns that it is compared with are
/// there, or others that have to be equal to them: rows that it would drop go either way.
struct Check {
    input: usize,
    /// Whether rows without a match stay, instead of those with one.
    is_anti: bool,
    /// Columns to check, each with the one of this input that it is compared with.
    keys: Vec<(InputColumn, InputColumn)>,
    filter: Option<Filter>,
}

/// Joins next to each other, whose order can change.
#[derive(Default)]
struct Joins {
    inputs: Vec<Input>,
    /// Columns that have to be equal.
    equal: Vec<(InputColumn, InputColumn)>,
    filters: Vec<Filter>,
    checks: Vec<Check>,
}

impl Joins {
    /// Takes a join apart. Returns the order of its inputs, and where its columns come from.
    fn collect(
        &mut self,
        plan: &Arc<dyn ExecutionPlan>,
    ) -> Result<Option<(Order, Vec<InputColumn>)>> {
        if let Some(join) = movable_join(plan.as_ref()) {
            let kept = kept_side(join);
            // What is on the side that only checks keeps its own order.
            let mut collect = |plan, side| match kept {
                Some(kept) if kept != side => Ok(self.add(plan)),
                _ => self.collect_or_add(plan),
            };
            let (left_order, mut left) = collect(join.left(), JoinSide::Left)?;
            let (right_order, mut right) = collect(join.right(), JoinSide::Right)?;
            let mut keys = Vec::with_capacity(join.on().len());
            for (left_key, right_key) in join.on() {
                let key = |key: &Arc<dyn PhysicalExpr>, columns: &[InputColumn]| {
                    let index = key.downcast_ref::<Column>()?.index();
                    columns.get(index).copied()
                };
                match (key(left_key, &left), key(right_key, &right)) {
                    (Some(left), Some(right)) => keys.push((left, right)),
                    _ => return internal("a join key is not a column of its input"),
                }
            }
            let filter = join.filter().map(|filter| {
                let used = filter.column_indices().iter().map(|used| match used.side {
                    JoinSide::Left => left[used.index],
                    _ => right[used.index],
                });
                Filter {
                    columns: used.collect(),
                    filter: filter.clone(),
                }
            });
            let mut columns = match kept {
                None => {
                    self.equal.extend(keys);
                    self.filters.extend(filter);
                    left.append(&mut right);
                    left
                }
                Some(side) => {
                    let is_left = side == JoinSide::Left;
                    let (columns, order) = match is_left {
                        true => (left, &right_order),
                        false => (right, &left_order),
                    };
                    if !is_left {
                        keys.iter_mut().for_each(|(l, r)| std::mem::swap(l, r));
                    }
                    let Order::Input(input) = order else {
                        return internal("a side that only checks is not a single input");
                    };
                    self.checks.push(Check {
                        input: *input,
                        is_anti: matches!(
                            join.join_type(),
                            JoinType::LeftAnti | JoinType::RightAnti
                        ),
                        keys,
                        filter,
                    });
                    columns
                }
            };
            if let Some(projection) = &join.projection {
                columns = projection.iter().map(|index| columns[*index]).collect();
            }
            let order = Order::Join(Box::new(left_order), Box::new(right_order));
            return Ok(Some((order, columns)));
        }
        let Some(projection) = plan.downcast_ref::<ProjectionExec>() else {
            return Ok(None);
        };
        let known = (
            self.inputs.len(),
            self.equal.len(),
            self.filters.len(),
            self.checks.len(),
        );
        if let Some((order, columns)) = self.collect(projection.input())? {
            let projected = projection
                .expr()
                .iter()
                .map(|expr| self.compute(expr, &columns, &projection.input().schema()))
                .collect::<Result<Option<Vec<_>>>>()?;
            if let Some(projected) = projected {
                return Ok(Some((order, projected)));
            }
            self.inputs.truncate(known.0);
            self.equal.truncate(known.1);
            self.filters.truncate(known.2);
            self.checks.truncate(known.3);
        }
        Ok(None)
    }

    fn collect_or_add(
        &mut self,
        plan: &Arc<dyn ExecutionPlan>,
    ) -> Result<(Order, Vec<InputColumn>)> {
        if let Some(collected) = self.collect(plan)? {
            return Ok(collected);
        }
        Ok(self.add(plan))
    }

    fn add(&mut self, plan: &Arc<dyn ExecutionPlan>) -> (Order, Vec<InputColumn>) {
        let input = self.inputs.len();
        self.inputs.push(Input {
            plan: plan.clone(),
            computed: Vec::new(),
        });
        let columns = 0..plan.schema().fields().len();
        let columns = columns.map(|index| InputColumn { input, index });
        (Order::Input(input), columns.collect())
    }

    /// Finds a column of a projection, or adds it to the input that it is computed from. Returns
    /// `None` if that isn't a single one, or if the expression has to stay where it is.
    fn compute(
        &mut self,
        projected: &ProjectionExpr,
        columns: &[InputColumn],
        schema: &Schema,
    ) -> Result<Option<InputColumn>> {
        if let Some(column) = projected.expr.downcast_ref::<Column>() {
            return Ok(columns.get(column.index()).copied());
        }
        if !can_move(&projected.expr, schema) {
            return Ok(None);
        }
        let mut input = None;
        let mut is_single = true;
        let expr = projected.expr.clone().transform_down(|expr| {
            let Some(column) = expr.downcast_ref::<Column>() else {
                return Ok(Transformed::no(expr));
            };
            let from = columns[column.index()];
            is_single &= *input.get_or_insert(from.input) == from.input;
            // Steps between the joins can have changed its name.
            let schema = self.inputs[from.input].plan.schema();
            let Some(field) = schema.fields().get(from.index) else {
                // Computed from others itself.
                is_single = false;
                return Ok(Transformed::no(expr));
            };
            let column = Column::new(field.name(), from.index);
            Ok(Transformed::yes(Arc::new(column) as _))
        });
        let expr = expr.data()?;
        let Some(input) = input.filter(|_| is_single) else {
            return Ok(None);
        };
        let Input { plan, computed } = &mut self.inputs[input];
        let index = plan.schema().fields().len() + computed.len();
        computed.push(ProjectionExpr {
            expr,
            alias: projected.alias.clone(),
        });
        Ok(Some(InputColumn { input, index }))
    }

    /// Sets of columns that are all equal. Any two of a set can join their inputs.
    fn equal_columns(&self) -> Vec<Vec<InputColumn>> {
        let mut sets = Vec::<Vec<InputColumn>>::new();
        for (left, right) in &self.equal {
            let (mut joined, others) = sets
                .into_iter()
                .partition::<Vec<_>, _>(|set| set.contains(left) || set.contains(right));
            joined.push(vec![*left, *right]);
            let mut joined = joined.concat();
            joined.sort();
            joined.dedup();
            sets = others;
            sets.push(joined);
        }
        let mut result = Vec::new();
        for set in sets {
            if set.windows(2).all(|pair| pair[0].input != pair[1].input) {
                result.push(set);
                continue;
            }
            // Nothing would compare the two columns of the same input, so each pair stays.
            for (left, right) in self.equal.iter().filter(|(left, _)| set.contains(left)) {
                let pair = vec![*left.min(right), *left.max(right)];
                if !result.contains(&pair) {
                    result.push(pair);
                }
            }
        }
        result
    }

    /// Joins the inputs in another order. The columns stay those of `replaced`.
    fn build(
        &self,
        order: &Order,
        output: &[InputColumn],
        sizes: &Sizes,
        replaced: &Arc<dyn ExecutionPlan>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let (plan, columns) = self.build_joins(order, sizes)?;
        let schema = replaced.schema();
        let output = output.iter().zip(schema.fields()).map(|(from, field)| {
            let index = position(&columns, from)?;
            Ok(ProjectionExpr {
                expr: Arc::new(Column::new(plan.schema().field(index).name(), index)),
                alias: field.name().clone(),
            })
        });
        let output = output.collect::<Result<Vec<_>>>()?;
        let plan = ProjectionExec::try_new_with_schema_metadata(output, plan, &schema)?;
        Ok(Arc::new(plan))
    }

    fn build_joins(
        &self,
        order: &Order,
        sizes: &Sizes,
    ) -> Result<(Arc<dyn ExecutionPlan>, Vec<InputColumn>)> {
        let (left, right) = match order {
            Order::Input(input) => {
                let plan = self.inputs[*input].plan()?;
                let columns = 0..plan.schema().fields().len();
                let columns = columns.map(|index| InputColumn {
                    input: *input,
                    index,
                });
                return Ok((plan, columns.collect()));
            }
            // The hash table is made of the left side.
            Order::Join(a, b) if sizes.bytes(a.inputs()) <= sizes.bytes(b.inputs()) => (a, b),
            Order::Join(a, b) => (b, a),
        };
        let (left_inputs, right_inputs) = (left.inputs(), right.inputs());
        let inputs = left_inputs | right_inputs;
        let (left, left_columns) = self.build_joins(left, sizes)?;
        let (right, right_columns) = self.build_joins(right, sizes)?;
        let check_in = |inputs| self.checks.iter().position(|c| 1 << c.input == inputs);
        let (check, is_left_checked) = match (check_in(left_inputs), check_in(right_inputs)) {
            (Some(check), _) => (Some(check), false),
            (None, check) => (check, true),
        };
        let join_type = match check.map(|check| self.checks[check].is_anti) {
            None => JoinType::Inner,
            Some(false) if is_left_checked => JoinType::LeftSemi,
            Some(false) => JoinType::RightSemi,
            Some(true) if is_left_checked => JoinType::LeftAnti,
            Some(true) => JoinType::RightAnti,
        };
        let on = match check {
            None => sizes
                .equal
                .iter()
                .filter_map(|set| Some((first_of(set, left_inputs)?, first_of(set, right_inputs)?)))
                .collect::<Vec<_>>(),
            Some(check) => {
                let checked = sizes.checks[check].keys.iter();
                let checked = checked.map(|set| first_of(set, inputs));
                let own = self.checks[check].keys.iter().map(|(_, own)| *own);
                let keys = checked.zip(own).map(|(checked, own)| match checked {
                    Some(checked) if is_left_checked => Ok((checked, own)),
                    Some(checked) => Ok((own, checked)),
                    None => internal("a column to check is missing"),
                });
                keys.collect::<Result<_>>()?
            }
        };
        let on = on
            .into_iter()
            .map(|(left_key, right_key)| {
                Ok((
                    column_of(&left, &left_columns, left_key)?,
                    column_of(&right, &right_columns, right_key)?,
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        let filters = match check {
            None => {
                let filters = self.filters.iter().filter(|filter| {
                    let is_in = |inputs: Inputs| filter.inputs() & !inputs == 0;
                    is_in(inputs) && !is_in(left_inputs) && !is_in(right_inputs)
                });
                filters.collect::<Vec<_>>()
            }
            Some(check) => self.checks[check].filter.iter().collect(),
        };
        let filter = join_filter(
            &filters,
            (&left_columns, &left.schema()),
            (&right_columns, &right.schema()),
        )?;
        let columns = match (check, is_left_checked) {
            (None, _) => [left_columns, right_columns].concat(),
            (Some(_), true) => left_columns,
            (Some(_), false) => right_columns,
        };
        let is_needed = |column: &&usize| sizes.is_needed(inputs, columns[**column]);
        let all = (0..columns.len()).collect::<Vec<_>>();
        let mut needed = all.iter().filter(is_needed).copied().collect::<Vec<_>>();
        if needed.is_empty() {
            needed.push(0);
        }
        let columns = needed.iter().map(|index| columns[*index]).collect();
        let join = HashJoinExecBuilder::new(left, right, on, join_type)
            .with_filter(filter)
            .with_projection((needed != all).then_some(needed))
            .build_exec()?;
        Ok((join, columns))
    }
}

fn internal<T>(message: &str) -> Result<T> {
    let message = format!("Unable to order joins: {}", message);
    Err(DataFusionError::Internal(message))
}

fn position(columns: &[InputColumn], column: &InputColumn) -> Result<usize> {
    match columns.iter().position(|c| c == column) {
        Some(index) => Ok(index),
        None => internal("a column is missing"),
    }
}

fn first_of(set: &[InputColumn], inputs: Inputs) -> Option<InputColumn> {
    set.iter().find(|c| contains(inputs, c.input)).copied()
}

fn column_of(
    plan: &Arc<dyn ExecutionPlan>,
    columns: &[InputColumn],
    column: InputColumn,
) -> Result<Arc<dyn PhysicalExpr>> {
    let index = position(columns, &column)?;
    let schema = plan.schema();
    Ok(Arc::new(Column::new(schema.field(index).name(), index)))
}

type Side<'a> = (&'a [InputColumn], &'a Schema);

/// One filter that has the conditions of all.
fn join_filter(filters: &[&Filter], left: Side, right: Side) -> Result<Option<JoinFilter>> {
    let mut used = Vec::new();
    let mut fields = Vec::<Field>::new();
    let mut conditions = Vec::new();
    for filter in filters {
        let offset = used.len();
        for (column, field) in filter.columns.iter().zip(filter.filter.schema().fields()) {
            let find = |(columns, _): Side| columns.iter().position(|c| c == column);
            used.push(match (find(left), find(right)) {
                (Some(index), _) => ColumnIndex {
                    index,
                    side: JoinSide::Left,
                },
                (None, Some(index)) => ColumnIndex {
                    index,
                    side: JoinSide::Right,
                },
                (None, None) => return internal("a column of a filter is missing"),
            });
            fields.push(field.as_ref().clone());
        }
        let condition = filter.filter.expression().clone();
        let condition = condition.transform_down(|expr| {
            Ok(match expr.downcast_ref::<Column>() {
                Some(column) => {
                    let column = Column::new(column.name(), column.index() + offset);
                    Transformed::yes(Arc::new(column) as _)
                }
                None => Transformed::no(expr),
            })
        });
        conditions.push(condition.data()?);
    }
    if conditions.is_empty() {
        return Ok(None);
    }
    let condition = datafusion::physical_expr::conjunction(conditions);
    let schema = Arc::new(Schema::new(fields));
    Ok(Some(JoinFilter::new(condition, used, schema)))
}

struct InputSize {
    rows: f64,
    table_rows: f64,
    columns: Vec<ColumnStatistics>,
    widths: Vec<f64>,
}

/// What an input does that only decides which rows of others stay.
struct CheckSize {
    input: usize,
    /// For each column to check, all that have to be equal to it.
    keys: Vec<Vec<InputColumn>>,
    filter_columns: Vec<InputColumn>,
    /// The part of the rows that it keeps.
    kept: f64,
}

impl CheckSize {
    /// Whether `inputs` have all columns that are compared.
    fn can_check(&self, inputs: Inputs) -> bool {
        self.keys.iter().all(|set| first_of(set, inputs).is_some())
            && self
                .filter_columns
                .iter()
                .all(|c| contains(inputs, c.input))
    }
}

/// Sizes of the results of joins. That of the same inputs is the same in every order.
struct Sizes {
    inputs: Vec<InputSize>,
    equal: Vec<Vec<InputColumn>>,
    /// Inputs of filters, and the parts of the rows that these keep.
    filters: Vec<(Inputs, f64)>,
    filter_columns: Vec<(Inputs, Vec<InputColumn>)>,
    checks: Vec<CheckSize>,
    output: Vec<InputColumn>,
    broadcast_size: f64,
    known: RefCell<HashMap<Inputs, f64>>,
}

impl Sizes {
    /// Returns `None` if the size of an input isn't known.
    fn estimate(
        joins: &Joins,
        output: &[InputColumn],
        registry: &StatisticsRegistry,
        broadcast_size: f64,
    ) -> Result<Option<Self>> {
        let mut inputs = Vec::with_capacity(joins.inputs.len());
        let mut kept = vec![1.0; joins.checks.len()];
        for input in &joins.inputs {
            let plan = input.plan()?;
            let statistics = registry.compute(plan.as_ref())?;
            let (Some(rows), Some(table_rows)) = (rows(statistics.base()), table_rows(&statistics))
            else {
                return Ok(None);
            };
            for (check, kept) in joins.checks.iter().zip(&mut kept) {
                if check.input == inputs.len() {
                    let keys = check.keys.iter().map(|(_, own)| Some(own.index));
                    *kept = kept_keys(&statistics, &keys.collect::<Vec<_>>());
                }
            }
            let columns = statistics.base().column_statistics.clone();
            let schema = plan.schema();
            let types = schema.fields().iter().map(|field| field.data_type());
            let widths = types
                .zip(&columns)
                .map(|(data_type, column): (&DataType, _)| width(column, data_type, rows))
                .collect();
            inputs.push(InputSize {
                rows,
                table_rows,
                columns,
                widths,
            });
        }
        let filter_part = |filter: &Filter| {
            let columns = filter.columns.iter().map(|column| {
                let columns = &inputs[column.input].columns;
                columns.get(column.index).cloned().unwrap_or_default()
            });
            join_filter_part(&filter.filter, &columns.collect::<Vec<_>>())
        };
        let filters = joins.filters.iter();
        let filters = filters.map(|filter| (filter.inputs(), filter_part(filter)));
        let filters = filters.collect();
        let equal = joins.equal_columns();
        let checks = joins.checks.iter().zip(kept).map(|(check, kept)| {
            let count = |column: &InputColumn| {
                let columns = &inputs[column.input].columns;
                columns.get(column.index).and_then(distinct)
            };
            let counts = check.keys.iter();
            let counts = counts.map(|(checked, own)| (count(checked), count(own)));
            let has_counts = counts.clone().any(|(l, r)| l.is_some() && r.is_some());
            let matched =
                matched_part(counts).min(kept) * check.filter.as_ref().map_or(1.0, filter_part);
            let keys = check.keys.iter().map(|(checked, _)| {
                let sets = equal.iter().filter(|set| set.contains(checked));
                let mut columns = sets.flatten().copied().collect::<Vec<_>>();
                columns.push(*checked);
                columns.sort();
                columns.dedup();
                columns
            });
            let columns = check.filter.iter().flat_map(|filter| &filter.columns);
            CheckSize {
                input: check.input,
                keys: keys.collect(),
                filter_columns: columns
                    .filter(|column| column.input != check.input)
                    .copied()
                    .collect(),
                kept: match check.is_anti {
                    false => matched,
                    true if has_counts || kept < 1.0 => rest(matched),
                    // Nothing says that rows have a match, so nothing says that any are dropped.
                    true => 1.0,
                },
            }
        });
        let checks = checks.collect();
        let filter_columns = joins.filters.iter();
        let filter_columns = filter_columns.map(|filter| (filter.inputs(), filter.columns.clone()));
        Ok(Some(Self {
            inputs,
            equal,
            checks,
            filters,
            filter_columns: filter_columns.collect(),
            output: output.to_vec(),
            broadcast_size,
            known: Default::default(),
        }))
    }

    /// Whether something reads the column after `inputs` are joined.
    fn is_needed(&self, inputs: Inputs, column: InputColumn) -> bool {
        if self.is_check(column.input) {
            return inputs == 1 << column.input;
        }
        let is_partly_in = |all: Inputs| all & !inputs != 0;
        let mut later = self.checks.iter().filter(|c| !contains(inputs, c.input));
        let is_checked = later.any(|check| {
            let mut keys = check.keys.iter();
            keys.any(|set| first_of(set, inputs) == Some(column))
                || check.filter_columns.contains(&column)
        });
        is_checked
            || self.output.contains(&column)
            || self.equal.iter().any(|set| {
                first_of(set, inputs) == Some(column)
                    && set.iter().any(|other| !contains(inputs, other.input))
            })
            || self
                .filter_columns
                .iter()
                .any(|(all, columns)| is_partly_in(*all) && columns.contains(&column))
    }

    fn is_check(&self, input: usize) -> bool {
        self.checks.iter().any(|check| check.input == input)
    }

    /// The size of the result of joining `inputs`.
    fn bytes(&self, inputs: Inputs) -> f64 {
        if let Some(bytes) = self.known.borrow().get(&inputs) {
            return *bytes;
        }
        let mut row_size = ROW_SIZE;
        for (input, size) in self.inputs.iter().enumerate() {
            if contains(inputs, input) {
                for (index, width) in size.widths.iter().enumerate() {
                    if self.is_needed(inputs, InputColumn { input, index }) {
                        row_size += width;
                    }
                }
            }
        }
        let bytes = self.rows(inputs).max(1.0) * row_size;
        self.known.borrow_mut().insert(inputs, bytes);
        bytes
    }

    /// Adds one input after another to the largest one, which mostly has the facts.
    fn rows(&self, inputs: Inputs) -> f64 {
        if inputs.is_power_of_two() {
            return self.inputs[inputs.trailing_zeros() as usize].rows;
        }
        let mut kept = 1.0;
        let all = inputs;
        let mut inputs = inputs;
        for check in self.checks.iter().filter(|c| contains(all, c.input)) {
            kept *= check.kept;
            inputs &= !(1 << check.input);
        }
        let mut rows = kept;
        let mut joined: Inputs = 0;
        while joined != inputs {
            let rest = (0..self.inputs.len()).filter(|i| contains(inputs & !joined, *i));
            let is_connected = |input: &usize| self.are_connected(joined, 1 << input);
            let largest = |a: usize, b: usize| {
                if self.inputs[b].rows > self.inputs[a].rows {
                    b
                } else {
                    a
                }
            };
            let next = rest.clone().filter(is_connected).reduce(largest);
            let Some(next) = next.or_else(|| rest.reduce(largest)) else {
                break;
            };
            rows *= self.inputs[next].rows / self.distinct_keys(joined, next);
            joined |= 1 << next;
        }
        let filters = self.filters.iter().filter(|(all, _)| all & !inputs == 0);
        rows * filters.map(|(_, part)| part).product::<f64>()
    }

    /// How many different keys there are to join `next` by.
    fn distinct_keys(&self, joined: Inputs, next: usize) -> f64 {
        let mut sets = self.equal.iter().collect::<Vec<_>>();
        sets.retain(|set| first_of(set, joined).is_some() && first_of(set, 1 << next).is_some());
        let mut keys = 1.0;
        while !sets.is_empty() {
            // Only columns of the same input are parts of one key. Others are independent.
            let has = |set: &[InputColumn], input: usize| set.iter().any(|c| c.input == input);
            let count = |input: usize| sets.iter().filter(|set| has(set, input)).count();
            let candidates = (0..self.inputs.len()).filter(|input| contains(joined, *input));
            let other = candidates.reduce(|a, b| if count(b) > count(a) { b } else { a });
            let Some(other) = other else { break };
            let (parts, rest) = sets
                .into_iter()
                .partition::<Vec<_>, _>(|set| has(set, other));
            sets = rest;
            let distinct_in = |set: &[InputColumn], inputs: Inputs| {
                let columns = set.iter().filter(|c| contains(inputs, c.input));
                let counts = columns.filter_map(|column| {
                    distinct(self.inputs[column.input].columns.get(column.index)?)
                });
                counts.reduce(f64::min)
            };
            let counts = parts
                .iter()
                .map(|set| (distinct_in(set, joined), distinct_in(set, 1 << next)))
                .collect::<Vec<_>>();
            let (other, next) = (&self.inputs[other], &self.inputs[next]);
            keys *= distinct_keys(
                &counts,
                (other.table_rows, next.table_rows),
                (other.rows, next.rows),
            );
        }
        keys
    }

    /// Whether two results can be the sides of a join.
    fn can_join(&self, left: Inputs, right: Inputs) -> bool {
        for check in &self.checks {
            if left == 1 << check.input {
                return check.can_check(right);
            }
            if right == 1 << check.input {
                return check.can_check(left);
            }
        }
        self.are_connected(left, right)
    }

    fn are_connected(&self, left: Inputs, right: Inputs) -> bool {
        let mut sets = self.equal.iter();
        sets.any(|set| first_of(set, left).is_some() && first_of(set, right).is_some())
    }

    /// The work to join the results of two sets of inputs: bytes to hash, look up, send to other
    /// nodes and return.
    fn step_cost(&self, left: Inputs, right: Inputs) -> f64 {
        let (left_size, right_size) = (self.bytes(left), self.bytes(right));
        let build = left_size.min(right_size);
        let probe = left_size.max(right_size);
        let moved = if build < self.broadcast_size {
            0.0
        } else {
            build + probe
        };
        BUILD_COST * build + probe + moved + self.bytes(left | right)
    }

    fn cost(&self, order: &Order) -> f64 {
        match order {
            Order::Input(_) => 0.0,
            Order::Join(left, right) => {
                self.cost(left) + self.cost(right) + self.step_cost(left.inputs(), right.inputs())
            }
        }
    }

    fn best_order(&self, inputs: usize) -> Order {
        if inputs <= MAX_COMPARED_INPUTS {
            self.compare_all(inputs)
        } else {
            self.join_cheapest_first(inputs)
        }
    }

    fn compare_all(&self, inputs: usize) -> Order {
        let all = (1usize << inputs) - 1;
        // The least cost for each set of inputs, and one of the two sets that it is joined from.
        let mut best = vec![None::<(f64, usize)>; all + 1];
        for input in 0..inputs {
            best[1 << input] = Some((0.0, 0));
        }
        for set in 1..=all {
            // Each pair is met twice, but only needs one look.
            let first = set & set.wrapping_neg();
            let mut left = (set - 1) & set;
            while left != 0 {
                let right = set & !left;
                if left & first != 0 {
                    if let (Some((left_cost, _)), Some((right_cost, _))) = (best[left], best[right])
                    {
                        let (l, r) = (left as Inputs, right as Inputs);
                        if self.can_join(l, r) {
                            let cost = left_cost + right_cost + self.step_cost(l, r);
                            if best[set].is_none_or(|(least, _)| cost < least) {
                                best[set] = Some((cost, left));
                            }
                        }
                    }
                }
                left = (left - 1) & set;
            }
        }
        order_of(all, &best)
    }

    fn join_cheapest_first(&self, inputs: usize) -> Order {
        let mut orders = (0..inputs).map(Order::Input).collect::<Vec<_>>();
        while orders.len() > 1 {
            let mut best = None;
            for right in 1..orders.len() {
                for left in 0..right {
                    let (l, r) = (orders[left].inputs(), orders[right].inputs());
                    if self.can_join(l, r) {
                        // Not the whole cost: small results make all that follows cheaper.
                        let size = self.bytes(l | r);
                        if best.is_none_or(|(least, _, _)| size < least) {
                            best = Some((size, left, right));
                        }
                    }
                }
            }
            let (_, left, right) = best.unwrap_or((0.0, 0, 1));
            let index = left;
            let right = orders.remove(right);
            let left = std::mem::replace(&mut orders[index], Order::Input(0));
            orders[index] = Order::Join(Box::new(left), Box::new(right));
        }
        orders.remove(0)
    }
}

fn order_of(set: usize, best: &[Option<(f64, usize)>]) -> Order {
    match best[set] {
        Some((_, left)) if left != 0 => Order::Join(
            Box::new(order_of(left, best)),
            Box::new(order_of(set & !left, best)),
        ),
        _ => Order::Input(set.trailing_zeros() as usize),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch};
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::execution::TaskContext;
    use datafusion::physical_expr::expressions::{binary, cast, lit};
    use datafusion::physical_plan::collect;
    use datafusion::physical_plan::filter::FilterExec;

    /// A table whose columns have the values from 0 to some number, again and again.
    fn table(rows: i64, columns: &[(&str, i64)]) -> Arc<dyn ExecutionPlan> {
        let columns = columns.iter().map(|(name, count)| {
            let values = (0..rows).map(|n| (n % 10 != 9).then_some(n % count));
            let values = Arc::new(Int64Array::from_iter(values)) as ArrayRef;
            (*name, values, true)
        });
        let batch = RecordBatch::try_from_iter_with_nullable(columns).unwrap();
        MemorySourceConfig::try_new_exec(&[vec![batch.clone()]], batch.schema(), None).unwrap()
    }

    fn col(plan: &Arc<dyn ExecutionPlan>, name: &str) -> Arc<dyn PhysicalExpr> {
        datafusion::physical_expr::expressions::col(name, &plan.schema()).unwrap()
    }

    fn join(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
        on: &[(&str, &str)],
    ) -> HashJoinExecBuilder {
        let on = on.iter().map(|(l, r)| (col(&left, l), col(&right, r)));
        let on = on.collect();
        HashJoinExecBuilder::new(left, right, on, JoinType::Inner)
    }

    fn facts() -> Arc<dyn ExecutionPlan> {
        table(600, &[("f_big", 300), ("f_small", 7), ("f_n", 600)])
    }

    fn big() -> Arc<dyn ExecutionPlan> {
        table(300, &[("b_id", 300), ("b_small", 11)])
    }

    fn small() -> Arc<dyn ExecutionPlan> {
        table(5, &[("s_id", 5), ("s_n", 3)])
    }

    /// The rows that a condition keeps of a large table.
    fn filtered() -> Arc<dyn ExecutionPlan> {
        let all = table(600, &[("s_id", 600), ("s_n", 3)]);
        let condition = binary(col(&all, "s_n"), Operator::Eq, lit(1i64), &all.schema());
        Arc::new(FilterExec::try_new(condition.unwrap(), all).unwrap())
    }

    /// The tables of a plan by their first columns, from the first to the last one joined.
    fn tables(plan: &Arc<dyn ExecutionPlan>) -> Vec<String> {
        if plan.children().is_empty() {
            return vec![plan.schema().field(0).name().clone()];
        }
        plan.children().into_iter().flat_map(tables).collect()
    }

    async fn rows_of(plan: Arc<dyn ExecutionPlan>) -> Vec<String> {
        let mut config = datafusion::prelude::SessionConfig::new().with_target_partitions(1);
        config.options_mut().execution.batch_size =
            datafusion::config::ConfigNonZeroUsize::try_new(100).unwrap();
        let plan = plan.transform_up(|plan| {
            // Nothing divides the inputs here, so each join takes them whole.
            Ok(match plan.downcast_ref::<HashJoinExec>() {
                Some(join) => {
                    let mode = datafusion::physical_plan::joins::PartitionMode::CollectLeft;
                    let join = join.builder().with_partition_mode(mode);
                    Transformed::yes(join.build_exec()?)
                }
                None => Transformed::no(plan),
            })
        });
        let context = Arc::new(TaskContext::default().with_session_config(config));
        let batches = collect(plan.data().unwrap(), context).await.unwrap();
        let text = pretty_format_batches(&batches).unwrap().to_string();
        let mut rows = text.lines().map(str::to_string).collect::<Vec<_>>();
        rows.sort();
        rows
    }

    fn optimize(plan: &Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        let config = ConfigOptions::new();
        let optimized = JoinOrder.optimize(plan.clone(), &config).unwrap();
        assert_eq!(optimized.schema(), plan.schema());
        optimized
    }

    /// Everything that can be between joins: conditions on several tables, computed keys, columns
    /// that change their places, and two columns of a table that equal the same one.
    fn complex() -> Arc<dyn ExecutionPlan> {
        let left = join(facts(), big(), &[("f_big", "b_id")]).build_exec();
        let names = ["f_big", "renamed", "f_n", "b_id", "b_small"];
        let columns = names.iter().enumerate();
        let columns = columns.map(|(index, name)| ProjectionExpr {
            alias: name.to_string(),
            ..column(left.as_ref().unwrap().schema().field(index).name(), index)
        });
        let columns = columns.collect::<Vec<_>>();
        let left = ProjectionExec::try_new(columns, left.unwrap()).unwrap();
        let left = Arc::new(left) as Arc<dyn ExecutionPlan>;
        let next = binary(
            col(&left, "renamed"),
            Operator::Plus,
            lit(1i64),
            &left.schema(),
        );
        let computed = ProjectionExpr {
            expr: next.unwrap(),
            alias: "next".to_string(),
        };
        let columns = [(4, "b_small"), (2, "f_n"), (1, "renamed"), (3, "b_id")];
        let columns = columns.map(|(index, name)| column(name, index));
        let columns = [vec![computed], columns.to_vec()].concat();
        let left = ProjectionExec::try_new(columns, left).unwrap();
        let fields = ["f_n", "s_n"].map(|name| Field::new(name, DataType::Int64, true));
        let fields = Schema::new(fields.to_vec());
        let condition = binary(
            Arc::new(Column::new("f_n", 0)),
            Operator::Gt,
            Arc::new(Column::new("s_n", 1)),
            &fields,
        );
        let filter = JoinFilter::new(
            condition.unwrap(),
            JoinFilter::build_column_indices(vec![1], vec![1]),
            Arc::new(fields),
        );
        let plan = join(Arc::new(left), small(), &[("next", "s_id")])
            .with_filter(Some(filter))
            .build_exec();
        let more = table(20, &[("m_id", 4), ("m_same", 4), ("m_n", 20)]);
        let on = [("s_id", "m_id"), ("s_id", "m_same")];
        let plan = join(plan.unwrap(), more, &on).with_projection(Some(vec![9, 0, 1, 2, 5]));
        let last = table(30, &[("l_small", 11), ("l_n", 30)]);
        join(plan.build_exec().unwrap(), last, &[("b_small", "l_small")])
            .build_exec()
            .unwrap()
    }

    /// All orders that have a condition for each join.
    fn all_orders(sizes: &Sizes, inputs: Inputs) -> Vec<Order> {
        if inputs.count_ones() == 1 {
            return vec![Order::Input(inputs.trailing_zeros() as usize)];
        }
        let mut orders = Vec::new();
        let mut left = (inputs - 1) & inputs;
        while left != 0 {
            let right = inputs & !left;
            if left < right && sizes.can_join(left, right) {
                for l in all_orders(sizes, left) {
                    for r in all_orders(sizes, right) {
                        orders.push(Order::Join(Box::new(l.clone()), Box::new(r)));
                    }
                }
            }
            left = (left - 1) & inputs;
        }
        orders
    }

    /// Tables that only decide which rows of others stay, on both sides, one with a condition and
    /// one after a join that renames what it checks.
    fn with_checks() -> Arc<dyn ExecutionPlan> {
        let plan = join(facts(), big(), &[("f_big", "b_id")]).build_exec();
        let some = table(90, &[("c_id", 45), ("c_small", 9)]);
        let plan = join(plan.unwrap(), some, &[("b_id", "c_id")])
            .with_type(JoinType::LeftSemi)
            .with_projection(Some(vec![4, 1, 2, 0]));
        let plan = plan.build_exec().unwrap();
        let plan = join(small(), plan, &[("s_id", "f_small")]).build_exec();
        let fields = ["d_n", "b_small"].map(|name| Field::new(name, DataType::Int64, true));
        let fields = Schema::new(fields.to_vec());
        let condition = binary(
            Arc::new(Column::new("d_n", 0)),
            Operator::NotEq,
            Arc::new(Column::new("b_small", 1)),
            &fields,
        );
        let filter = JoinFilter::new(
            condition.unwrap(),
            JoinFilter::build_column_indices(vec![2], vec![2]),
            Arc::new(fields),
        );
        let others = table(40, &[("d_id", 40), ("d_small", 4), ("d_n", 3)]);
        let on = [("d_id", "f_big"), ("d_small", "s_n")];
        join(others, plan.unwrap(), &on)
            .with_type(JoinType::RightAnti)
            .with_filter(Some(filter))
            .build_exec()
            .unwrap()
    }

    #[tokio::test]
    async fn all_orders_return_the_same() {
        for (plan, inputs) in [(complex(), 5), (with_checks(), 5)] {
            let mut joins = Joins::default();
            let (order, output) = joins.collect(&plan).unwrap().unwrap();
            assert_eq!(joins.inputs.len(), inputs);
            let sizes = Sizes::estimate(&joins, &output, &statistics_registry(), 0.0);
            let sizes = sizes.unwrap().unwrap();
            let expected = rows_of(plan.clone()).await;
            assert!(expected.len() > 20, "{:?}", expected);
            let all = (1 << inputs) - 1;
            let orders = all_orders(&sizes, all);
            assert!(orders.len() >= 10, "{:?}", orders);
            for other in &orders {
                let built = joins.build(other, &output, &sizes, &plan).unwrap();
                assert_eq!(built.schema(), plan.schema());
                assert_eq!(rows_of(built).await, expected, "{:?}", other);
            }
            let cost = |order| sizes.cost(order);
            let least = orders.iter().map(cost).fold(f64::INFINITY, f64::min);
            assert_eq!(sizes.cost(&sizes.compare_all(inputs)), least);
            assert!(least <= sizes.cost(&order));
            let greedy = sizes.join_cheapest_first(inputs);
            assert!(orders
                .iter()
                .any(|order| sizes.cost(order) == sizes.cost(&greedy)));
        }
    }

    #[test]
    fn rows_are_dropped_before_other_joins() {
        let plan = join(big(), facts(), &[("b_id", "f_big")]).build_exec();
        let plan = plan.unwrap();
        for join_type in [JoinType::LeftSemi, JoinType::LeftAnti] {
            let plan = join(plan.clone(), filtered(), &[("b_id", "s_id")]).with_type(join_type);
            let plan = plan.build_exec().unwrap();
            let mut last = optimize(&plan);
            while let Some(projection) = last.downcast_ref::<ProjectionExec>() {
                last = projection.input().clone();
            }
            let last = last.downcast_ref::<HashJoinExec>().unwrap().join_type();
            assert_eq!(*last, JoinType::Inner, "{}", join_type);
        }
    }

    #[test]
    fn opposites_of_in_stay_last_if_nothing_is_known() {
        let plan = join(big(), facts(), &[("b_id", "f_big")]).build_exec();
        let others = table(600, &[("o_id", 600)]);
        let plan = join(plan.unwrap(), others, &[("f_n", "o_id")]).with_type(JoinType::LeftAnti);
        let plan = plan.build_exec().unwrap();
        assert_eq!(tables(&optimize(&plan)), tables(&plan));
    }

    #[test]
    fn not_in_with_nulls_stays_where_it_is() {
        let plan = join(big(), facts(), &[("b_id", "f_big")]).build_exec();
        let plan = join(plan.unwrap(), filtered(), &[("b_id", "s_id")])
            .with_type(JoinType::LeftAnti)
            .with_null_aware(true);
        let plan = plan.build_exec().unwrap();
        assert_eq!(tables(&optimize(&plan)), tables(&plan));
    }

    #[test]
    fn tables_that_keep_few_rows_come_first() {
        let left = join(facts(), big(), &[("f_big", "b_id")]).build_exec();
        let plan = join(left.unwrap(), filtered(), &[("f_n", "s_id")]).build_exec();
        let plan = plan.unwrap();
        assert_eq!(tables(&plan), ["f_big", "b_id", "s_id"]);
        // The side that a hash table is made of comes first.
        assert_eq!(tables(&optimize(&plan)), ["s_id", "f_big", "b_id"]);
        // There is nothing left to improve.
        let optimized = optimize(&plan);
        assert_eq!(tables(&optimize(&optimized)), tables(&optimized));
    }

    #[test]
    fn other_joins_stay_where_they_are() {
        let left = join(facts(), big(), &[("f_big", "b_id")]).with_type(JoinType::Left);
        let left = left.build_exec().unwrap();
        let plan = join(left, filtered(), &[("f_n", "s_id")]).build_exec();
        let plan = plan.unwrap();
        assert_eq!(tables(&optimize(&plan)), tables(&plan));
        // Joins below one of them still move.
        let left = join(facts(), big(), &[("f_big", "b_id")]).build_exec();
        let left = join(left.unwrap(), filtered(), &[("f_n", "s_id")]).build_exec();
        let right = table(3, &[("r_id", 3)]);
        let plan = join(left.unwrap(), right, &[("s_id", "r_id")]).with_type(JoinType::Left);
        let plan = plan.build_exec().unwrap();
        assert_eq!(tables(&optimize(&plan)), ["s_id", "f_big", "b_id", "r_id"]);
    }

    #[test]
    fn expressions_that_can_fail_stay_after_the_joins() {
        let left = join(facts(), big(), &[("f_big", "b_id")]).build_exec();
        let left = left.unwrap();
        let schema = left.schema();
        let number = col(&left, "f_n");
        let ratio = |op| binary(lit(10i64), op, number.clone(), &schema).unwrap();
        let text = cast(number.clone(), &schema, DataType::Utf8).unwrap();
        for (key, moves) in [
            (ratio(Operator::Minus), true),
            (ratio(Operator::Divide), false),
            (cast(text, &schema, DataType::Int64).unwrap(), false),
        ] {
            let key = ProjectionExpr {
                expr: key,
                alias: "key".to_string(),
            };
            let input = ProjectionExec::try_new(vec![key], left.clone()).unwrap();
            let plan = join(Arc::new(input), filtered(), &[("key", "s_id")]).build_exec();
            let plan = plan.unwrap();
            assert_eq!(tables(&optimize(&plan)) != tables(&plan), moves);
        }
    }

    #[test]
    fn filters_that_can_not_move_keep_the_order() {
        let fields = ["f_n", "s_n"].map(|name| Field::new(name, DataType::Int64, true));
        let fields = Schema::new(fields.to_vec());
        let [left, right] = [0, 1].map(|n| Arc::new(Column::new(fields.field(n).name(), n)) as _);
        let ratio = binary(
            Arc::clone(&left),
            Operator::Divide,
            Arc::clone(&right),
            &fields,
        );
        let compare = |a: &Arc<dyn PhysicalExpr>, b: &Arc<dyn PhysicalExpr>| {
            binary(a.clone(), Operator::Gt, b.clone(), &fields).unwrap()
        };
        for (condition, columns, moves) in [
            (compare(&left, &right), (vec![2], vec![1]), true),
            (compare(&ratio.unwrap(), &right), (vec![2], vec![1]), false),
            (compare(&left, &right), (vec![2, 1], vec![]), false),
        ] {
            let (left, right) = columns;
            let filter = JoinFilter::new(
                condition,
                JoinFilter::build_column_indices(left, right),
                Arc::new(fields.clone()),
            );
            let left = join(facts(), big(), &[("f_big", "b_id")]).build_exec();
            let plan = join(left.unwrap(), filtered(), &[("f_n", "s_id")]);
            let plan = plan.with_filter(Some(filter)).build_exec().unwrap();
            assert_eq!(tables(&optimize(&plan)) != tables(&plan), moves);
        }
    }

    #[tokio::test]
    async fn many_tables_are_joined_the_cheapest_first() {
        let mut plan = join(facts(), big(), &[("f_big", "b_id")]).build_exec();
        for n in 0..12 {
            let id = format!("t{}_id", n);
            let next = table(300 - 20 * n, &[(&id, 300)]);
            plan = join(plan.unwrap(), next, &[("f_big", &id)]).build_exec();
        }
        let plan = plan.unwrap();
        let optimized = optimize(&plan);
        assert_ne!(tables(&optimized), tables(&plan));
        assert_eq!(rows_of(optimized).await, rows_of(plan).await);
    }

    #[test]
    fn joins_of_too_many_tables_stay_last() {
        let mut plan = facts();
        for n in 0..70 {
            let names = [format!("t{}_id", n), format!("t{}_n", n)];
            // The first join multiplies the rows, so any other one is better before it.
            let (key, rows) = if n == 0 {
                ("f_small", 300)
            } else {
                ("f_big", 30)
            };
            let next = table(rows, &[(&names[0], 30), (&names[1], 5)]);
            let fields = ["f_n", "t_n"].map(|name| Field::new(name, DataType::Int64, true));
            let fields = Schema::new(fields.to_vec());
            let [left, right] = [0, 1].map(|n| Arc::new(Column::new(fields.field(n).name(), n)));
            let condition = binary(left, Operator::Gt, right, &fields).unwrap();
            let columns = JoinFilter::build_column_indices(vec![2], vec![1]);
            let filter = JoinFilter::new(condition, columns, Arc::new(fields));
            let next = join(plan, next, &[(key, &names[0])]).with_filter(Some(filter));
            plan = next.build_exec().unwrap();
        }
        let (before, after) = (tables(&plan), tables(&optimize(&plan)));
        assert_eq!(after.len(), 71);
        assert_ne!(after[..64], before[..64]);
        assert_eq!(after[64..], before[64..]);
    }
}
