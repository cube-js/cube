//! Checks the types in a view of another engine, before the planner makes them match. Engines
//! differ in what they convert, how decimals grow and how floats compare, so only operations on
//! types that behave the same are accepted.

use crate::iceberg::views::stored::ViewDialect;
use crate::CubeError;
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::DFSchema;
use datafusion::logical_expr::expr::{
    AggregateFunction, Alias, InList, NullTreatment, ScalarFunction,
};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{
    Between, BinaryExpr, Case, Cast, Distinct, Expr, ExprSchemable, Like, LogicalPlan, Operator,
};
use datafusion::optimizer::analyzer::type_coercion::TypeCoercion;
use datafusion::optimizer::AnalyzerRule;

/// Decimals from this precision on can be results that the engines round in different ways.
const LARGE_DECIMAL: u8 = 38;
/// Digits of a decimal that a float has space for.
const MAX_EXACT_DECIMAL: u8 = 15;

/// Types that differ only in the values they have space for.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Kind {
    Null,
    Boolean,
    Integer,
    Decimal,
    Double,
    Real,
    String,
    Date,
    Timestamp,
    TimestampTz,
    Other,
}

fn kind_of(data_type: &DataType) -> Kind {
    match data_type {
        DataType::Null => Kind::Null,
        DataType::Boolean => Kind::Boolean,
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => Kind::Integer,
        DataType::Decimal128(_, _) => Kind::Decimal,
        DataType::Float64 => Kind::Double,
        DataType::Float32 => Kind::Real,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Kind::String,
        DataType::Date32 => Kind::Date,
        DataType::Timestamp(_, None) => Kind::Timestamp,
        DataType::Timestamp(_, Some(_)) => Kind::TimestampTz,
        _ => Kind::Other,
    }
}

/// Returns the plan with matching types, and with the few expressions replaced that need other types
/// here.
pub fn check_types(
    plan: LogicalPlan,
    dialect: ViewDialect,
    options: &ConfigOptions,
) -> Result<LogicalPlan, CubeError> {
    Checker { dialect, options }.plan(&plan)
}

fn with_truncated_dates(plan: LogicalPlan) -> datafusion::error::Result<LogicalPlan> {
    let schema = merge_schema(&plan.inputs());
    let names = NamePreserver::new(&plan);
    let truncated = plan.map_expressions(|expr| {
        let name = names.save(&expr);
        let expr = expr.transform_up(|expr| truncate_dates(expr, &schema))?;
        Ok(expr.update_data(|expr| name.restore(expr)))
    })?;
    Ok(truncated.data)
}

/// `date_trunc` of a date is a date in Trino. Here it says so too, but returns a timestamp.
fn truncate_dates(expr: Expr, schema: &DFSchema) -> datafusion::error::Result<Transformed<Expr>> {
    let Expr::ScalarFunction(mut function) = expr else {
        return Ok(Transformed::no(expr));
    };
    let is_date = function.name() == "date_trunc"
        && matches!(function.args.as_slice(), [_, date] if date.get_type(schema)? == DataType::Date32);
    if !is_date {
        return Ok(Transformed::no(Expr::ScalarFunction(function)));
    }
    let timestamp = DataType::Timestamp(TimeUnit::Microsecond, None);
    let cast = |expr, to| Expr::Cast(Cast::new(Box::new(expr), to));
    if let Some(date) = function.args.pop() {
        function.args.push(cast(date, timestamp));
    }
    Ok(Transformed::yes(cast(
        Expr::ScalarFunction(function),
        DataType::Date32,
    )))
}

/// Tables, and other views under the names that they have in catalogs.
fn is_checked_already(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::TableScan(_) => true,
        LogicalPlan::SubqueryAlias(alias) => alias.alias.catalog().is_some(),
        _ => false,
    }
}

struct Checker<'a> {
    dialect: ViewDialect,
    options: &'a ConfigOptions,
}

type Checked<T = ()> = Result<T, CubeError>;

impl Checker<'_> {
    fn refuse<T>(&self, what: impl std::fmt::Display) -> Checked<T> {
        Err(CubeError::user(format!(
            "Its SQL is in the dialect '{}', and Cube Store can't be sure to return the same for {}. Create the view again from Cube Store.",
            self.dialect.name(),
            what
        )))
    }

    /// Until its types match, a `UNION` or `CASE` says that it has the type of its first values. So
    /// the types of a query are made to match before the query around it is checked.
    fn plan(&self, plan: &LogicalPlan) -> Checked<LogicalPlan> {
        if is_checked_already(plan) {
            // The rest is a view of its own.
            return Ok(plan.clone());
        }
        let inputs = plan.inputs().into_iter().map(|input| self.plan(input));
        let inputs = inputs.collect::<Checked<Vec<_>>>()?;
        let plan = plan.with_new_exprs(plan.expressions(), inputs)?;
        self.operation(&plan)?;
        Ok(TypeCoercion::new().analyze(with_truncated_dates(plan)?, self.options)?)
    }

    fn operation(&self, plan: &LogicalPlan) -> Checked {
        let schema = merge_schema(&plan.inputs());
        match plan {
            LogicalPlan::Projection(_)
            | LogicalPlan::Filter(_)
            | LogicalPlan::SubqueryAlias(_)
            | LogicalPlan::EmptyRelation(_) => {}
            LogicalPlan::Join(join) => {
                for (left, right) in &join.on {
                    self.comparison(left, right, &schema)?;
                }
            }
            LogicalPlan::Aggregate(aggregate) => {
                for key in &aggregate.group_expr {
                    self.key(self.expr(key, &schema)?, key)?;
                }
            }
            LogicalPlan::Distinct(Distinct::All(input)) => {
                for (i, field) in input.schema().fields().iter().enumerate() {
                    let column = Expr::Column(input.schema().qualified_field(i).into());
                    self.key(kind_of(field.data_type()), &column)?;
                }
            }
            LogicalPlan::Union(union) => {
                for input in &union.inputs {
                    let pairs = union.inputs[0].schema().fields().iter();
                    for (first, other) in pairs.zip(input.schema().fields()) {
                        let kinds = (kind_of(first.data_type()), kind_of(other.data_type()));
                        self.mix(kinds.0, kinds.1, first.name())?;
                    }
                }
            }
            other => return self.refuse(format!("this query: {}", other.display())),
        }
        for expr in plan.expressions() {
            self.expr(&expr, &schema)?;
        }
        Ok(())
    }

    /// Values that are compared with each other for a group, a join or `DISTINCT`.
    fn key(&self, kind: Kind, expr: &Expr) -> Checked {
        match kind {
            Kind::Double | Kind::Real => self.refuse(format!(
                "a comparison of the floating point value '{}'",
                expr
            )),
            Kind::Other => self.refuse(format!("a comparison of '{}'", expr)),
            _ => Ok(()),
        }
    }

    /// The kind of a value that can come from either side.
    fn mix(&self, left: Kind, right: Kind, what: impl std::fmt::Display) -> Checked<Kind> {
        match (left, right) {
            (left, right) if left == right => Ok(left),
            (Kind::Null, kind) | (kind, Kind::Null) => Ok(kind),
            (Kind::Integer, kind @ (Kind::Decimal | Kind::Double))
            | (kind @ (Kind::Decimal | Kind::Double), Kind::Integer) => Ok(kind),
            (left, right) => self.refuse(format!(
                "values of the types {:?} and {:?} in '{}'",
                left, right, what
            )),
        }
    }

    fn comparison(&self, left: &Expr, right: &Expr, schema: &DFSchema) -> Checked {
        self.comparisons(left, [right], schema)?;
        Ok(())
    }

    /// Compares each of `others` with `expr`, and returns the kind of `expr`.
    fn comparisons<'a>(
        &self,
        expr: &Expr,
        others: impl IntoIterator<Item = &'a Expr>,
        schema: &DFSchema,
    ) -> Checked<Kind> {
        let kind = self.expr(expr, schema)?;
        for other in others {
            let other_kind = self.expr(other, schema)?;
            let mixed = self.mix(kind, other_kind, format_args!("{} and {}", expr, other))?;
            self.key(mixed, expr)?;
        }
        Ok(kind)
    }

    fn expect(&self, expr: &Expr, kinds: &[Kind], schema: &DFSchema) -> Checked<Kind> {
        self.is_one_of(self.expr(expr, schema)?, expr, kinds)
    }

    fn is_one_of(&self, kind: Kind, expr: &Expr, kinds: &[Kind]) -> Checked<Kind> {
        if kind == Kind::Null || kinds.contains(&kind) {
            return Ok(kind);
        }
        self.refuse(format!("'{}' of the type {:?} at its place", expr, kind))
    }

    fn all<'a>(
        &self,
        exprs: impl IntoIterator<Item = &'a Expr>,
        schema: &DFSchema,
    ) -> Checked<Kind> {
        exprs.into_iter().try_fold(Kind::Null, |kind, expr| {
            self.mix(kind, self.expr(expr, schema)?, expr)
        })
    }

    /// Visits each part once: with two visits on every level, a long sum would take forever.
    fn expr(&self, expr: &Expr, schema: &DFSchema) -> Checked<Kind> {
        const NUMBERS: [Kind; 3] = [Kind::Integer, Kind::Decimal, Kind::Double];
        match expr {
            Expr::Column(_) => {}
            Expr::Literal(value, _) => return Ok(kind_of(&value.data_type())),
            Expr::Alias(Alias { expr, .. }) => return self.expr(expr, schema),
            Expr::BinaryExpr(BinaryExpr { left, op, right }) => match op {
                Operator::And | Operator::Or => {
                    self.expect(left, &[Kind::Boolean], schema)?;
                    self.expect(right, &[Kind::Boolean], schema)?;
                }
                Operator::Eq
                | Operator::NotEq
                | Operator::Lt
                | Operator::LtEq
                | Operator::Gt
                | Operator::GtEq
                | Operator::IsDistinctFrom
                | Operator::IsNotDistinctFrom => self.comparison(left, right, schema)?,
                Operator::Plus | Operator::Minus | Operator::Multiply => {
                    let left = self.expect(left, &NUMBERS, schema)?;
                    let right_kind = self.expect(right, &NUMBERS, schema)?;
                    self.mix(left, right_kind, right)?;
                    if let DataType::Decimal128(LARGE_DECIMAL.., _) = expr.get_type(schema)? {
                        return self.refuse(format!("the digits of '{}'", expr));
                    }
                }
                Operator::StringConcat => {
                    self.expect(left, &[Kind::String], schema)?;
                    self.expect(right, &[Kind::String], schema)?;
                }
                _ => return self.refuse(format!("'{}'", expr)),
            },
            Expr::Not(inner) => {
                self.expect(inner, &[Kind::Boolean], schema)?;
            }
            Expr::Negative(inner) => return self.expect(inner, &NUMBERS, schema),
            Expr::IsNull(inner) | Expr::IsNotNull(inner) => {
                self.expr(inner, schema)?;
            }
            Expr::Between(Between {
                expr, low, high, ..
            }) => {
                self.comparisons(expr, [low.as_ref(), high.as_ref()], schema)?;
            }
            Expr::InList(InList { expr, list, .. }) => {
                self.comparisons(expr, list, schema)?;
            }
            Expr::Like(Like {
                expr,
                pattern,
                escape_char: None,
                case_insensitive: false,
                ..
            }) => {
                self.expect(expr, &[Kind::String], schema)?;
                self.expect(pattern, &[Kind::String], schema)?;
            }
            Expr::Case(Case {
                expr: operand,
                when_then_expr,
                else_expr,
            }) => {
                let conditions = when_then_expr.iter().map(|(when, _)| when.as_ref());
                if let Some(operand) = operand {
                    self.comparisons(operand, conditions, schema)?;
                } else {
                    for condition in conditions {
                        self.expect(condition, &[Kind::Boolean], schema)?;
                    }
                }
                let results = when_then_expr.iter().map(|(_, then)| then.as_ref());
                return self.all(results.chain(else_expr.as_deref()), schema);
            }
            Expr::Cast(cast) => return self.cast(cast, expr, schema),
            Expr::ScalarFunction(ScalarFunction { func, args }) => {
                match (func.name(), args.as_slice()) {
                    ("coalesce", args) => return self.all(args, schema),
                    ("nullif", [value, other]) => {
                        return self.comparisons(value, [other], schema);
                    }
                    ("date_trunc", [_, time]) => {
                        self.expect(time, &[Kind::Date, Kind::Timestamp], schema)?;
                    }
                    _ => return self.refuse(format!("'{}'", expr)),
                }
            }
            Expr::AggregateFunction(AggregateFunction { func, params }) => {
                let is_plain = params.filter.is_none()
                    && params.order_by.is_empty()
                    && params.null_treatment.unwrap_or(NullTreatment::RespectNulls)
                        == NullTreatment::RespectNulls;
                let [argument] = params.args.as_slice() else {
                    return self.refuse(format!("'{}'", expr));
                };
                let kind = self.expr(argument, schema)?;
                if params.distinct || matches!(func.name(), "min" | "max") {
                    self.key(kind, argument)?;
                }
                match func.name() {
                    "count" | "min" | "max" if is_plain => {}
                    "sum" if is_plain => {
                        self.is_one_of(kind, argument, &NUMBERS)?;
                    }
                    "avg" if is_plain => {
                        self.is_one_of(kind, argument, &[Kind::Integer, Kind::Double])?;
                    }
                    _ => return self.refuse(format!("'{}'", expr)),
                }
            }
            _ => return self.refuse(format!("'{}'", expr)),
        }
        Ok(kind_of(&expr.get_type(schema)?))
    }

    fn cast(&self, cast: &Cast, expr: &Expr, schema: &DFSchema) -> Checked<Kind> {
        let to = kind_of(&expr.get_type(schema)?);
        // Written by the reader of the SQL, which checked the text.
        if matches!(cast.expr.as_ref(), Expr::Literal(value, _) if value.data_type() == DataType::Utf8)
        {
            return Ok(to);
        }
        let from_type = cast.expr.get_type(schema)?;
        let from = self.expr(&cast.expr, schema)?;
        let is_same = match (from, to) {
            (Kind::Null, _) => true,
            (Kind::Decimal, Kind::Double) => {
                matches!(from_type, DataType::Decimal128(..=MAX_EXACT_DECIMAL, _))
            }
            (Kind::Integer, Kind::Integer | Kind::Double | Kind::String)
            | (Kind::Double, Kind::Double)
            | (Kind::String, Kind::String)
            | (Kind::Date | Kind::Timestamp, Kind::Date) => true,
            _ => false,
        };
        match is_same {
            true => Ok(to),
            false => self.refuse(format!("'{}'", expr)),
        }
    }
}
