//! The columns of the plans the walk meets, followed to the scan members
//! they carry.

use crate::{
    compile::{
        engine::df::scan::{CubeScanNode, MemberField},
        rewrite::rules::utils::granularity_str_to_int_order,
    },
    CubeError,
};
use datafusion::{
    logical_plan::{Column, DFField, DFSchema, Expr, ExprVisitable, ExpressionVisitor, Recursion},
    physical_plan::functions::BuiltinScalarFunction,
    scalar::ScalarValue,
};
use std::collections::HashSet;

/// A member of one of the scans the walk has met.
#[derive(Clone, Debug)]
pub(super) struct ScanMember {
    pub(super) scan: usize,
    pub(super) member: String,
}

/// An output column of a plan, with the scan member it carries as is.
pub(super) struct OutputColumn {
    qualifier: Option<String>,
    name: String,
    member: Option<ScanMember>,
}

/// The output columns of a plan, when they line up with its schema; a plan
/// whose columns can't be followed has none, and conditions over it are not
/// traced to members.
pub(super) type Outputs = Option<Vec<OutputColumn>>;

pub(super) fn scan_columns(scan: &CubeScanNode, index: usize) -> Vec<OutputColumn> {
    scan.schema
        .fields()
        .iter()
        .zip(scan.member_fields.iter())
        .map(|(field, member)| OutputColumn {
            qualifier: field.qualifier().cloned(),
            name: field.name().clone(),
            member: match member {
                MemberField::Member(member) => Some(ScanMember {
                    scan: index,
                    member: member.member.clone(),
                }),
                MemberField::Literal(_) => None,
            },
        })
        .collect()
}

fn output_column(field: &DFField, member: Option<ScanMember>) -> OutputColumn {
    OutputColumn {
        qualifier: field.qualifier().cloned(),
        name: field.name().clone(),
        member,
    }
}

/// The output columns of a plan computing one expression per field, each
/// with the member it carries when it is that member's column, or that
/// member's aggregate.
pub(super) fn outputs_of(
    schema: &DFSchema,
    expressions: &[Expr],
    columns: &ColumnMembers,
) -> Outputs {
    let fields = schema.fields();
    if fields.len() != expressions.len() {
        return None;
    }
    Some(
        fields
            .iter()
            .zip(expressions.iter())
            .map(|(field, expr)| {
                let member = column_of(expr).and_then(|column| columns.member(column));
                output_column(field, member.cloned())
            })
            .collect(),
    )
}

/// The columns of a plan that passes its input's through and appends its
/// own, which carry no member.
pub(super) fn extend_outputs(input: Outputs, schema: &DFSchema) -> Outputs {
    let input = input?;
    let fields = schema.fields();
    if fields.len() < input.len() {
        return None;
    }
    let extra = fields[input.len()..]
        .iter()
        .map(|field| output_column(field, None));
    Some(input.into_iter().chain(extra).collect())
}

pub(super) fn join_outputs(left: Outputs, right: Outputs, schema: &DFSchema) -> Outputs {
    let columns = left?.into_iter().chain(right?).collect::<Vec<_>>();
    (columns.len() == schema.fields().len()).then_some(columns)
}

/// Resolves the columns of expressions to the scan members they carry.
/// Columns of a select's joined plans and subqueries are theirs.
pub(super) struct ColumnMembers<'a> {
    outputs: &'a [OutputColumn],
    subqueries: HashSet<String>,
    joined: HashSet<String>,
}

impl<'a> ColumnMembers<'a> {
    pub(super) fn new(
        outputs: &'a Outputs,
        subqueries: HashSet<String>,
        joined: HashSet<String>,
    ) -> Self {
        Self {
            outputs: outputs.as_deref().unwrap_or_default(),
            subqueries,
            joined,
        }
    }

    pub(super) fn member(&self, column: &Column) -> Option<&'a ScanMember> {
        if self.subqueries.contains(&column.flat_name())
            || column
                .relation
                .as_ref()
                .is_some_and(|relation| self.joined.contains(relation))
        {
            return None;
        }
        self.outputs
            .iter()
            .find(|output| {
                output.name == column.name
                    && column
                        .relation
                        .as_ref()
                        .map_or(true, |relation| Some(relation) == output.qualifier.as_ref())
            })?
            .member
            .as_ref()
    }
}

/// The scan members an expression reads, each with the granularity a
/// `DATE_TRUNC` around it gives it.
pub(super) fn members_of(
    expr: &Expr,
    columns: &ColumnMembers,
) -> Result<Vec<(ScanMember, Option<String>)>, CubeError> {
    struct Visitor<'v, 'a> {
        columns: &'v ColumnMembers<'a>,
        members: Vec<(ScanMember, Option<String>)>,
    }

    impl ExpressionVisitor for Visitor<'_, '_> {
        fn pre_visit(mut self, expr: &Expr) -> datafusion::error::Result<Recursion<Self>> {
            if let Some((column, granularity)) = date_trunc(expr) {
                if let Some(member) = self.columns.member(column) {
                    self.members.push((member.clone(), Some(granularity)));
                    return Ok(Recursion::Stop(self));
                }
            }
            if let Expr::Column(column) = expr {
                if let Some(member) = self.columns.member(column) {
                    self.members.push((member.clone(), None));
                }
            }
            Ok(Recursion::Continue(self))
        }
    }

    let visitor = expr
        .accept(Visitor {
            columns,
            members: Vec::new(),
        })
        .map_err(|e| CubeError::internal(e.to_string()))?;
    Ok(visitor.members)
}

/// `DATE_TRUNC('<granularity>', <column>)`, for a granularity Cube knows.
fn date_trunc(expr: &Expr) -> Option<(&Column, String)> {
    let Expr::ScalarFunction {
        fun: BuiltinScalarFunction::DateTrunc,
        args,
    } = expr
    else {
        return None;
    };
    let [Expr::Literal(ScalarValue::Utf8(Some(granularity))), Expr::Column(column)] = &args[..]
    else {
        return None;
    };
    let granularity = granularity.to_ascii_lowercase();
    granularity_str_to_int_order(&granularity, Some(false))?;
    Some((column, granularity))
}

/// The column an operand stands on, through casts and the aggregate a measure
/// is read with.
pub(super) fn column_of(expr: &Expr) -> Option<&Column> {
    match expr {
        Expr::Column(column) => Some(column),
        Expr::Cast { expr, .. } | Expr::TryCast { expr, .. } | Expr::Alias(expr, _) => {
            column_of(expr)
        }
        Expr::AggregateFunction { args, .. } | Expr::AggregateUDF { args, .. } => match &args[..] {
            [arg] => column_of(arg),
            _ => None,
        },
        _ => None,
    }
}
