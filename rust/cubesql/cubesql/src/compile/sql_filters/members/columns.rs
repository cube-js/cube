//! The columns of the plans the walk meets, followed to the scan members
//! they carry.

use crate::{
    compile::{
        engine::df::scan::{CubeScanNode, MemberField},
        rewrite::rules::utils::granularity_str_to_int_order,
    },
    transport::MetaContext,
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
    /// The granularity a time dimension column of the scan is truncated to.
    pub(super) granularity: Option<String>,
}

/// An output column of a plan, with the scan member it carries as is, and
/// the members its value is computed from.
pub(super) struct OutputColumn {
    qualifier: Option<String>,
    name: String,
    member: Option<ScanMember>,
    reads: Vec<ScanMember>,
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
            reads: Vec::new(),
            member: match member {
                MemberField::Member(member) => Some(ScanMember {
                    scan: index,
                    member: member.member.clone(),
                    granularity: member
                        .field_name
                        .strip_prefix(&format!("{}.", member.member))
                        .map(|granularity| granularity.to_string()),
                }),
                MemberField::Literal(_) => None,
            },
        })
        .collect()
}

fn output_column(
    field: &DFField,
    member: Option<ScanMember>,
    reads: Vec<ScanMember>,
) -> OutputColumn {
    OutputColumn {
        qualifier: field.qualifier().cloned(),
        name: field.name().clone(),
        member,
        reads,
    }
}

/// The output columns of a plan computing one expression per field, each
/// with the member it carries when it is that member's column, or that
/// member's aggregate.
pub(super) fn outputs_of(
    schema: &DFSchema,
    expressions: &[Expr],
    columns: &ColumnMembers,
    ctx: &MetaContext,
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
                let member = columns.operand(expr, ctx).cloned();
                let reads = match &member {
                    Some(_) => Vec::new(),
                    None => columns.reads_of(expr),
                };
                output_column(field, member, reads)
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
        .map(|field| output_column(field, None, Vec::new()));
    Some(input.into_iter().chain(extra).collect())
}

pub(super) fn join_outputs(left: Outputs, right: Outputs, schema: &DFSchema) -> Outputs {
    let columns = left?.into_iter().chain(right?).collect::<Vec<_>>();
    (columns.len() == schema.fields().len()).then_some(columns)
}

/// Resolves the columns of expressions to the scan members they carry: those
/// of the plan read from, and of a select's joined plans. Columns of a
/// select's subqueries are theirs.
pub(super) struct ColumnMembers {
    outputs: Outputs,
    joined_outputs: Vec<OutputColumn>,
    subqueries: HashSet<String>,
    joined: HashSet<String>,
}

impl ColumnMembers {
    /// The columns of the one plan an engine node reads.
    pub(super) fn over(outputs: Outputs) -> Self {
        Self::new(outputs, Vec::new(), HashSet::new(), HashSet::new())
    }

    pub(super) fn new(
        outputs: Outputs,
        joined_outputs: Vec<OutputColumn>,
        subqueries: HashSet<String>,
        joined: HashSet<String>,
    ) -> Self {
        Self {
            outputs,
            joined_outputs,
            subqueries,
            joined,
        }
    }

    /// The columns read from, given back to pass on.
    pub(super) fn into_outputs(self) -> Outputs {
        self.outputs
    }

    /// The member an operand carries: its column, through casts, or the
    /// aggregate of a measure, which reads as the measure. The aggregate of a
    /// dimension is a value of its own.
    pub(super) fn operand(&self, expr: &Expr, ctx: &MetaContext) -> Option<&ScanMember> {
        match expr {
            Expr::Column(column) => self.member(column),
            Expr::Cast { expr, .. } | Expr::TryCast { expr, .. } | Expr::Alias(expr, _) => {
                self.operand(expr, ctx)
            }
            Expr::AggregateFunction { args, .. } | Expr::AggregateUDF { args, .. } => {
                match &args[..] {
                    [Expr::Column(column)] => self
                        .member(column)
                        .filter(|member| ctx.find_measure_with_name(&member.member).is_some()),
                    _ => None,
                }
            }
            _ => None,
        }
    }

    pub(super) fn member(&self, column: &Column) -> Option<&ScanMember> {
        self.output(column)?.member.as_ref()
    }

    /// The members an expression's value is computed from: the members its
    /// columns carry, and those the columns it reads are computed from.
    pub(super) fn reads_of(&self, expr: &Expr) -> Vec<ScanMember> {
        struct Visitor<'v> {
            columns: &'v ColumnMembers,
            reads: Vec<ScanMember>,
        }

        impl ExpressionVisitor for Visitor<'_> {
            fn pre_visit(mut self, expr: &Expr) -> datafusion::error::Result<Recursion<Self>> {
                if let Expr::Column(column) = expr {
                    if let Some(output) = self.columns.output(column) {
                        self.reads.extend(output.member.iter().cloned());
                        self.reads.extend(output.reads.iter().cloned());
                    }
                }
                Ok(Recursion::Continue(self))
            }
        }

        expr.accept(Visitor {
            columns: self,
            reads: Vec::new(),
        })
        .map_or_else(|_| Vec::new(), |visitor| visitor.reads)
    }

    fn output(&self, column: &Column) -> Option<&OutputColumn> {
        if self.subqueries.contains(&column.flat_name()) {
            return None;
        }
        let joined = column
            .relation
            .as_ref()
            .is_some_and(|relation| self.joined.contains(relation));
        let outputs = if joined {
            &self.joined_outputs[..]
        } else {
            self.outputs.as_deref().unwrap_or_default()
        };
        outputs.iter().find(|output| {
            output.name == column.name
                && column
                    .relation
                    .as_ref()
                    .map_or(true, |relation| Some(relation) == output.qualifier.as_ref())
        })
    }
}

/// The scan members an expression reads, each with the granularity a
/// `DATE_TRUNC` around it gives it.
pub(super) fn members_of(
    expr: &Expr,
    columns: &ColumnMembers,
) -> Result<Vec<(ScanMember, Option<String>)>, CubeError> {
    struct Visitor<'v> {
        columns: &'v ColumnMembers,
        members: Vec<(ScanMember, Option<String>)>,
    }

    impl ExpressionVisitor for Visitor<'_> {
        fn pre_visit(mut self, expr: &Expr) -> datafusion::error::Result<Recursion<Self>> {
            if let Some((column, granularity)) = date_trunc(expr) {
                if let Some(member) = self.columns.member(column) {
                    self.members.push((member.clone(), Some(granularity)));
                    return Ok(Recursion::Stop(self));
                }
            }
            if let Expr::Column(column) = expr {
                if let Some(member) = self.columns.member(column) {
                    self.members
                        .push((member.clone(), member.granularity.clone()));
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
