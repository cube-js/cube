use super::SqlNode;
use crate::physical_plan::SqlEvaluatorVisitor;
use crate::planner::query_tools::QueryTools;
use crate::planner::sql_templates::PlanSqlTemplates;
use crate::planner::symbols::CalendarDimensionTimeShift;
use crate::planner::{MemberId, MemberSymbol};
use cubenativeutils::CubeError;
use std::any::Any;
use std::collections::HashMap;
use std::rc::Rc;

/// Applies a calendar-cube time shift: when the dimension's
/// resolved time-shift primary key matches an entry in `shifts`,
/// renders the shifted reference (interval / named slot / custom
/// SQL) declared on the calendar cube.
pub struct CalendarTimeShiftSqlNode {
    shifts: HashMap<MemberId, CalendarDimensionTimeShift>, // Key is the pk of the calendar cube
    input: Rc<dyn SqlNode>,
}

impl CalendarTimeShiftSqlNode {
    pub fn new(
        shifts: HashMap<MemberId, CalendarDimensionTimeShift>,
        input: Rc<dyn SqlNode>,
    ) -> Rc<Self> {
        Rc::new(Self { shifts, input })
    }

    pub fn input(&self) -> &Rc<dyn SqlNode> {
        &self.input
    }
}

impl SqlNode for CalendarTimeShiftSqlNode {
    fn to_sql(
        &self,
        visitor: &SqlEvaluatorVisitor,
        node: &Rc<MemberSymbol>,
        query_tools: Rc<QueryTools>,
        node_processor: Rc<dyn SqlNode>,
        templates: &PlanSqlTemplates,
    ) -> Result<String, CubeError> {
        let res = match node.as_ref() {
            MemberSymbol::Dimension(ev) => {
                if !ev.is_reference() {
                    if let Some(shift) = self.shifts.get(ev.id()) {
                        if let Some(sql) = &shift.sql {
                            sql.eval(
                                visitor,
                                node_processor.clone(),
                                query_tools.clone(),
                                templates,
                            )?
                        } else if let Some(interval) = &shift.interval {
                            let inner_visitor = visitor.with_arg_needs_paren_safe(false);
                            let input = self.input.to_sql(
                                &inner_visitor,
                                node,
                                query_tools.clone(),
                                node_processor.clone(),
                                templates,
                            )?;
                            let res = templates.add_timestamp_interval(input, interval.to_sql())?;
                            format!("({})", res)
                        } else {
                            self.input.to_sql(
                                visitor,
                                node,
                                query_tools.clone(),
                                node_processor.clone(),
                                templates,
                            )?
                        }
                    } else {
                        self.input.to_sql(
                            visitor,
                            node,
                            query_tools.clone(),
                            node_processor.clone(),
                            templates,
                        )?
                    }
                } else {
                    self.input.to_sql(
                        visitor,
                        node,
                        query_tools.clone(),
                        node_processor.clone(),
                        templates,
                    )?
                }
            }
            MemberSymbol::TimeDimension(_)
            | MemberSymbol::Measure(_)
            | MemberSymbol::MemberExpression(_)
            | MemberSymbol::Ref(_)
            | MemberSymbol::SharedDimension(_) => self.input.to_sql(
                visitor,
                node,
                query_tools.clone(),
                node_processor.clone(),
                templates,
            )?,
        };
        Ok(res)
    }

    fn as_any(self: Rc<Self>) -> Rc<dyn Any> {
        self.clone()
    }

    fn childs(&self) -> Vec<Rc<dyn SqlNode>> {
        vec![self.input.clone()]
    }
}
