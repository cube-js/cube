use super::{CubeId, MemberSymbol, SqlCall};
use crate::physical_plan::{
    evaluate_sql_call_with_context, ReferenceSubstitutions, VisitorContext,
};
use crate::planner::sql_templates::PlanSqlTemplates;
use crate::planner::symbols::transforms;
use cubenativeutils::CubeError;
use std::rc::Rc;
pub trait BaseJoinCondition {
    fn to_sql(
        &self,
        context: Rc<VisitorContext>,
        templates: &PlanSqlTemplates,
    ) -> Result<String, CubeError>;

    /// The same condition reading the members in `substitutions` the way
    /// the enclosing select reads them.
    fn substitute(
        &self,
        substitutions: &ReferenceSubstitutions,
    ) -> Result<Rc<dyn BaseJoinCondition>, CubeError>;

    /// The cube this condition joins in, when it is a cube join.
    fn joined_cube(&self) -> Option<&CubeId> {
        None
    }
}
pub struct SqlJoinCondition {
    sql_call: Rc<SqlCall>,
    joined_cube: Option<CubeId>,
    reads_stored_time: bool,
}
impl SqlJoinCondition {
    /// A condition from outside the model, such as a SQL API sub-query join,
    /// compares with columns its query projected in the query timezone.
    pub fn try_new(sql_call: Rc<SqlCall>) -> Result<Rc<Self>, CubeError> {
        Ok(Rc::new(Self {
            sql_call,
            joined_cube: None,
            reads_stored_time: false,
        }))
    }

    /// A cube join relates stored rows, so it reads time members as stored, unless
    /// one of them is converted anyway: then all are, so both sides stay comparable.
    pub fn try_new_cube_join(
        sql_call: Rc<SqlCall>,
        joined_cube: CubeId,
    ) -> Result<Rc<Self>, CubeError> {
        let reads_stored_time = !reads_converted_time(&sql_call);
        Ok(Rc::new(Self {
            sql_call,
            joined_cube: Some(joined_cube),
            reads_stored_time,
        }))
    }
}

fn reads_converted_time(sql_call: &SqlCall) -> bool {
    let mut pending = sql_call.get_dependencies();
    let mut seen = std::collections::HashSet::new();
    while let Some(member) = pending.pop() {
        if !seen.insert(member.id().clone()) {
            continue;
        }
        match member.peel_refs().as_ref() {
            MemberSymbol::TimeDimension(time_dimension) => {
                match time_dimension.granularity_obj() {
                    None => pending.push(time_dimension.base_symbol().clone()),
                    // A granularity with its own SQL renders only that SQL, unconverted.
                    Some(granularity) => match granularity.calendar_sql() {
                        Some(calendar_sql) => {
                            pending.extend(calendar_sql.get_dependencies());
                            continue;
                        }
                        None => return true,
                    },
                }
            }
            // Its sub-query may convert a time value, whatever type it declares.
            MemberSymbol::Dimension(dimension) => {
                if dimension.is_sub_query() {
                    return true;
                }
            }
            MemberSymbol::Measure(_) | MemberSymbol::MemberExpression(_) | MemberSymbol::Ref(_) => {
            }
        }
        pending.extend(member.get_dependencies());
    }
    false
}

impl BaseJoinCondition for SqlJoinCondition {
    fn to_sql(
        &self,
        context: Rc<VisitorContext>,
        templates: &PlanSqlTemplates,
    ) -> Result<String, CubeError> {
        evaluate_sql_call_with_context(&self.sql_call, context, templates, self.reads_stored_time)
    }

    fn substitute(
        &self,
        substitutions: &ReferenceSubstitutions,
    ) -> Result<Rc<dyn BaseJoinCondition>, CubeError> {
        Ok(Rc::new(Self {
            sql_call: transforms::substitute_in_sql_call(&self.sql_call, substitutions)?,
            joined_cube: self.joined_cube.clone(),
            reads_stored_time: self.reads_stored_time,
        }))
    }

    fn joined_cube(&self) -> Option<&CubeId> {
        self.joined_cube.as_ref()
    }
}
