use super::filter_sql_context::DateEnd;
use super::{FilterOperationSql, FilterSqlContext};
use crate::planner::filter::operators::date_range::{DateRangeKind, DateRangeOp};
use cubenativeutils::CubeError;

impl FilterOperationSql for DateRangeOp {
    fn to_sql(&self, ctx: &FilterSqlContext) -> Result<String, CubeError> {
        let member = || ctx.member_sql().to_string();
        let templates = ctx.plan_templates;
        let from = ctx.format_and_allocate_from_date(&self.from)?;
        match (
            &self.kind,
            ctx.format_and_allocate_date_end(&self.to, self.is_text)?,
        ) {
            (DateRangeKind::InRange, DateEnd::Inclusive(to)) => {
                templates.time_range_filter(member(), from, to)
            }
            (DateRangeKind::InRange, DateEnd::Exclusive(end)) => Ok(format!(
                "{} AND {}",
                templates.gte(member(), from)?,
                templates.lt(member(), end)?
            )),
            (DateRangeKind::NotInRange, DateEnd::Inclusive(to)) => {
                templates.time_not_in_range_filter(member(), from, to)
            }
            (DateRangeKind::NotInRange, DateEnd::Exclusive(end)) => Ok(format!(
                "{} OR {}",
                templates.lt(member(), from)?,
                templates.gte(member(), end)?
            )),
        }
    }
}
