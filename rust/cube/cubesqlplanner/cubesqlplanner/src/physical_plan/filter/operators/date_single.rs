use super::filter_sql_context::DateEnd;
use super::{FilterOperationSql, FilterSqlContext};
use crate::planner::filter::operators::date_single::{DateSingleKind, DateSingleOp};
use cubenativeutils::CubeError;

impl FilterOperationSql for DateSingleOp {
    fn to_sql(&self, ctx: &FilterSqlContext) -> Result<String, CubeError> {
        let member = ctx.member_sql().to_string();
        let templates = ctx.plan_templates;
        match self.kind {
            DateSingleKind::Before => {
                templates.lt(member, ctx.format_and_allocate_from_date(&self.value)?)
            }
            DateSingleKind::AfterOrOn => {
                templates.gte(member, ctx.format_and_allocate_from_date(&self.value)?)
            }
            DateSingleKind::BeforeOrOn => {
                match ctx.format_and_allocate_date_end(&self.value, self.is_text)? {
                    DateEnd::Inclusive(to) => templates.lte(member, to),
                    DateEnd::Exclusive(end) => templates.lt(member, end),
                }
            }
            DateSingleKind::After => {
                match ctx.format_and_allocate_date_end(&self.value, self.is_text)? {
                    DateEnd::Inclusive(to) => templates.gt(member, to),
                    DateEnd::Exclusive(end) => templates.gte(member, end),
                }
            }
        }
    }
}
