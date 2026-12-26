use super::{FilterOperationSql, FilterSqlContext};
use crate::physical_plan::TimeSeries;
use crate::planner::filter::operators::to_date_rolling_window::{
    CalendarToDateOp, ToDateRollingWindowOp,
};
use cubenativeutils::CubeError;

impl FilterOperationSql for ToDateRollingWindowOp {
    fn to_sql(&self, ctx: &FilterSqlContext) -> Result<String, CubeError> {
        // The span the window reads is derived while planning wherever the
        // series and the period both follow from interval math, and both its
        // ends render as literal parameters.
        if let Some((from, to)) = ctx.date_range_literals(&self.window_range)? {
            let date_field = ctx.convert_tz(ctx.member_sql())?;
            return ctx.plan_templates.time_range_filter(date_field, from, to);
        }

        let (from, to) = ctx.date_range_from_time_series(&self.time_series)?;

        // A calendar period cannot be derived from a timestamp — the series
        // carries the boundary it read off the calendar cube.
        let from = if self.granularity.calendar_sql().is_some() {
            ctx.time_series_bound(
                &self.time_series,
                "min",
                &TimeSeries::period_start_column(self.granularity.granularity()),
            )?
        } else {
            self.granularity
                .apply_to_input_sql(ctx.plan_templates, from)?
        };

        let date_field = ctx.convert_tz(ctx.member_sql())?;
        ctx.plan_templates.time_range_filter(date_field, from, to)
    }
}

impl FilterOperationSql for CalendarToDateOp {
    fn to_sql(&self, ctx: &FilterSqlContext) -> Result<String, CubeError> {
        // The series is laid out in the query's timezone. The end of the range is
        // a literal, compared with the bare member so an engine can prune by it.
        let column = TimeSeries::period_start_column(&self.period);
        let from = format!(
            "COALESCE({}, {})",
            ctx.time_series_bound(&self.period_series, "min", &column)?,
            ctx.time_series_bound(&self.day_series, "min", &column)?
        );
        let to = ctx.format_and_allocate_to_date(&self.to)?;
        let lower = ctx
            .plan_templates
            .gte(ctx.convert_tz(ctx.member_sql())?, from)?;
        let upper = ctx.plan_templates.lte(ctx.member_sql().to_string(), to)?;
        Ok(format!("{lower} AND {upper}"))
    }
}
