use crate::cube_bridge::base_query_options::FilterValue;
use crate::planner::query_tools::QueryTools;
use crate::planner::sql_templates::{PlanSqlTemplates, TemplateProjectionColumn};
use crate::planner::time_dimension::{SeriesSpan, UNBOUNDED_INTERVAL};
use crate::planner::{QueryDateTimeHelper, SqlInterval};
use crate::utils::sql_expression_scanner::{ends_in_line_comment, is_top_level_compound};
use cubenativeutils::CubeError;
use std::rc::Rc;
use std::str::FromStr;

// Digits with an optional minus only: a `+`, spaces or an exponent may fail an
// integer cast that a float cast accepts.
fn is_int64_literal(value: &str) -> bool {
    let digits = value.strip_prefix('-').unwrap_or(value);
    !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) && value.parse::<i64>().is_ok()
}

#[derive(Clone, Copy)]
enum DateBound {
    From,
    To,
}

pub struct FilterSqlContext<'a> {
    member_sql: String,
    pub query_tools: &'a Rc<QueryTools>,
    pub plan_templates: &'a PlanSqlTemplates,
    pub use_db_time_zone: bool,
    pub use_raw_values: bool,
}

impl<'a> FilterSqlContext<'a> {
    pub fn new(
        member_sql: &str,
        query_tools: &'a Rc<QueryTools>,
        plan_templates: &'a PlanSqlTemplates,
        use_db_time_zone: bool,
        use_raw_values: bool,
    ) -> Self {
        Self {
            member_sql: Self::as_operand(member_sql),
            query_tools,
            plan_templates,
            use_db_time_zone,
            use_raw_values,
        }
    }

    /// The member's SQL as a single operand: safe to place next to an operator
    /// of any precedence.
    pub fn member_sql(&self) -> &str {
        &self.member_sql
    }

    // A member's SQL is an expression of unknown shape. When its own top-level
    // operator binds weaker than the operator a filter template puts beside it,
    // the bare splice re-associates and that operator captures only the tail of
    // the member expression — a syntax error on some dialects, a silently
    // different predicate on the rest. Parentheses pin the whole expression as
    // one operand; an atomic expression needs none and keeps its shape.
    fn as_operand(member_sql: &str) -> String {
        // An expression ending in a line comment swallows whatever the template
        // appends on that line, so it needs the wrapping — and a line of its own
        // for the closing parenthesis — however atomic it otherwise is.
        if ends_in_line_comment(member_sql) {
            return format!("({}\n)", member_sql);
        }
        if !is_top_level_compound(member_sql) {
            return member_sql.to_string();
        }
        format!("({})", member_sql)
    }

    pub fn allocate_param(&self, value: &str) -> String {
        self.query_tools.allocate_param(value)
    }

    pub fn cast_param(
        &self,
        placeholder: &str,
        value: &str,
        member_type: &Option<String>,
    ) -> Result<String, CubeError> {
        match member_type.as_deref() {
            Some("boolean") => self.plan_templates.bool_param_cast(placeholder),
            Some("number") => self
                .plan_templates
                .number_param_cast(placeholder, is_int64_literal(value)),
            Some("time") => self.plan_templates.time_param_cast(placeholder),
            _ => Ok(placeholder.to_string()),
        }
    }

    pub fn allocate_and_cast(
        &self,
        value: &FilterValue,
        member_type: &Option<String>,
    ) -> Result<String, CubeError> {
        let value = value.to_param_string().ok_or_else(|| {
            CubeError::internal("Unexpected null value for a single-value filter".to_string())
        })?;
        self.allocate_and_cast_str(&value, member_type)
    }

    pub fn allocate_and_cast_str(
        &self,
        value: &str,
        member_type: &Option<String>,
    ) -> Result<String, CubeError> {
        let allocated = self.allocate_param(value);
        self.cast_param(&allocated, value, member_type)
    }

    pub fn allocate_and_cast_values(
        &self,
        values: &[FilterValue],
        member_type: &Option<String>,
    ) -> Result<Vec<String>, CubeError> {
        values
            .iter()
            .filter(|v| !v.is_null())
            .map(|v| self.allocate_and_cast(v, member_type))
            .collect()
    }

    pub fn allocate_timestamp_param(&self, value: &str) -> Result<String, CubeError> {
        if self.use_raw_values {
            return Ok(value.to_string());
        }
        let placeholder = self.query_tools.allocate_param(value);
        self.plan_templates.time_stamp_cast(placeholder)
    }

    pub fn format_and_allocate_from_date(&self, value: &str) -> Result<String, CubeError> {
        self.format_and_allocate_date(value, DateBound::From, true)
    }

    pub fn format_and_allocate_to_date(&self, value: &str) -> Result<String, CubeError> {
        self.format_and_allocate_date(value, DateBound::To, true)
    }

    pub fn format_and_allocate_from_date_no_cast(&self, value: &str) -> Result<String, CubeError> {
        self.format_and_allocate_date(value, DateBound::From, false)
    }

    pub fn format_and_allocate_to_date_no_cast(&self, value: &str) -> Result<String, CubeError> {
        self.format_and_allocate_date(value, DateBound::To, false)
    }

    fn format_and_allocate_date(
        &self,
        value: &str,
        bound: DateBound,
        cast: bool,
    ) -> Result<String, CubeError> {
        self.format_and_allocate_date_impl(value, bound, cast, true)
    }

    /// `in_db_time_zone` false leaves the date in the query's own timezone, for
    /// a caller comparing it against a member that is converted into that
    /// timezone rather than read raw.
    fn format_and_allocate_date_impl(
        &self,
        value: &str,
        bound: DateBound,
        cast: bool,
        in_db_time_zone: bool,
    ) -> Result<String, CubeError> {
        let allocate = |value: &str| {
            if cast {
                self.allocate_timestamp_param(value)
            } else {
                Ok(self.query_tools.allocate_param(value))
            }
        };
        if self.use_raw_values {
            return Ok(value.to_string());
        }
        if QueryDateTimeHelper::is_partition_range(value) {
            return allocate(value);
        }
        let precision = self.plan_templates.timestamp_precision()?;
        let formatted = match bound {
            DateBound::From => QueryDateTimeHelper::format_from_date(value, precision)?,
            DateBound::To => QueryDateTimeHelper::format_to_date(value, precision)?,
        };
        let formatted = if in_db_time_zone {
            self.apply_db_time_zone(formatted)?
        } else {
            formatted
        };
        allocate(&formatted)
    }

    fn apply_db_time_zone(&self, value: String) -> Result<String, CubeError> {
        if self.use_db_time_zone {
            self.plan_templates.in_db_time_zone(value)
        } else {
            Ok(value)
        }
    }

    pub fn convert_tz(&self, field: &str) -> Result<String, CubeError> {
        self.plan_templates.convert_tz(field.to_string())
    }

    /// The rolling window's series bounds as literal parameters, or `None`
    /// when they can only be read back off the series itself.
    ///
    /// Left in the query's own timezone: a rolling filter compares them against
    /// the member converted into that timezone, and the series places its
    /// points there too.
    ///
    /// Raw values are spliced into pre-aggregation SQL verbatim rather than
    /// allocated as parameters, which a bound cannot be rendered as.
    pub fn date_range_literals(
        &self,
        span: &Option<SeriesSpan>,
    ) -> Result<Option<(String, String)>, CubeError> {
        let Some(span) = span else {
            return Ok(None);
        };
        if self.use_raw_values {
            return Ok(None);
        }
        Ok(Some((
            self.format_and_allocate_date_impl(&span.from, DateBound::From, true, false)?,
            self.format_and_allocate_date_impl(
                self.series_span_end(span)?,
                DateBound::To,
                true,
                false,
            )?,
        )))
    }

    /// Upper bound of `span` for the series shape this dialect renders.
    pub fn series_span_end<'s>(&self, span: &'s SeriesSpan) -> Result<&'s String, CubeError> {
        span.end(self.plan_templates)
    }

    pub fn date_range_from_time_series(
        &self,
        time_series: &str,
    ) -> Result<(String, String), CubeError> {
        Ok((
            self.time_series_bound(time_series, "min", "date_from")?,
            self.time_series_bound(time_series, "max", "date_to")?,
        ))
    }

    /// Scalar sub-select of `aggregate(column)` over `time_series`.
    pub fn time_series_bound(
        &self,
        time_series: &str,
        aggregate: &str,
        column: &str,
    ) -> Result<String, CubeError> {
        let expr = format!(
            "{}({})",
            aggregate,
            self.plan_templates.quote_identifier(column)?
        );
        let expr = self.plan_templates.series_bounds_cast(&expr)?;
        let alias = "value".to_string();

        let projection = TemplateProjectionColumn {
            expr: expr.clone(),
            alias: alias.clone(),
            aliased: self.plan_templates.column_aliased(&expr, &alias)?,
        };

        let select = self.plan_templates.select(
            vec![],
            time_series,
            vec![projection],
            None,
            vec![],
            None,
            vec![],
            None,
            None,
            false,
            false,
        )?;
        Ok(format!("({})", select))
    }

    /// A date normalised to the dialect's precision, without allocating it —
    /// for a caller that still has arithmetic to do on it.
    pub fn format_from_date(&self, value: &str) -> Result<String, CubeError> {
        let precision = self.plan_templates.timestamp_precision()?;
        QueryDateTimeHelper::format_from_date(value, precision)
    }

    pub fn format_to_date(&self, value: &str) -> Result<String, CubeError> {
        let precision = self.plan_templates.timestamp_precision()?;
        QueryDateTimeHelper::format_to_date(value, precision)
    }

    /// The bound, unless its side reaches without limit — which no date states.
    pub fn keep_bounded(bound: String, interval: &Option<String>) -> Option<String> {
        match interval.as_deref() {
            Some(UNBOUNDED_INTERVAL) => None,
            _ => Some(bound),
        }
    }

    /// Lower bound of a rolling window's scan: `series_start` moved back by
    /// `trailing`. `None` for an unbounded side.
    pub fn scan_start_condition(
        &self,
        date_field: &str,
        series_start: String,
        trailing: &Option<String>,
    ) -> Result<Option<String>, CubeError> {
        let start = match trailing.as_deref() {
            Some(UNBOUNDED_INTERVAL) => return Ok(None),
            Some(interval) => self
                .plan_templates
                .subtract_interval(series_start, interval.to_string())?,
            None => series_start,
        };
        Ok(Some(
            self.plan_templates.gte(date_field.to_string(), start)?,
        ))
    }

    /// Upper bound of a rolling window's scan: `series_end` moved forward by
    /// `leading`. `None` for an unbounded side.
    ///
    /// Months differ in length, so moving the inclusive end is not enough:
    /// September 30 plus 3 months leaves out December 31. Moving the exclusive
    /// end is not enough either: a series ending with January 30, moved by 1
    /// month from January 31, leaves out February 29. The scan reads up to the
    /// later one, spelled with `OR` because not every dialect has `GREATEST`.
    pub fn scan_end_condition(
        &self,
        date_field: &str,
        series_end: String,
        leading: &Option<String>,
    ) -> Result<Option<String>, CubeError> {
        let templates = self.plan_templates;
        let up_to = |end: String| templates.lte(date_field.to_string(), end);
        let interval = match leading.as_deref() {
            Some(UNBOUNDED_INTERVAL) => return Ok(None),
            Some(interval) => interval,
            None => return Ok(Some(up_to(series_end)?)),
        };
        let inclusive = up_to(templates.add_interval(series_end.clone(), interval.to_string())?)?;
        if !SqlInterval::from_str(interval)?.has_month_part() {
            return Ok(Some(inclusive));
        }
        // The series ends a fraction of a second before its next period, so a
        // whole second reaches that period and keeps the fraction.
        let step = "1 second".to_string();
        let exclusive = templates.add_interval(series_end, step.clone())?;
        let exclusive = templates.add_interval(exclusive, interval.to_string())?;
        let exclusive = up_to(templates.subtract_interval(exclusive, step)?)?;
        Ok(Some(format!("({inclusive} OR {exclusive})")))
    }
}

pub trait FilterOperationSql {
    fn to_sql(&self, ctx: &FilterSqlContext) -> Result<String, CubeError>;
}

#[cfg(test)]
mod tests {
    use super::FilterSqlContext;

    fn as_operand(member_sql: &str) -> String {
        FilterSqlContext::as_operand(member_sql)
    }

    #[test]
    fn atomic_expression_stays_bare() {
        assert_eq!(as_operand("amount"), "amount");
        assert_eq!(as_operand("sum(amount)"), "sum(amount)");
        assert_eq!(as_operand(""), "");
    }

    #[test]
    fn compound_expression_is_wrapped() {
        assert_eq!(as_operand("amount > 50"), "(amount > 50)");
        assert_eq!(
            as_operand("sum(amount) IS NOT NULL"),
            "(sum(amount) IS NOT NULL)"
        );
    }

    // The closing parenthesis, not precedence, is what a trailing line comment
    // threatens, so the comment decides before atomicity does.
    #[test]
    fn trailing_line_comment_wraps_on_its_own_line() {
        assert_eq!(as_operand("amount -- as is"), "(amount -- as is\n)");
        assert_eq!(
            as_operand("amount + 1 -- one more"),
            "(amount + 1 -- one more\n)"
        );
        assert_eq!(as_operand("amount -- note\n + 1"), "(amount -- note\n + 1)");
    }
}
