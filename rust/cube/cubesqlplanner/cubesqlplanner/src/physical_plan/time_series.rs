use super::{QueryPlan, Schema, SchemaColumn};
use crate::planner::sql_templates::TemplateProjectionColumn;
use crate::planner::{
    sql_templates::PlanSqlTemplates, Granularity, MemberSymbol, QueryDateTimeHelper,
    QueryTimeSeries,
};
use cubenativeutils::CubeError;
use std::rc::Rc;

pub struct TimeSeries {
    name: String,
    #[allow(dead_code)]
    time_dimension_name: String,
    source: TimeSeriesSource,
    granularity: Granularity,
    schema: Rc<Schema>,
}

pub enum TimeSeriesDateRange {
    Filter(String, String),
    /// SQL expressions over bound params: the range is only known when the query runs.
    Params(String, String),
    Generated(String), // Name of cte with min/max dates
}

/// Series points read off a calendar cube, each paired with the period it falls
/// into. Bounds a `to_date` window whose granularity defines its own SQL, which
/// no interval math can reproduce.
pub struct CalendarPeriodSource {
    source: Rc<QueryPlan>,
    date_from_alias: String,
    /// Granularity name paired with the column `source` projects it as.
    period_aliases: Vec<(String, String)>,
    /// The range the series is restricted to. Applied outside the select that
    /// derives the period bounds, so that select still sees the period
    /// following the last one in range.
    range: TimeSeriesDateRange,
}

impl CalendarPeriodSource {
    pub fn new(
        source: Rc<QueryPlan>,
        date_from_alias: String,
        period_aliases: Vec<(String, String)>,
        range: TimeSeriesDateRange,
    ) -> Self {
        Self {
            source,
            date_from_alias,
            period_aliases,
            range,
        }
    }
}

pub enum TimeSeriesSource {
    Range(TimeSeriesDateRange),
    Calendar(CalendarPeriodSource),
}

impl TimeSeries {
    pub fn new(
        name: String,
        time_dimension: &Rc<MemberSymbol>,
        source: TimeSeriesSource,
        granularity: Granularity,
    ) -> Self {
        let column = SchemaColumn::new(format!("date_from"), Some(time_dimension.clone()));
        let schema = Rc::new(Schema::new(vec![column]));
        Self {
            name,
            time_dimension_name: time_dimension.full_name(),
            granularity,
            source,
            schema,
        }
    }

    pub fn schema(&self) -> Rc<Schema> {
        self.schema.clone()
    }

    /// Column the series exposes the start of `granularity`'s period as.
    pub fn period_start_column(granularity: &str) -> String {
        format!("date_period_start_{}", granularity)
    }

    pub fn to_sql(&self, templates: &PlanSqlTemplates) -> Result<String, CubeError> {
        let date_range = match &self.source {
            TimeSeriesSource::Calendar(calendar) => {
                return self.calendar_to_sql(calendar, templates)
            }
            TimeSeriesSource::Range(date_range) => date_range,
        };
        if let TimeSeriesDateRange::Filter(from_date, to_date) = date_range {
            if Self::is_empty_range(from_date, to_date)? {
                return self.empty_to_sql(to_date, templates);
            }
        }
        if templates.supports_generated_time_series(self.granularity.is_predefined_granularity())? {
            let interval_description = templates
                .interval_and_minimal_time_unit(self.granularity.granularity_interval().to_sql())?;
            if interval_description.len() != 2 {
                return Err(CubeError::internal(
                    "Interval description must have 2 elements".to_string(),
                ));
            }
            let interval = interval_description[0].clone();
            let minimal_time_unit = interval_description[1].clone();
            let (start, end) = match date_range {
                TimeSeriesDateRange::Filter(from_date, to_date) => {
                    // A bucket of a predefined granularity starts on its natural boundary, also
                    // when the date range starts inside of this bucket
                    let start = if self.granularity.is_predefined_granularity() {
                        QueryTimeSeries::covering_bounds_predefined(
                            self.granularity.granularity(),
                            self.granularity.granularity_interval(),
                            &[from_date.clone(), to_date.clone()],
                            QueryTimeSeries::MILLISECOND_PRECISION,
                        )?
                        .from
                    } else {
                        from_date.clone()
                    };
                    (
                        templates.quote_string(&start)?,
                        templates.quote_string(to_date)?,
                    )
                }
                TimeSeriesDateRange::Params(from_param, to_param) => {
                    (from_param.clone(), to_param.clone())
                }
                TimeSeriesDateRange::Generated(cte_name) => {
                    return templates.generated_time_series_with_cte_range_source(
                        cte_name,
                        "min_date",
                        "max_date",
                        &templates.interval_string(interval)?,
                        &minimal_time_unit,
                        &self.name,
                    );
                }
            };
            let date_field = templates.quote_identifier("d")?;
            let date_from = templates.time_stamp_cast(date_field.clone())?;
            let date_to = format!(
                "({})",
                templates.add_interval(date_from.clone(), interval.clone())?
            );
            let date_to = templates.subtract_interval(date_to, "1 millisecond".to_string())?;

            templates.generated_time_series_select(
                &date_from,
                &date_to,
                &start,
                &end,
                &templates.interval_string(interval)?,
                &self.granularity.granularity_offset(),
                &minimal_time_unit,
                &self.name,
            )
        } else {
            let (from_date, to_date, raw_from_date, raw_to_date) = match date_range {
                TimeSeriesDateRange::Filter(from_date, to_date) => (
                    format!("'{}'", from_date),
                    format!("'{}'", to_date),
                    from_date.clone(),
                    to_date.clone(),
                ),
                TimeSeriesDateRange::Params(_, _) => {
                    return Err(CubeError::user(
                        "A partitioned pre-aggregation can be built over a time series only in drivers that support generated time series".to_string(),
                    ));
                }
                TimeSeriesDateRange::Generated(_) => {
                    return Err(CubeError::user(
                        "Date range is required for time series in drivers where generated time series is not supported".to_string(),
                    ));
                }
            };
            let precision = templates.timestamp_precision()?;
            let range = [raw_from_date.clone(), raw_to_date.clone()];
            let series = if self.granularity.is_predefined_granularity() {
                QueryTimeSeries::generate_predefined(
                    self.granularity.granularity(),
                    &range,
                    precision,
                )?
            } else {
                QueryTimeSeries::generate_custom(
                    &self.granularity.granularity_interval().to_sql(),
                    &range,
                    &self.granularity.origin_local_formatted(),
                    precision,
                )?
            };
            templates.time_series_select(from_date.clone(), to_date.clone(), series)
        }
    }

    /// A range that ends before it starts, which an include outside the
    /// query's date range narrows the series to.
    fn is_empty_range(from_date: &str, to_date: &str) -> Result<bool, CubeError> {
        let precision = QueryTimeSeries::MILLISECOND_PRECISION;
        Ok(QueryDateTimeHelper::format_from_date(from_date, precision)?
            > QueryDateTimeHelper::format_to_date(to_date, precision)?)
    }

    /// A series with no points: one bucket, filtered out. An empty VALUES list
    /// would be invalid and a recursive anchor would still emit a row.
    fn empty_to_sql(
        &self,
        to_date: &str,
        templates: &PlanSqlTemplates,
    ) -> Result<String, CubeError> {
        let precision = templates.timestamp_precision()?;
        let bucket = vec![
            QueryDateTimeHelper::format_from_date(to_date, precision)?,
            QueryDateTimeHelper::format_to_date(to_date, precision)?,
        ];
        let series = templates.time_series_select(
            format!("'{}'", to_date),
            format!("'{}'", to_date),
            vec![bucket],
        )?;
        let alias = "empty_series".to_string();
        // A constant-false filter lets the planner fold the series into an empty relation,
        // which Pinot then fails to plan under a LIMIT; the bucket never ends before it starts.
        Ok(format!(
            "SELECT * FROM ({}) {} WHERE {} > {}",
            series,
            templates.quote_identifier(&alias)?,
            templates.column_reference(&Some(alias.clone()), "date_from")?,
            templates.column_reference(&Some(alias), "date_to")?
        ))
    }

    fn calendar_to_sql(
        &self,
        calendar: &CalendarPeriodSource,
        templates: &PlanSqlTemplates,
    ) -> Result<String, CubeError> {
        let bounds_alias = "calendar_series".to_string();
        let bounds = self.calendar_period_bounds_to_sql(calendar, templates, &bounds_alias)?;

        let date_from = templates.column_reference(&Some(bounds_alias.clone()), "date_from")?;
        let date_to = templates.column_reference(&Some(bounds_alias.clone()), "date_to")?;
        let mut columns = vec![
            Self::projection_column(templates, &date_from, "date_from")?,
            Self::projection_column(templates, &date_to, "date_to")?,
        ];
        for (granularity, _) in calendar.period_aliases.iter() {
            let name = Self::period_start_column(granularity);
            let column = templates.column_reference(&Some(bounds_alias.clone()), &name)?;
            columns.push(Self::projection_column(templates, &column, &name)?);
        }

        let (range_from, range_to) = match &calendar.range {
            TimeSeriesDateRange::Filter(from_date, to_date) => (
                templates.time_stamp_cast(templates.quote_string(from_date)?)?,
                templates.time_stamp_cast(templates.quote_string(to_date)?)?,
            ),
            TimeSeriesDateRange::Params(from_param, to_param) => (
                templates.time_stamp_cast(from_param.clone())?,
                templates.time_stamp_cast(to_param.clone())?,
            ),
            TimeSeriesDateRange::Generated(range_cte) => (
                Self::range_cte_bound(templates, range_cte, "min_date")?,
                Self::range_cte_bound(templates, range_cte, "max_date")?,
            ),
        };

        templates.select(
            vec![],
            &templates.query_aliased(&format!("({})", bounds), &bounds_alias)?,
            columns,
            // Kept by overlap rather than by where it starts: the period a range
            // opens inside of opens before the range does.
            Some(format!(
                "{date_to} >= {range_from} AND {date_from} <= {range_to}"
            )),
            vec![],
            None,
            vec![],
            None,
            None,
            false,
            false,
        )
    }

    /// Pairs every point of the calendar with the end of the period it opens.
    /// Deliberately unrestricted by the query range: a period ends where the
    /// next one starts, so the point past the range is what bounds the last one
    /// inside it.
    fn calendar_period_bounds_to_sql(
        &self,
        calendar: &CalendarPeriodSource,
        templates: &PlanSqlTemplates,
        outer_alias: &str,
    ) -> Result<String, CubeError> {
        let interval_description = templates
            .interval_and_minimal_time_unit(self.granularity.granularity_interval().to_sql())?;
        if interval_description.len() != 2 {
            return Err(CubeError::internal(
                "Interval description must have 2 elements".to_string(),
            ));
        }
        let interval = interval_description[0].clone();

        let source_alias = format!("{}_source", outer_alias);
        let date_from =
            templates.column_reference(&Some(source_alias.clone()), &calendar.date_from_alias)?;
        let date_from = templates.time_stamp_cast(date_from)?;

        let nominal_end = format!("({})", templates.add_interval(date_from.clone(), interval)?);
        // Only the genuine last point of the calendar has no next period to end
        // on, and a nominal interval is all that is left to bound it by.
        let period_end = if self.granularity.calendar_sql().is_some() {
            let next_start = templates.window_function(
                &format!("LEAD({})", date_from),
                "",
                &format!("{} ASC", date_from),
                "",
            )?;
            format!("COALESCE({}, {})", next_start, nominal_end)
        } else {
            nominal_end
        };
        let date_to = templates.subtract_interval(period_end, "1 millisecond".to_string())?;

        let mut columns = vec![
            Self::projection_column(templates, &date_from, "date_from")?,
            Self::projection_column(templates, &date_to, "date_to")?,
        ];
        for (granularity, alias) in calendar.period_aliases.iter() {
            let column = templates.column_reference(&Some(source_alias.clone()), alias)?;
            columns.push(Self::projection_column(
                templates,
                &column,
                &Self::period_start_column(granularity),
            )?);
        }

        templates.select(
            vec![],
            &templates.query_aliased(
                &format!("({})", calendar.source.to_sql(templates)?),
                &source_alias,
            )?,
            columns,
            None,
            vec![],
            None,
            vec![],
            None,
            None,
            false,
            false,
        )
    }

    fn projection_column(
        templates: &PlanSqlTemplates,
        expr: &str,
        alias: &str,
    ) -> Result<TemplateProjectionColumn, CubeError> {
        Ok(TemplateProjectionColumn {
            expr: expr.to_string(),
            alias: alias.to_string(),
            aliased: templates.column_aliased(expr, alias)?,
        })
    }

    fn range_cte_bound(
        templates: &PlanSqlTemplates,
        range_cte: &str,
        column: &str,
    ) -> Result<String, CubeError> {
        Ok(format!(
            "(SELECT {} FROM {})",
            templates.quote_identifier(column)?,
            range_cte
        ))
    }
}
