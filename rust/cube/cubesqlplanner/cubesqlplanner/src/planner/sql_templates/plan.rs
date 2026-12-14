use super::{TemplateGroupByColumn, TemplateOrderByColumn, TemplateProjectionColumn};
use crate::cube_bridge::driver_tools::DriverTools;
use crate::cube_bridge::sql_templates_render::SqlTemplatesRender;
use crate::physical_plan::join::JoinType;
use crate::planner::params_allocator::protect_identifier;
use crate::planner::sql_templates::structs::TemplateCalcGroup;
use crate::utils::sql_expression_scanner::is_top_level_compound;
use convert_case::{Boundary, Case, Casing};
use cubenativeutils::CubeError;
use minijinja::context;
use std::rc::Rc;

#[derive(Clone)]
pub struct PlanSqlTemplates {
    render: Rc<dyn SqlTemplatesRender>,
    driver_tools: Rc<dyn DriverTools>,
    external: bool,
}
pub const UNDERSCORE_UPPER_BOUND: Boundary = Boundary {
    name: "UnderscoreUpper",
    condition: |s, _| {
        s.first() == Some(&"_")
            && s.get(1)
                .map(|c| c.to_uppercase() != c.to_lowercase() && *c == c.to_uppercase())
                == Some(true)
    },
    arg: None,
    start: 0,
    len: 0,
};

fn grapheme_is_uppercase(c: &&str) -> bool {
    c.to_uppercase() != c.to_lowercase() && *c == c.to_uppercase()
}

pub const UPPER_UPPER_BOUND: Boundary = Boundary {
    name: "UpperUpper",
    condition: |s, _| {
        s.first().map(grapheme_is_uppercase) == Some(true)
            && s.get(1).map(grapheme_is_uppercase) == Some(true)
    },
    arg: None,
    start: 1,
    len: 0,
};

impl PlanSqlTemplates {
    pub fn new(
        render: Rc<dyn SqlTemplatesRender>,
        driver_tools: Rc<dyn DriverTools>,
        external: bool,
    ) -> Self {
        Self {
            render,
            driver_tools,
            external,
        }
    }

    pub fn try_new(driver_tools: Rc<dyn DriverTools>, external: bool) -> Result<Self, CubeError> {
        let render = driver_tools.sql_templates()?;
        Ok(Self::new(render, driver_tools, external))
    }

    pub fn convert_tz(&self, field: String) -> Result<String, CubeError> {
        let safe = if is_top_level_compound(&field) {
            format!("({field})")
        } else {
            field
        };
        self.driver_tools.convert_tz(safe)
    }

    pub fn is_external(&self) -> bool {
        self.external
    }

    pub fn time_grouped_column(
        &self,
        granularity: String,
        dimension: String,
    ) -> Result<String, CubeError> {
        self.driver_tools
            .time_grouped_column(granularity, dimension)
    }

    pub fn date_bin(
        &self,
        interval: String,
        source: String,
        origin: String,
    ) -> Result<String, CubeError> {
        self.driver_tools.date_bin(interval, source, origin)
    }

    pub fn timestamp_precision(&self) -> Result<u32, CubeError> {
        self.driver_tools.timestamp_precision()
    }

    pub fn should_reuse_params(&self) -> Result<bool, CubeError> {
        self.driver_tools.should_reuse_params()
    }

    pub fn time_stamp_cast(&self, field: String) -> Result<String, CubeError> {
        self.driver_tools.time_stamp_cast(field)
    }

    pub fn date_time_cast(&self, field: String) -> Result<String, CubeError> {
        self.driver_tools.date_time_cast(field)
    }

    pub fn in_db_time_zone(&self, date: String) -> Result<String, CubeError> {
        self.driver_tools.in_db_time_zone(date)
    }

    pub fn subtract_interval(&self, date: String, interval: String) -> Result<String, CubeError> {
        self.driver_tools.subtract_interval(date, interval)
    }

    pub fn add_interval(&self, date: String, interval: String) -> Result<String, CubeError> {
        self.driver_tools.add_interval(date, interval)
    }

    pub fn interval_string(&self, interval: String) -> Result<String, CubeError> {
        self.driver_tools.interval_string(interval)
    }

    pub fn add_timestamp_interval(
        &self,
        date: String,
        interval: String,
    ) -> Result<String, CubeError> {
        self.driver_tools.add_timestamp_interval(date, interval)
    }

    pub fn interval_and_minimal_time_unit(
        &self,
        interval: String,
    ) -> Result<Vec<String>, CubeError> {
        self.driver_tools.interval_and_minimal_time_unit(interval)
    }

    pub fn hll_init(&self, sql: String) -> Result<String, CubeError> {
        self.driver_tools.hll_init(sql)
    }

    pub fn hll_merge_only(&self, sql: String) -> Result<String, CubeError> {
        self.driver_tools.hll_merge_only(sql)
    }

    pub fn hll_cardinality_merge(&self, sql: String) -> Result<String, CubeError> {
        self.driver_tools.hll_cardinality_merge(sql)
    }

    pub fn count_distinct_approx(&self, sql: String) -> Result<String, CubeError> {
        self.driver_tools.count_distinct_approx(sql)
    }

    pub fn alias_name(name: &str) -> String {
        let res = name
            .with_boundaries(&[
                UNDERSCORE_UPPER_BOUND,
                UPPER_UPPER_BOUND,
                Boundary::LOWER_UPPER,
                Boundary::DIGIT_UPPER,
                Boundary::ACRONYM,
            ])
            .to_case(Case::Snake)
            .replace(".", "__");
        res
    }

    pub fn driver_tools(&self) -> &Rc<dyn DriverTools> {
        &self.driver_tools
    }

    pub fn member_alias_name(cube_name: &str, name: &str, suffix: &Option<String>) -> String {
        let suffix = if let Some(suffix) = suffix {
            format!("_{}", suffix)
        } else {
            format!("")
        };

        // For strange reasons, the javascript snake caser used in cube
        // changes first UPPERCASE letter to "_lowercase", prepending "_"
        // This is weird, but to be compatible we have to add it too.
        let mut member_alias = Self::alias_name(name);

        if let Some(fl) = name.chars().next() {
            if fl.is_uppercase() {
                member_alias = format!("_{}", member_alias);
            }
        }

        format!(
            "{}__{}{}",
            Self::alias_name(cube_name),
            member_alias,
            suffix
        )
    }

    pub fn quote_string(&self, string: &str) -> Result<String, CubeError> {
        Ok(format!("'{}'", string))
    }

    pub fn quote_identifier(&self, column_name: &str) -> Result<String, CubeError> {
        let quote = self.render.get_template("quotes/identifiers")?;
        let escape = self.render.get_template("quotes/escape")?;
        let column_name = if escape.starts_with('\\') {
            column_name.replace('\\', "\\\\")
        } else {
            column_name.to_string()
        };
        Ok(format!(
            "{}{}{}",
            quote,
            protect_identifier(column_name.replace(quote.as_str(), escape)),
            quote
        ))
    }

    pub fn column_aliased(&self, expr: &str, alias: &str) -> Result<String, CubeError> {
        let quoted_alias = self.quote_identifier(alias)?;
        self.render.render_template(
            "expressions/column_aliased",
            context! { expr => expr, quoted_alias => quoted_alias },
        )
    }

    pub fn column_reference(
        &self,
        table_name: &Option<String>,
        name: &str,
    ) -> Result<String, CubeError> {
        let table_name = if let Some(table_name) = table_name {
            Some(self.quote_identifier(table_name)?)
        } else {
            None
        };
        let name = self.quote_identifier(name)?;
        self.render.render_template(
            "expressions/column_reference",
            context! { table_name => table_name, name => name },
        )
    }

    pub fn group_any(&self, expr: &str) -> Result<String, CubeError> {
        self.render
            .render_template("functions/GROUP_ANY", context! { expr => expr })
    }

    pub fn is_null_expr(&self, expr: &str, negate: bool) -> Result<String, CubeError> {
        self.render.render_template(
            "expressions/is_null",
            context! { expr => expr, negate => negate },
        )
    }

    pub fn window_function(
        &self,
        fun_call: &str,
        partition_by_concat: &str,
        order_by_concat: &str,
        window_frame: &str,
    ) -> Result<String, CubeError> {
        self.render.render_template(
            "expressions/window_function",
            context! {
                fun_call => fun_call,
                partition_by_concat => partition_by_concat,
                order_by_concat => order_by_concat,
                window_frame => window_frame,
            },
        )
    }

    pub fn query_aliased(&self, query: &str, alias: &str) -> Result<String, CubeError> {
        let quoted_alias = self.quote_identifier(alias)?;
        self.render.render_template(
            "expressions/query_aliased",
            context! { query => query, quoted_alias => quoted_alias },
        )
    }

    /// Like [`Self::query_aliased`] but takes an alias that is already a final,
    /// quote-ready identifier and must not be re-quoted. Used for SQL-API
    /// sub-query joins, whose alias the SQL API emits pre-quoted and references
    /// verbatim in the ON condition.
    pub fn query_aliased_prequoted(
        &self,
        query: &str,
        quoted_alias: &str,
    ) -> Result<String, CubeError> {
        self.render.render_template(
            "expressions/query_aliased",
            context! { query => query, quoted_alias => quoted_alias },
        )
    }

    pub fn order_by(
        &self,
        expr: &str,
        index: Option<usize>,
        asc: bool,
    ) -> Result<String, CubeError> {
        self.render.render_template(
            "expressions/order_by",
            context! {
                expr => expr,
                index => index,
                asc => asc
            },
        )
    }

    pub fn cast(&self, expr: &str, data_type: &str) -> Result<String, CubeError> {
        self.render.render_template(
            "expressions/cast",
            context! {
                expr => expr,
                data_type => data_type,
            },
        )
    }

    /// The type a cast has to name to produce a NULL of `sql_type`.
    pub fn nullable_type(&self, sql_type: &str) -> Result<String, CubeError> {
        if !self.render.contains_template("types/nullable") {
            return Ok(sql_type.to_string());
        }

        self.render
            .render_template("types/nullable", context! { data_type => sql_type })
    }

    pub fn cast_to_string(&self, expr: &str) -> Result<String, CubeError> {
        let string_type = self.render.render_template("types/string", context! {})?;
        // The keys this counts may hold NULLs, and a dialect whose types reject one would
        // fail the whole query over a key it should simply not count
        let string_type = self.nullable_type(&string_type)?;
        self.cast(expr, &string_type)
    }

    pub fn count_distinct(&self, expr: &str) -> Result<String, CubeError> {
        self.render.render_template(
            "functions/COUNT_DISTINCT",
            context! {
                args_concat => expr,
            },
        )
    }

    pub fn max(&self, expr: &str) -> Result<String, CubeError> {
        self.render
            .render_template("functions/MAX", context! { args_concat => expr })
    }

    pub fn min(&self, expr: &str) -> Result<String, CubeError> {
        self.render
            .render_template("functions/MIN", context! { args_concat => expr })
    }

    pub fn concat_strings(&self, strings: &Vec<String>) -> Result<String, CubeError> {
        self.render.render_template(
            "expressions/concat_strings",
            context! {
                strings => strings,
            },
        )
    }

    pub fn wrap_segment_select(&self, expr: String) -> Result<String, CubeError> {
        self.render
            .render_template("expressions/wrap_segment_select", context! { expr => expr })
    }

    pub fn wrap_boolean_dimension(&self, expr: String) -> Result<String, CubeError> {
        self.render.render_template(
            "expressions/wrap_boolean_dimension",
            context! { expr => expr },
        )
    }

    pub fn wrap_segment_filter(&self, expr: String) -> Result<String, CubeError> {
        self.render
            .render_template("expressions/wrap_segment_filter", context! { expr => expr })
    }

    pub fn group_by(&self, items: Vec<TemplateGroupByColumn>) -> Result<String, CubeError> {
        self.render.render_template(
            "statements/group_by_exprs",
            context! {
                group_by => items
            },
        )
    }

    pub fn cte(&self, query: &str, alias: &str) -> Result<String, CubeError> {
        self.render.render_template(
            "statements/cte",
            context! {
                query => query,
                alias => alias
            },
        )
    }

    pub fn time_series_select(
        &self,
        from_date: String,
        to_date: String,
        seria: Vec<Vec<String>>,
    ) -> Result<String, CubeError> {
        self.render.render_template(
            "statements/time_series_select",
            context! {
                from_date => from_date,
                to_date => to_date,
                seria => seria
            },
        )
    }

    pub fn time_series_get_range(
        &self,
        max_expr: &str,
        min_expr: &str,
        max_name: &str,
        min_name: &str,
        from: &str,
    ) -> Result<String, CubeError> {
        let quoted_min_name = self.quote_identifier(min_name)?;
        let quoted_max_name = self.quote_identifier(max_name)?;
        self.render.render_template(
            "expressions/time_series_get_range",
            context! {
                max_expr => max_expr,
                min_expr => min_expr,
                from_prepared => from,
                quoted_min_name => quoted_min_name,
                quoted_max_name => quoted_max_name
            },
        )
    }

    pub fn calc_groups_join(
        &self,
        original_sql: Option<String>,
        groups: Vec<TemplateCalcGroup>,
    ) -> Result<String, CubeError> {
        let groups = groups
            .into_iter()
            .map(|g| -> Result<_, CubeError> {
                let TemplateCalcGroup {
                    name,
                    alias,
                    values,
                } = g;
                let name = self.quote_identifier(&name)?;
                let alias = self.quote_identifier(&alias)?;
                let values = values
                    .into_iter()
                    .map(|v| self.quote_string(&v))
                    .collect::<Result<Vec<_>, _>>()?;

                Ok(TemplateCalcGroup {
                    name,
                    alias,
                    values,
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        self.render.render_template(
            "statements/calc_groups_join",
            context! {
                original_sql => original_sql,
                groups => groups
            },
        )
    }

    pub fn select(
        &self,
        ctes: Vec<String>,
        from: &str,
        projection: Vec<TemplateProjectionColumn>,
        where_condition: Option<String>,
        group_by: Vec<TemplateGroupByColumn>,
        having: Option<String>,
        order_by: Vec<TemplateOrderByColumn>,
        // A number, or a param placeholder when the orchestrator substitutes the limit.
        limit: Option<minijinja::Value>,
        offset: Option<usize>,
        distinct: bool,
        recursive: bool,
    ) -> Result<String, CubeError> {
        self.render.render_template(
            "statements/select",
            context! {
                from_prepared => from,
                select_concat => projection,
                group_by => self.group_by(group_by)?,
                projection => projection,
                order_by => order_by,
                filter => where_condition,
                having => having,
                limit => limit,
                offset => offset,
                distinct => distinct,
                ctes => ctes,
                recursive => recursive,
            },
        )
    }

    pub fn join(
        &self,
        source: &str,
        condition: &str,
        join_type: &JoinType,
    ) -> Result<String, CubeError> {
        let join_type = match join_type {
            JoinType::Full => self.render.get_template("tesseract/join_types_full")?,
            JoinType::Inner => self.render.get_template("tesseract/join_types_inner")?,
            JoinType::Left => self.render.get_template("tesseract/join_types_left")?,
        };
        self.render.render_template(
            "statements/join",
            context! { source => source, condition => condition, join_type => join_type },
        )
    }

    pub fn binary_expr(&self, left: &str, op: &str, right: &str) -> Result<String, CubeError> {
        self.render.render_template(
            "expressions/binary",
            context! { left => left, op => op, right => right },
        )
    }

    pub fn join_by_dimension_conditions(
        &self,
        left_column: &String,
        right_column: &String,
        null_check: bool,
    ) -> Result<String, CubeError> {
        let null_check = if null_check {
            if self.supports_is_not_distinct_from() {
                let is_not_distinct_from_op = self
                    .render
                    .render_template("operators/is_not_distinct_from", context! {})?;

                return self.binary_expr(left_column, &is_not_distinct_from_op, right_column);
            }
            if self.supports_is_not_distinct_from_expr() {
                return self.render.render_template(
                    "expressions/is_not_distinct_from",
                    context! { left => left_column.as_str(), right => right_column.as_str() },
                );
            }
            format!(
                " OR ({} AND {})",
                self.is_null_expr(&left_column, false)?,
                self.is_null_expr(&right_column, false)?
            )
        } else {
            format!("")
        };

        Ok(format!(
            "({} = {}{})",
            left_column, right_column, null_check
        ))
    }

    /// The dialect opts into assembling multi-stage results with UNION ALL +
    /// GROUP BY by giving the NULL that pads the union branches. It must unify
    /// with a column of any type, so it is untyped where the dialect allows it.
    pub fn supports_union_full_key_aggregate(&self) -> bool {
        self.render
            .contains_template("tesseract/full_key_aggregate_union_null")
    }

    pub fn full_key_aggregate_union_null(&self) -> Result<String, CubeError> {
        self.render
            .render_template("tesseract/full_key_aggregate_union_null", context! {})
    }

    pub fn supports_full_join(&self) -> bool {
        self.render.contains_template("tesseract/join_types_full")
    }

    pub fn supports_is_not_distinct_from(&self) -> bool {
        self.render
            .contains_template("operators/is_not_distinct_from")
    }

    pub fn supports_is_not_distinct_from_expr(&self) -> bool {
        self.render
            .contains_template("expressions/is_not_distinct_from")
    }

    pub fn supports_generated_time_series(
        &self,
        predifined_granularity: bool,
    ) -> Result<bool, CubeError> {
        Ok(self
            .render
            .contains_template("statements/generated_time_series_select")
            && (predifined_granularity
                || self
                    .driver_tools()
                    .support_generated_series_for_custom_td()?))
    }

    /// Whether the dialect's generated time series is a self-referencing
    /// recursive CTE that must be wrapped in `WITH RECURSIVE` (e.g. MySQL).
    /// MSSQL also uses a recursive CTE but relies on implicit recursion (plain
    /// `WITH`), so it does not set this marker.
    pub fn generated_time_series_is_recursive(&self) -> bool {
        self.render
            .contains_template("statements/generated_time_series_recursive")
    }

    pub fn generated_time_series_select(
        &self,
        date_from: &str,
        date_to: &str,
        start: &str,
        end: &str,
        granularity: &str,
        granularity_offset: &Option<String>,
        minimal_time_unit: &str,
        series_name: &str,
    ) -> Result<String, CubeError> {
        self.render.render_template(
            "statements/generated_time_series_select",
            context! {date_from => date_from, date_to => date_to, start => start, end => end, granularity => granularity, granularity_offset => granularity_offset, minimal_time_unit => minimal_time_unit, series_name => series_name },
        )
    }
    pub fn generated_time_series_with_cte_range_source(
        &self,
        range_source: &str,
        min_name: &str,
        max_name: &str,
        granularity: &str,
        minimal_time_unit: &str,
        series_name: &str,
    ) -> Result<String, CubeError> {
        self.render.render_template(
            "statements/generated_time_series_with_cte_range_source",
            context! {
                range_source => range_source,
                min_name => min_name,
                max_name => max_name,
                granularity => granularity,
                minimal_time_unit => minimal_time_unit,
                series_name => series_name,
            },
        )
    }

    pub fn param(&self, param_index: usize) -> Result<String, CubeError> {
        self.render
            .render_template("params/param", context! { param_index => param_index })
    }

    pub fn case(
        &self,
        expr: Option<String>,
        when_then: Vec<(String, String)>,
        else_expr: Option<String>,
    ) -> Result<String, CubeError> {
        self.render.render_template(
            "expressions/case",
            context! { expr => expr, when_then => when_then, else_expr => else_expr },
        )
    }

    pub fn scalar_function(
        &self,
        scalar_function: String,
        args: Vec<String>,
        date_part: Option<String>,
        interval: Option<String>,
    ) -> Result<String, CubeError> {
        let function = scalar_function.to_string().to_uppercase();
        let args_concat = args.join(", ");
        self.render.render_template(
            &format!("functions/{}", function),
            context! {
                args_concat => args_concat,
                args => args,
                date_part => date_part,
                interval => interval,
            },
        )
    }

    pub fn equals(
        &self,
        column: String,
        value: String,
        is_null_check: bool,
    ) -> Result<String, CubeError> {
        self.render.render_template(
            &"filters/equals",
            context! {
                value => value,
                is_null_check => self.additional_null_check(is_null_check, &column)?,
                column => column,
            },
        )
    }

    pub fn not_equals(
        &self,
        column: String,
        value: String,
        is_null_check: bool,
    ) -> Result<String, CubeError> {
        self.render.render_template(
            &"filters/not_equals",
            context! {
                value => value,
                is_null_check => self.additional_null_check(is_null_check, &column)?,
                column => column,
            },
        )
    }

    pub fn time_range_filter(
        &self,
        column: String,
        from_timestamp: String,
        to_timestamp: String,
    ) -> Result<String, CubeError> {
        self.render.render_template(
            &"filters/time_range_filter",
            context! {
                column => column,
                from_timestamp => from_timestamp,
                to_timestamp => to_timestamp,
            },
        )
    }

    pub fn time_not_in_range_filter(
        &self,
        column: String,
        from_timestamp: String,
        to_timestamp: String,
    ) -> Result<String, CubeError> {
        self.render.render_template(
            &"filters/time_not_in_range_filter",
            context! {
                column => column,
                from_timestamp => from_timestamp,
                to_timestamp => to_timestamp,
            },
        )
    }

    pub fn in_where(
        &self,
        column: String,
        values: Vec<String>,
        is_null_check: bool,
    ) -> Result<String, CubeError> {
        let values_concat = values.join(", ");
        self.render.render_template(
            &"filters/in",
            context! {
                is_null_check => self.additional_null_check(is_null_check, &column)?,
                values_concat => values_concat,
                column => column,
            },
        )
    }

    pub fn not_in_where(
        &self,
        column: String,
        values: Vec<String>,
        is_null_check: bool,
    ) -> Result<String, CubeError> {
        let values_concat = values.join(", ");
        self.render.render_template(
            &"filters/not_in",
            context! {
                is_null_check => self.additional_null_check(is_null_check, &column)?,
                values_concat => values_concat,
                column => column,
            },
        )
    }

    /// The dialect's own form of an IN list over a member of `member_type`, for a
    /// dialect that cannot compare one with a plain IN. `None` when the dialect has
    /// none and the generic IN applies.
    pub fn typed_in_where(
        &self,
        member_type: &str,
        column: String,
        values: &[String],
        is_null_check: bool,
        negated: bool,
    ) -> Result<Option<String>, CubeError> {
        let operator = if negated { "not_in" } else { "in" };
        let template = format!("filters/{}_{}", member_type, operator);
        if !self.render.contains_template(&template) {
            return Ok(None);
        }
        self.render
            .render_template(
                &template,
                context! {
                    is_null_check => self.additional_null_check(is_null_check, &column)?,
                    values => values,
                    column => column,
                },
            )
            .map(Some)
    }

    pub fn or_is_null_check(&self, column: String) -> Result<String, CubeError> {
        self.render.render_template(
            &"filters/or_is_null_check",
            context! {
                column => column,
            },
        )
    }

    pub fn set_where(&self, column: String) -> Result<String, CubeError> {
        self.render.render_template(
            &"filters/set_where",
            context! {
                column => column,
            },
        )
    }

    pub fn not_set_where(&self, column: String) -> Result<String, CubeError> {
        self.render.render_template(
            &"filters/not_set_where",
            context! {
                column => column,
            },
        )
    }

    pub fn gt(&self, column: String, param: String) -> Result<String, CubeError> {
        self.render.render_template(
            &"filters/gt",
            context! {
                column => column,
                param => param
            },
        )
    }

    pub fn always_true(&self) -> Result<String, CubeError> {
        Ok(self.render.get_template("filters/always_true")?.clone())
    }

    pub fn gte(&self, column: String, param: String) -> Result<String, CubeError> {
        self.render.render_template(
            &"filters/gte",
            context! {
                column => column,
                param => param
            },
        )
    }

    pub fn lt(&self, column: String, param: String) -> Result<String, CubeError> {
        self.render.render_template(
            &"filters/lt",
            context! {
                column => column,
                param => param
            },
        )
    }

    pub fn lte(&self, column: String, param: String) -> Result<String, CubeError> {
        self.render.render_template(
            &"filters/lte",
            context! {
                column => column,
                param => param
            },
        )
    }

    pub fn series_bounds_cast(&self, expr: &str) -> Result<String, CubeError> {
        self.render
            .render_template(&"tesseract/series_bounds_cast", context! { expr => expr })
    }

    pub fn bool_param_cast(&self, expr: &str) -> Result<String, CubeError> {
        self.render
            .render_template(&"tesseract/bool_param_cast", context! { expr => expr })
    }

    /// A dialect may compare a boolean member through a cast of the column too,
    /// trading index use for columns of other types; the rest compare it as it is.
    pub fn bool_column_cast(&self, expr: &str) -> Result<String, CubeError> {
        const TEMPLATE_NAME: &str = "tesseract/bool_column_cast";

        if !self.render.contains_template(TEMPLATE_NAME) {
            return Ok(expr.to_string());
        }
        self.render
            .render_template(TEMPLATE_NAME, context! { expr => expr })
    }

    /// `is_integer` lets a dialect cast whole-number values to an integer type,
    /// keeping them exact and comparable with integer columns without coercing the column.
    pub fn number_param_cast(&self, expr: &str, is_integer: bool) -> Result<String, CubeError> {
        self.render.render_template(
            &"tesseract/number_param_cast",
            context! { expr => expr, is_integer => is_integer },
        )
    }

    pub fn time_in_list_column_cast(&self, expr: &str) -> Result<String, CubeError> {
        self.render.render_template(
            &"tesseract/time_in_list_column_cast",
            context! { expr => expr },
        )
    }

    pub fn time_in_list_param_cast(&self, expr: &str) -> Result<String, CubeError> {
        self.render.render_template(
            &"tesseract/time_in_list_param_cast",
            context! { expr => expr },
        )
    }

    /// A dialect that cannot compare a time member with a bare string value
    /// parses the value; the rest compare it as it is.
    pub fn time_param_cast(&self, expr: &str) -> Result<String, CubeError> {
        const TEMPLATE_NAME: &str = "tesseract/time_param_cast";

        if !self.render.contains_template(TEMPLATE_NAME) {
            return Ok(expr.to_string());
        }
        self.render
            .render_template(TEMPLATE_NAME, context! { expr => expr })
    }

    pub fn like_escape_char(&self) -> Result<Option<char>, CubeError> {
        const TEMPLATE_NAME: &str = "filters/like_escape_char";

        if !self.render.contains_template(TEMPLATE_NAME) {
            return Ok(None);
        }

        let rendered = self.render.render_template(TEMPLATE_NAME, context! {})?;
        let mut characters = rendered.chars();
        match (characters.next(), characters.next()) {
            (Some(character), None) => Ok(Some(character)),
            _ => Err(CubeError::internal(format!(
                "{TEMPLATE_NAME} must render exactly one character"
            ))),
        }
    }

    pub fn additional_null_check(&self, need: bool, column: &String) -> Result<String, CubeError> {
        if need {
            self.or_is_null_check(column.clone())
        } else {
            Ok(String::default())
        }
    }

    pub fn ilike(
        &self,
        column: &str,
        value: &str,
        start_wild: bool,
        end_wild: bool,
        not: bool,
    ) -> Result<String, CubeError> {
        let pattern = self.render.render_template(
            &"filters/like_pattern",
            context! {
                start_wild => start_wild,
                value => value,
                end_wild => end_wild
            },
        )?;
        self.render.render_template(
            &"tesseract/ilike",
            context! {
                expr => column,
                negated => not,
                pattern => pattern
            },
        )
    }
    pub fn rolling_window_expr_timestamp_cast(&self, value: &str) -> Result<String, CubeError> {
        self.render.render_template(
            &"expressions/rolling_window_expr_timestamp_cast",
            context! {
                value => value

            },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_fixtures::cube_bridge::{MockDriverTools, MockSqlTemplatesRender};
    use std::collections::HashMap;

    fn plan_templates_with(extra_templates: Vec<(&str, &str)>) -> PlanSqlTemplates {
        if extra_templates.is_empty() {
            let driver_tools = Rc::new(MockDriverTools::new());
            return PlanSqlTemplates::try_new(driver_tools, false).unwrap();
        }
        // Build a minimal template set with only what join_by_dimension_conditions needs
        let mut t: HashMap<String, String> = HashMap::new();
        t.insert(
            "expressions/binary".to_string(),
            "({{ left }} {{ op }} {{ right }})".to_string(),
        );
        t.insert(
            "expressions/is_null".to_string(),
            "({{ expr }} IS {% if negate %}NOT {% endif %}NULL)".to_string(),
        );
        for (k, v) in extra_templates {
            t.insert(k.to_string(), v.to_string());
        }
        let render = MockSqlTemplatesRender::try_new(t).unwrap();
        let driver_tools = Rc::new(MockDriverTools::with_sql_templates(render));
        PlanSqlTemplates::try_new(driver_tools, false).unwrap()
    }

    #[test]
    fn test_quote_identifier_doubles_the_quote() {
        let templates =
            plan_templates_with(vec![("quotes/identifiers", "`"), ("quotes/escape", "``")]);

        assert_eq!(templates.quote_identifier("a`b\\").unwrap(), "`a``b\\`");
    }

    #[test]
    fn test_quote_identifier_escapes_backslashes_before_a_backslash_escaped_quote() {
        let templates =
            plan_templates_with(vec![("quotes/identifiers", "`"), ("quotes/escape", "\\`")]);

        assert_eq!(templates.quote_identifier("a`b").unwrap(), "`a\\`b`");
        assert_eq!(templates.quote_identifier("a\\`b").unwrap(), "`a\\\\\\`b`");
        assert_eq!(templates.quote_identifier("a\\").unwrap(), "`a\\\\`");
    }

    #[test]
    fn test_nullable_type_is_the_type_itself_where_the_dialect_names_nothing() {
        let templates = plan_templates_with(vec![]);

        assert_eq!(templates.nullable_type("integer").unwrap(), "integer");
    }

    #[test]
    fn test_nullable_type_is_the_form_the_dialect_names() {
        let templates = plan_templates_with(vec![("types/nullable", "Nullable({{ data_type }})")]);

        assert_eq!(
            templates.nullable_type("integer").unwrap(),
            "Nullable(integer)"
        );
    }

    #[test]
    fn test_join_condition_no_null_check() {
        let templates = plan_templates_with(vec![]);
        let left = "t1.col".to_string();
        let right = "t2.col".to_string();

        let result = templates
            .join_by_dimension_conditions(&left, &right, false)
            .unwrap();
        assert_eq!(result, "(t1.col = t2.col)");
    }

    #[test]
    fn test_join_condition_null_check_fallback_or_is_null() {
        // No is_not_distinct_from templates → falls back to OR (IS NULL AND IS NULL)
        let templates = plan_templates_with(vec![]);
        let left = "t1.col".to_string();
        let right = "t2.col".to_string();

        let result = templates
            .join_by_dimension_conditions(&left, &right, true)
            .unwrap();
        assert_eq!(
            result,
            "(t1.col = t2.col OR ((t1.col IS NULL) AND (t2.col IS NULL)))"
        );
    }

    #[test]
    fn test_join_condition_null_check_binary_operator() {
        // Postgres/BigQuery/Snowflake style: binary operator IS NOT DISTINCT FROM
        let templates = plan_templates_with(vec![(
            "operators/is_not_distinct_from",
            "IS NOT DISTINCT FROM",
        )]);
        let left = "t1.col".to_string();
        let right = "t2.col".to_string();

        let result = templates
            .join_by_dimension_conditions(&left, &right, true)
            .unwrap();
        assert_eq!(result, "(t1.col IS NOT DISTINCT FROM t2.col)");
    }

    #[test]
    fn test_join_condition_null_check_expression_template() {
        // ClickHouse style: function-call isNotDistinctFrom(left, right)
        let templates = plan_templates_with(vec![(
            "expressions/is_not_distinct_from",
            "isNotDistinctFrom({{ left }}, {{ right }})",
        )]);
        let left = "t1.col".to_string();
        let right = "t2.col".to_string();

        let result = templates
            .join_by_dimension_conditions(&left, &right, true)
            .unwrap();
        assert_eq!(result, "isNotDistinctFrom(t1.col, t2.col)");
    }

    #[test]
    fn test_join_condition_binary_operator_takes_precedence_over_expression() {
        // When both templates exist, the binary operator should be used
        let templates = plan_templates_with(vec![
            ("operators/is_not_distinct_from", "IS NOT DISTINCT FROM"),
            (
                "expressions/is_not_distinct_from",
                "isNotDistinctFrom({{ left }}, {{ right }})",
            ),
        ]);
        let left = "t1.col".to_string();
        let right = "t2.col".to_string();

        let result = templates
            .join_by_dimension_conditions(&left, &right, true)
            .unwrap();
        assert_eq!(result, "(t1.col IS NOT DISTINCT FROM t2.col)");
    }
}
