//! Translates [`BaseQueryOptions`] into a finalized [`QueryProperties`] —
//! resolves member/segment/filter/order references against the cube
//! evaluator and folds them into the typed builder.

use std::collections::HashSet;
use std::rc::Rc;

use cubenativeutils::CubeError;
use itertools::Itertools;

use crate::cube_bridge::base_query_options::{
    BaseQueryOptions, FilterItem as NativeFilterItem, FilterValue,
};
use crate::cube_bridge::member_expression::{
    MemberExpressionDefinition, MemberExpressionExpressionDef,
};
use crate::cube_bridge::options_member::OptionsMember;
use crate::cube_bridge::view_filter_definition::ViewFilterDefinition;
use crate::logical_plan::LogicalSubqueryJoinItem;

use super::filter::compiler::FilterCompiler;
use super::filter::{map_filter_items, BaseSegment, FilterItem};
use super::join_hints::JoinHints;
use super::query_properties::{OrderByItem, QueryProperties};
use super::row_limit::RowLimit;
use super::state::State;
use super::symbols::transforms::{self, patch_measure};
use super::{
    Compiler, CubeId, GranularityHelper, MemberExpressionExpression, MemberExpressionSymbol,
    MemberSymbol, SymbolPath, SymbolPathType, TimeDimensionSymbol,
};

/// One-shot translator from [`BaseQueryOptions`] into a finalized
/// [`QueryProperties`].
pub struct QueryPropertiesCompiler {
    query_tools: Rc<State>,
}

impl QueryPropertiesCompiler {
    pub fn new(query_tools: Rc<State>) -> Self {
        Self { query_tools }
    }

    pub fn build(
        self,
        options: Rc<dyn BaseQueryOptions>,
    ) -> Result<Rc<QueryProperties>, CubeError> {
        let options = options.as_ref();
        let evaluator_compiler_cell = self.query_tools.compiler().clone();
        let mut evaluator_compiler = evaluator_compiler_cell.borrow_mut();

        let dimensions = self.compile_dimensions(&mut evaluator_compiler, options)?;
        let time_dimensions_raw = self.compile_time_dimensions(&mut evaluator_compiler, options)?;
        Self::reject_granularity_spelled_twice(
            &dimensions
                .iter()
                .chain(time_dimensions_raw.iter())
                .cloned()
                .collect::<Vec<_>>(),
        )?;
        let measures = self.compile_measures(&mut evaluator_compiler, options)?;
        let segments = self.compile_segments(&mut evaluator_compiler, options)?;

        let (dimensions_filters, time_dimensions_filters, measures_filters) = self
            .compile_filters(
                &mut evaluator_compiler,
                options,
                &dimensions,
                &time_dimensions_raw,
                &measures,
            )?;

        // FIXME may be this filter should be applied on other place
        let time_dimensions = Self::filter_time_dimensions_with_granularity(time_dimensions_raw);

        let order_by = self.compile_order_by(
            &mut evaluator_compiler,
            options,
            &dimensions,
            &time_dimensions,
            &measures,
        )?;
        let pre_aggregation_query = options.static_data().pre_aggregation_query.unwrap_or(false);
        let total_query = self.query_tools.request_options().is_total_query();
        // No default order for a pre-aggregation build or a total query: it is pointless
        // there and breaks streaming pre-aggregations, whose target only accepts an
        // unsorted projection/filter over the source.
        let order_by = order_by.unwrap_or_else(|| {
            if pre_aggregation_query || total_query {
                vec![]
            } else {
                QueryProperties::default_order(&dimensions, &time_dimensions, &measures)
            }
        });
        // A pre-aggregation build stores aggregations for later rollup, so measures
        // with a mergeable state form must materialize the state, not the final value.
        let (measures, measures_filters) = if pre_aggregation_query {
            let measures = measures
                .iter()
                .map(transforms::measures_as_state)
                .collect::<Result<Vec<_>, _>>()?;
            let measures_filters =
                map_filter_items(&measures_filters, &transforms::measures_as_state)?;
            (measures, measures_filters)
        } else {
            (measures, measures_filters)
        };

        let row_limit = options
            .static_data()
            .row_limit
            .as_ref()
            .and_then(|v| RowLimit::parse(v));
        let offset = options
            .static_data()
            .offset
            .as_ref()
            .and_then(|v| v.parse::<usize>().ok());
        let ungrouped = options.static_data().ungrouped.unwrap_or(false);
        let query_join_hints = Rc::new(JoinHints::from_bridge(
            &options.join_hints()?.unwrap_or_default(),
        ));

        let subquery_joins = self.compile_subquery_joins(&mut evaluator_compiler, options)?;

        QueryProperties::builder()
            .query_tools(self.query_tools)
            .measures(measures)
            .dimensions(dimensions)
            .time_dimensions(time_dimensions)
            .time_dimensions_filters(time_dimensions_filters)
            .dimensions_filters(dimensions_filters)
            .measures_filters(measures_filters)
            .segments(segments)
            .order_by(order_by)
            .row_limit(row_limit)
            .offset(offset)
            .ungrouped(ungrouped)
            .pre_aggregation_query(pre_aggregation_query)
            .query_join_hints(query_join_hints)
            .subquery_joins(subquery_joins)
            .build()
    }

    /// Compiles SQL-API `subqueryJoins` into [`LogicalSubqueryJoinItem`]s:
    /// keeps the opaque sub-query `sql`/`alias`/`joinType` and compiles the
    /// `on` condition (a member expression) into a `SqlCall` bound to its
    /// declared cube.
    fn compile_subquery_joins(
        &self,
        evaluator_compiler: &mut Compiler,
        options: &dyn BaseQueryOptions,
    ) -> Result<Vec<LogicalSubqueryJoinItem>, CubeError> {
        let Some(subquery_joins) = options.subquery_joins()? else {
            return Ok(Vec::new());
        };
        subquery_joins
            .iter()
            .map(|join| -> Result<LogicalSubqueryJoinItem, CubeError> {
                let static_data = join.static_data();
                let on = join.on()?;
                let on_cube_name =
                    CubeId::cube(on.static_data().cube_name.clone().unwrap_or_default());
                let on_sql = match on.expression()? {
                    MemberExpressionExpressionDef::Sql(sql) => {
                        evaluator_compiler.compile_sql_call(&on_cube_name, sql)?
                    }
                    MemberExpressionExpressionDef::Struct(_) => {
                        return Err(CubeError::user(
                            "Struct expression is not supported for subquery join condition"
                                .to_string(),
                        ));
                    }
                };
                let join_type = static_data
                    .join_type
                    .clone()
                    .unwrap_or_else(|| "LEFT".to_string());
                Ok(LogicalSubqueryJoinItem {
                    sql: static_data.sql.clone(),
                    alias: static_data.alias.clone(),
                    join_type,
                    on_sql,
                })
            })
            .collect()
    }

    fn compile_dimensions(
        &self,
        evaluator_compiler: &mut Compiler,
        options: &dyn BaseQueryOptions,
    ) -> Result<Vec<Rc<MemberSymbol>>, CubeError> {
        let Some(dimensions) = options.dimensions()? else {
            return Ok(Vec::new());
        };
        dimensions
            .iter()
            .map(|d| match d {
                OptionsMember::MemberName(member_name) => {
                    evaluator_compiler.add_dimension_evaluator(member_name.clone())
                }
                OptionsMember::MemberExpression(member_expression) => {
                    Self::compile_member_expression_dimension(evaluator_compiler, member_expression)
                }
            })
            .collect()
    }

    // Struct expressions are rejected; only SQL calls are accepted here.
    fn compile_member_expression_dimension(
        evaluator_compiler: &mut Compiler,
        member_expression: &Rc<dyn MemberExpressionDefinition>,
    ) -> Result<Rc<MemberSymbol>, CubeError> {
        let cube_name = CubeId::cube(
            member_expression
                .static_data()
                .cube_name
                .clone()
                .unwrap_or_default(),
        );
        let name = member_expression
            .static_data()
            .expression_name
            .clone()
            .unwrap_or_default();
        let expression_call = match member_expression.expression()? {
            MemberExpressionExpressionDef::Sql(sql) => {
                evaluator_compiler.compile_sql_call(&cube_name, sql)?
            }
            MemberExpressionExpressionDef::Struct(_) => {
                return Err(CubeError::user(
                    "Expression struct not supported for dimension".to_string(),
                ));
            }
        };
        let cube_symbol = evaluator_compiler.add_cube_table_evaluator(cube_name.clone(), vec![])?;
        let member_expression_symbol = MemberExpressionSymbol::try_new(
            cube_symbol,
            name,
            MemberExpressionExpression::SqlCall(expression_call),
            member_expression.static_data().definition.clone(),
            None,
            vec![cube_name],
        )?;
        Ok(MemberSymbol::new_member_expression(
            member_expression_symbol,
        ))
    }

    fn compile_time_dimensions(
        &self,
        evaluator_compiler: &mut Compiler,
        options: &dyn BaseQueryOptions,
    ) -> Result<Vec<Rc<MemberSymbol>>, CubeError> {
        let Some(time_dimensions) = &options.static_data().time_dimensions else {
            return Ok(Vec::new());
        };
        time_dimensions
            .iter()
            .map(|d| -> Result<Rc<MemberSymbol>, CubeError> {
                let base_symbol =
                    evaluator_compiler.add_dimension_evaluator(d.dimension.clone())?;
                let granularity_obj = GranularityHelper::make_granularity_obj(
                    self.query_tools.cube_evaluator().clone(),
                    evaluator_compiler,
                    &base_symbol,
                    d.granularity.clone(),
                )?;
                let date_range_tuple = if let Some(date_range) = &d.date_range {
                    assert_eq!(date_range.len(), 2);
                    Some((date_range[0].clone(), date_range[1].clone()))
                } else {
                    None
                };
                // Honor an explicit `memberToAlias` override for the granularized
                // member. The SQL API (cubesql) keys it `{member}.{granularity}`
                // (dotted) and references the CubeScan column by that alias; the
                // default `{base alias}_{granularity}` would otherwise mismatch.
                let alias_override = d.granularity.as_ref().and_then(|granularity| {
                    evaluator_compiler.alias_for_member(&format!(
                        "{}.{}",
                        base_symbol.full_name(),
                        granularity
                    ))
                });
                Ok(MemberSymbol::new_time_dimension(
                    TimeDimensionSymbol::new_with_alias(
                        base_symbol,
                        d.granularity.clone(),
                        granularity_obj,
                        date_range_tuple,
                        alias_override,
                    ),
                ))
            })
            .collect()
    }

    // Two spellings of one predefined granularity (`Week`, `week`) are one member
    // with two aliases, which the planner can't carry as separate columns.
    fn reject_granularity_spelled_twice(symbols: &[Rc<MemberSymbol>]) -> Result<(), CubeError> {
        let spellings = symbols
            .iter()
            .filter_map(|symbol| {
                // Without a granularity a time dimension reads as `day` but names none.
                let time_dimension = symbol.as_time_dimension().ok()?;
                time_dimension.granularity().as_ref()?;
                Some((symbol, time_dimension.alias_suffix()))
            })
            .collect::<Vec<_>>();
        for (i, (symbol, spelling)) in spellings.iter().enumerate() {
            let twin = spellings[..i].iter().find(|(other, other_spelling)| {
                other.id() == symbol.id() && other_spelling != spelling
            });
            if let Some((_, twin_spelling)) = twin {
                return Err(CubeError::user(format!(
                    "Time dimension {} is requested twice with the same granularity spelled \
                     differently ({} and {}); use one spelling",
                    symbol.full_name(),
                    twin_spelling,
                    spelling
                )));
            }
        }
        Ok(())
    }

    fn compile_measures(
        &self,
        evaluator_compiler: &mut Compiler,
        options: &dyn BaseQueryOptions,
    ) -> Result<Vec<Rc<MemberSymbol>>, CubeError> {
        let Some(measures) = options.measures()? else {
            return Ok(Vec::new());
        };
        measures
            .iter()
            .map(|d| match d {
                OptionsMember::MemberName(member_name) => {
                    evaluator_compiler.add_measure_evaluator(member_name.clone())
                }
                OptionsMember::MemberExpression(member_expression) => {
                    Self::compile_member_expression_measure(evaluator_compiler, member_expression)
                }
            })
            .collect()
    }

    // Accepts either a SQL call or a `PatchMeasure` struct; other struct
    // expression types are rejected.
    fn compile_member_expression_measure(
        evaluator_compiler: &mut Compiler,
        member_expression: &Rc<dyn MemberExpressionDefinition>,
    ) -> Result<Rc<MemberSymbol>, CubeError> {
        let static_data = member_expression.static_data();
        let cube_name = CubeId::cube(static_data.cube_name.clone().unwrap_or_default());
        let name = if let Some(name) = &static_data.expression_name {
            name.clone()
        } else if let Some(name) = &static_data.name {
            format!("{}.{}", cube_name, name)
        } else {
            String::new()
        };
        let expression = match member_expression.expression()? {
            MemberExpressionExpressionDef::Sql(sql) => MemberExpressionExpression::SqlCall(
                evaluator_compiler.compile_sql_call(&cube_name, sql)?,
            ),
            MemberExpressionExpressionDef::Struct(expr) => {
                if expr.static_data().expression_type != "PatchMeasure" {
                    return Err(CubeError::user(
                        "Only `PatchMeasure` type of member expression is supported".to_string(),
                    ));
                }

                let Some(source_measure) = &expr.static_data().source_measure else {
                    return Err(CubeError::user(
                        "Source measure is required for `PatchMeasure` type of member expression"
                            .to_string(),
                    ));
                };

                let new_measure_type = expr.static_data().replace_aggregation_type.clone();
                let mut filters_to_add = vec![];
                if let Some(add_filters) = expr.add_filters()? {
                    for filter in add_filters.iter() {
                        let node =
                            evaluator_compiler.compile_sql_call(&cube_name, filter.sql()?)?;
                        filters_to_add.push(node);
                    }
                }
                let source_measure_compiled =
                    evaluator_compiler.add_measure_evaluator(source_measure.clone())?;
                // A reference — a view member or an in-cube proxy — has no
                // aggregation to patch. Resolve the reference chain to the
                // owning cube measure so the filter is pushed inside the
                // aggregation (`SUM(CASE WHEN ... END)`); a no-op for plain cube
                // measures.
                let resolved_source = source_measure_compiled.clone().resolve_reference_chain();
                let symbol = if let Ok(source_measure) = resolved_source.as_measure() {
                    let patched_measure =
                        patch_measure(&source_measure, new_measure_type, filters_to_add)?;
                    MemberSymbol::new_measure(patched_measure)
                } else {
                    source_measure_compiled
                };
                MemberExpressionExpression::PatchedSymbol(symbol)
            }
        };
        let cube_symbol = evaluator_compiler.add_cube_table_evaluator(cube_name.clone(), vec![])?;
        let member_expression_symbol = MemberExpressionSymbol::try_new(
            cube_symbol,
            name,
            expression,
            static_data.definition.clone(),
            None,
            vec![cube_name],
        )?;
        Ok(MemberSymbol::new_member_expression(
            member_expression_symbol,
        ))
    }

    fn compile_segments(
        &self,
        evaluator_compiler: &mut Compiler,
        options: &dyn BaseQueryOptions,
    ) -> Result<Vec<FilterItem>, CubeError> {
        let Some(segments) = options.segments()? else {
            return Ok(Vec::new());
        };
        segments
            .iter()
            .map(|d| -> Result<_, CubeError> {
                let segment = match d {
                    OptionsMember::MemberName(member_name) => {
                        self.compile_named_segment(evaluator_compiler, member_name)?
                    }
                    OptionsMember::MemberExpression(member_expression) => {
                        Self::compile_member_expression_segment(
                            evaluator_compiler,
                            member_expression,
                        )?
                    }
                };
                Ok(FilterItem::Segment(segment))
            })
            .collect()
    }

    fn compile_named_segment(
        &self,
        evaluator_compiler: &mut Compiler,
        member_name: &str,
    ) -> Result<Rc<BaseSegment>, CubeError> {
        let path = SymbolPath::parse(self.query_tools.model_cubes(), member_name)?;
        if path.path_type() != &SymbolPathType::Segment {
            return Err(CubeError::user(format!(
                "'{}' is not a segment",
                member_name
            )));
        }
        let cube_name = path.cube_id().clone();
        let name = path.symbol_name().clone();
        let definition = self
            .query_tools
            .cube_evaluator()
            .segment_by_path(path.member_id()?.target_path())?;
        let expression_evaluator =
            evaluator_compiler.compile_sql_call(&cube_name, definition.sql()?)?;
        let cube_symbol = evaluator_compiler.add_cube_table_evaluator(cube_name, vec![])?;
        BaseSegment::try_new(expression_evaluator, cube_symbol, name, false)
    }

    fn compile_member_expression_segment(
        evaluator_compiler: &mut Compiler,
        member_expression: &Rc<dyn MemberExpressionDefinition>,
    ) -> Result<Rc<BaseSegment>, CubeError> {
        let cube_name = CubeId::cube(
            member_expression
                .static_data()
                .cube_name
                .clone()
                .unwrap_or_default(),
        );
        let name = member_expression
            .static_data()
            .expression_name
            .clone()
            .unwrap_or_default();
        let expression_evaluator = match member_expression.expression()? {
            MemberExpressionExpressionDef::Sql(sql) => {
                evaluator_compiler.compile_sql_call(&cube_name, sql)?
            }
            MemberExpressionExpressionDef::Struct(_) => {
                return Err(CubeError::user(
                    "Expression struct not supported for segment".to_string(),
                ));
            }
        };
        let cube_symbol = evaluator_compiler.add_cube_table_evaluator(cube_name, vec![])?;
        BaseSegment::try_new(expression_evaluator, cube_symbol, name, true)
    }

    // Returns `(dimension_filters, time_dimension_filters, measure_filters)`.
    // Includes:
    //   - explicit `options.filters` entries,
    //   - the implicit `dateRange` filter carried by each time dimension,
    //   - default-value filters declared on any view active in the query.
    fn compile_filters(
        &self,
        evaluator_compiler: &mut Compiler,
        options: &dyn BaseQueryOptions,
        dimensions: &[Rc<MemberSymbol>],
        time_dimensions: &[Rc<MemberSymbol>],
        measures: &[Rc<MemberSymbol>],
    ) -> Result<(Vec<FilterItem>, Vec<FilterItem>, Vec<FilterItem>), CubeError> {
        let mut filter_compiler =
            FilterCompiler::new(evaluator_compiler, self.query_tools.query_tools().clone());
        if let Some(filters) = &options.static_data().filters {
            for filter in filters {
                filter_compiler.add_item(filter)?;
            }
        }
        for time_dimension in time_dimensions {
            filter_compiler.add_time_dimension_item(time_dimension)?;
        }
        self.apply_view_default_filters(
            &mut filter_compiler,
            dimensions,
            time_dimensions,
            measures,
        )?;
        Ok(filter_compiler.extract_result())
    }

    fn apply_view_default_filters(
        &self,
        filter_compiler: &mut FilterCompiler,
        dimensions: &[Rc<MemberSymbol>],
        time_dimensions: &[Rc<MemberSymbol>],
        measures: &[Rc<MemberSymbol>],
    ) -> Result<(), CubeError> {
        // Filter members are materialized once — we can't keep an immutable
        // borrow on `filter_compiler` while later calling `add_item` (mutable
        // borrow) on it inside the apply loop below.
        let filter_members: Vec<Rc<MemberSymbol>> = filter_compiler
            .iter_all_items()
            .flat_map(|f| f.all_member_evaluators())
            .collect();

        // `unless` is intentionally filter-only: adding a member to the
        // projection (dimension / measure / time dimension) should never
        // silently change the row set, so a projection alone is not enough
        // to drop the default filter. Only an explicit filter on the member
        // counts as an "override" and releases the guard.
        let mentioned_in_filters: HashSet<String> =
            filter_members.iter().map(|s| s.full_name()).collect();

        let cube_evaluator = self.query_tools.cube_evaluator();
        let mut visited_cubes: HashSet<CubeId> = HashSet::new();
        let mut pending_view_filters: Vec<Rc<dyn ViewFilterDefinition>> = Vec::new();

        for sym in dimensions
            .iter()
            .chain(time_dimensions)
            .chain(measures)
            .chain(filter_members.iter())
        {
            let cube_name = sym.compiled_path().cube_id();
            if !visited_cubes.insert(cube_name.clone()) {
                continue;
            }
            let cube_def = cube_evaluator.cube_from_path(cube_name.target().to_string())?;
            if !cube_def.static_data().is_view.unwrap_or(false) {
                continue;
            }
            if let Some(view_filters) = cube_def.default_filters()? {
                pending_view_filters.extend(view_filters);
            }
        }

        for vf in pending_view_filters {
            let s = vf.static_data();
            let should_apply = match &s.unless_references {
                None => true,
                Some(refs) => !refs.iter().any(|r| mentioned_in_filters.contains(r)),
            };
            if !should_apply {
                continue;
            }
            let native_filter = NativeFilterItem {
                or: None,
                and: None,
                member: Some(s.member_reference.clone()),
                dimension: None,
                operator: Some(s.operator.clone()),
                // `values_references` are SQL/member references resolved as
                // plain strings; lift each into a typed `FilterValue`.
                values: s
                    .values_references
                    .as_ref()
                    .map(|vals| vals.iter().cloned().map(FilterValue::from).collect()),
            };
            filter_compiler.add_item(&native_filter)?;
        }
        Ok(())
    }

    // Drop time-dimension symbols that have no granularity. Non-time-
    // dimension symbols pass through unchanged.
    fn filter_time_dimensions_with_granularity(
        time_dimensions: Vec<Rc<MemberSymbol>>,
    ) -> Vec<Rc<MemberSymbol>> {
        time_dimensions
            .into_iter()
            .filter(|dim| {
                if let Ok(td) = dim.as_time_dimension() {
                    td.has_granularity()
                } else {
                    true
                }
            })
            .collect_vec()
    }

    // Returns `None` when `options.order` is absent, `Some(translated)`
    // otherwise — including `Some(empty)` if the input was an empty array.
    fn compile_order_by(
        &self,
        evaluator_compiler: &mut Compiler,
        options: &dyn BaseQueryOptions,
        dimensions: &[Rc<MemberSymbol>],
        time_dimensions: &[Rc<MemberSymbol>],
        measures: &[Rc<MemberSymbol>],
    ) -> Result<Option<Vec<OrderByItem>>, CubeError> {
        let Some(order) = &options.static_data().order else {
            return Ok(None);
        };
        let translated = order
            .iter()
            .map(|o| -> Result<_, CubeError> {
                let evaluator = if let Some(found) = dimensions.iter().find(|d| d.name() == o.id) {
                    found.clone()
                } else if let Some(found) = time_dimensions.iter().find(|d| d.name() == o.id) {
                    found.clone()
                } else if let Some(found) = measures.iter().find(|d| d.name() == o.id) {
                    found.clone()
                } else {
                    evaluator_compiler.add_auto_resolved_member_evaluator(o.id.clone())?
                };
                Ok(OrderByItem::new(evaluator, o.is_desc()))
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Some(translated))
    }
}
