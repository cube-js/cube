use super::CompiledPreAggregation;
use super::PreAggregationSource;
use crate::cube_bridge::member_sql::MemberSql;
use crate::cube_bridge::pre_aggregation_description::PreAggregationDescription;
use crate::logical_plan::PreAggregationJoin;
use crate::logical_plan::PreAggregationTable;
use crate::logical_plan::PreAggregationUnion;
use crate::logical_plan::PreAggregationUnionItem;
use crate::logical_plan::{PreAggregationJoinItem, PreAggregationJoinMember};
use crate::planner::join_hints::{JoinHint, JoinHints};
use crate::planner::multi_fact_join_groups::{MeasuresJoinHints, MultiFactJoinGroups};
use crate::planner::planners::JoinPlanner;
use crate::planner::planners::ResolvedJoinItem;
use crate::planner::state::State;
use crate::planner::symbols::transforms;
use crate::planner::GranularityHelper;
use crate::planner::MemberSymbol;
use crate::planner::SqlCall;
use crate::planner::SqlCallReference;
use crate::planner::SymbolPath;
use crate::planner::SymbolPathType;
use crate::planner::TimeDimensionSymbol;
use crate::planner::{Compiler, CubeId, MemberId};
use crate::utils::debug::DebugSql;
use cubenativeutils::CubeError;
use cubenativeutils::CubeErrorCauseType;
use itertools::Itertools;
use std::collections::{HashMap, HashSet};
use std::fmt::Debug;
use std::rc::Rc;

#[derive(Debug, Clone, Hash, PartialEq, Eq)]
pub struct PreAggregationFullName {
    pub cube_name: String,
    pub name: String,
}

impl PreAggregationFullName {
    pub fn from_string(name: &str) -> Result<Self, CubeError> {
        let parts = name.split('.').collect_vec();
        if parts.len() != 2 {
            Err(CubeError::user(format!(
                "Invalid pre-aggregation name: {}",
                name
            )))
        } else {
            Ok(Self {
                cube_name: parts[0].to_string(),
                name: parts[1].to_string(),
            })
        }
    }

    pub fn new(cube_name: String, name: String) -> Self {
        Self { cube_name, name }
    }
}

pub struct PreAggregationsCompiler {
    query_tools: Rc<State>,
    descriptions: Rc<Vec<(PreAggregationFullName, Rc<dyn PreAggregationDescription>)>>,
    compiled_cache: HashMap<PreAggregationFullName, Rc<CompiledPreAggregation>>,
    /// Why a pre-aggregation couldn't be compiled, so a later request for it -
    /// as a leg of a rollup join, say - fails the same way without recompiling.
    failed_cache: HashMap<PreAggregationFullName, String>,
    /// Pre-aggregations whose members the join graph has no path for, directly
    /// or through a rollup they are built from. No query can use one of them.
    unjoinable: HashSet<PreAggregationFullName>,
    query_cubes: HashSet<CubeId>,
}

impl PreAggregationsCompiler {
    pub fn try_new(query_tools: Rc<State>, cube_names: &Vec<CubeId>) -> Result<Self, CubeError> {
        let mut descriptions = Vec::new();
        // A joined cube instance shares its cube's pre-aggregations, which
        // were built over that cube reached its own way, not through the join.
        for cube_name in cube_names.iter().filter(|cube| !cube.is_joined()) {
            let pre_aggregations = query_tools
                .cube_evaluator()
                .pre_aggregations_for_cube_as_array(cube_name.target().to_string())?;
            for pre_aggregation in pre_aggregations.iter() {
                let full_name = PreAggregationFullName::new(
                    cube_name.target().to_string(),
                    pre_aggregation.static_data().name.clone(),
                );
                descriptions.push((full_name, pre_aggregation.clone()));
            }
        }
        Ok(Self {
            query_tools,
            descriptions: Rc::new(descriptions),
            compiled_cache: HashMap::new(),
            failed_cache: HashMap::new(),
            unjoinable: HashSet::new(),
            query_cubes: cube_names.iter().cloned().collect(),
        })
    }

    pub fn compile_pre_aggregation(
        &mut self,
        name: &PreAggregationFullName,
    ) -> Result<Rc<CompiledPreAggregation>, CubeError> {
        if let Some(compiled) = self.compiled_cache.get(&name) {
            return Ok(compiled.clone());
        }
        if let Some(reason) = self.failed_cache.get(name) {
            return Err(CubeError::user(reason.clone()));
        }
        let result = self.compile_uncached_pre_aggregation(name);
        // Only a failure raised on this side is kept: an exception thrown by the
        // JS side stays pending there, and nothing may call into JS after it.
        if let Err(err) = &result {
            if matches!(err.cause, CubeErrorCauseType::User) {
                self.failed_cache.insert(name.clone(), err.message.clone());
            }
        }
        result
    }

    /// A rollup `referencing` is built from; one that can't be joined makes
    /// `referencing` unjoinable too.
    fn compile_referenced_pre_aggregation(
        &mut self,
        referencing: &PreAggregationFullName,
        name: &PreAggregationFullName,
    ) -> Result<Rc<CompiledPreAggregation>, CubeError> {
        let result = self.compile_pre_aggregation(name);
        if result.is_err() && self.unjoinable.contains(name) {
            self.unjoinable.insert(referencing.clone());
        }
        result
    }

    fn compile_uncached_pre_aggregation(
        &mut self,
        name: &PreAggregationFullName,
    ) -> Result<Rc<CompiledPreAggregation>, CubeError> {
        let description = if let Some((_, description)) =
            self.descriptions.clone().iter().find(|(n, _)| n == name)
        {
            description.clone()
        } else {
            if let Some(descr) = self
                .query_tools
                .cube_evaluator()
                .pre_aggregation_description_by_name(name.cube_name.clone(), name.name.clone())?
            {
                descr
            } else {
                return Err(CubeError::internal(format!(
                    "Undefined pre-aggregation {}.{}",
                    name.cube_name, name.name
                )));
            }
        };

        let static_data = description.static_data();

        if static_data.pre_aggregation_type == "rollupLambda" {
            return self.build_lambda(name, &description);
        }

        let measures = if let Some(refs) = description.measure_references()? {
            Self::symbols_from_ref(self.query_tools.clone(), name, refs, Self::check_is_measure)?
        } else {
            Vec::new()
        };
        let dimensions = if let Some(refs) = description.dimension_references()? {
            Self::symbols_from_ref(
                self.query_tools.clone(),
                name,
                refs,
                Self::check_is_dimension,
            )?
        } else {
            Vec::new()
        };
        let time_dimensions = if let Some(td_refs) = description.time_dimension_references()? {
            let mut resolved = Vec::new();
            for td_ref in td_refs.iter() {
                let base_symbol = Self::time_dimension_symbol_from_ref(
                    self.query_tools.clone(),
                    name,
                    td_ref.dimension()?,
                )?;
                resolved.push((base_symbol, td_ref.static_data().granularity.clone()));
            }

            let evaluator_compiler_cell = self.query_tools.compiler().clone();
            let mut evaluator_compiler = evaluator_compiler_cell.borrow_mut();
            let mut result = Vec::new();
            for (base_symbol, granularity) in resolved {
                let granularity_obj = GranularityHelper::make_granularity_obj(
                    self.query_tools.cube_evaluator().clone(),
                    &mut evaluator_compiler,
                    &base_symbol,
                    Some(granularity.clone()),
                )?;
                let symbol = MemberSymbol::new_time_dimension(TimeDimensionSymbol::new(
                    base_symbol,
                    Some(granularity),
                    granularity_obj,
                    None,
                ));
                result.push(symbol);
            }
            result
        } else if let Some(refs) = description.time_dimension_reference()? {
            let base_symbol =
                Self::time_dimension_symbol_from_ref(self.query_tools.clone(), name, refs)?;

            if static_data.granularity.is_some() {
                let evaluator_compiler_cell = self.query_tools.compiler().clone();
                let mut evaluator_compiler = evaluator_compiler_cell.borrow_mut();

                let granularity_obj = GranularityHelper::make_granularity_obj(
                    self.query_tools.cube_evaluator().clone(),
                    &mut evaluator_compiler,
                    &base_symbol,
                    static_data.granularity.clone(),
                )?;
                let symbol = MemberSymbol::new_time_dimension(TimeDimensionSymbol::new(
                    base_symbol,
                    static_data.granularity.clone(),
                    granularity_obj,
                    None,
                ));

                vec![symbol]
            } else {
                vec![base_symbol]
            }
        } else {
            Vec::new()
        };
        let segments = if let Some(refs) = description.segment_references()? {
            Self::symbols_from_ref(self.query_tools.clone(), name, refs, Self::check_is_segment)?
        } else {
            Vec::new()
        };
        let allow_non_strict_date_range_match = description
            .static_data()
            .allow_non_strict_date_range_match
            .unwrap_or(false);

        let measures_join_hints = MeasuresJoinHints::builder(&JoinHints::new())
            .add_dimensions(&dimensions)
            .add_dimensions(&time_dimensions)
            .build(&measures)?;
        let multi_fact_join_groups = match MultiFactJoinGroups::try_new_if_joinable(
            self.query_tools.clone(),
            measures_join_hints,
        )? {
            Ok(groups) => groups,
            Err(err) => {
                self.unjoinable.insert(name.clone());
                return Err(err);
            }
        };

        let rollups = if let Some(refs) = description.rollup_references()? {
            let r = self
                .query_tools
                .cube_evaluator()
                .evaluate_rollup_references(name.cube_name.clone(), refs)?;
            r
        } else {
            Vec::new()
        };

        let source = if static_data.pre_aggregation_type == "rollupJoin" {
            let all_dimensions = dimensions
                .iter()
                .cloned()
                .chain(time_dimensions.iter().cloned())
                .chain(segments.iter().cloned())
                .collect_vec();
            PreAggregationSource::Join(self.build_join_source(
                &measures,
                &all_dimensions,
                &rollups,
                name,
            )?)
        } else {
            let cube = self
                .query_tools
                .cube_evaluator()
                .cube_from_path(name.cube_name.clone())?;
            let cube_alias = if let Some(alias) = &cube.static_data().sql_alias {
                alias.clone()
            } else {
                name.cube_name.clone()
            };
            PreAggregationSource::Single(PreAggregationTable {
                cube_name: name.cube_name.clone(),
                cube_alias,
                name: name.name.clone(),
                alias: static_data.sql_alias.clone(),
                usage_index: None,
            })
        };

        let res = Rc::new(CompiledPreAggregation {
            name: static_data.name.clone(),
            cube_name: name.cube_name.clone(),
            source: Rc::new(source),
            granularity: static_data.granularity.clone(),
            external: static_data.external,
            measures,
            dimensions,
            time_dimensions,
            segments,
            allow_non_strict_date_range_match,
            multi_fact_join_groups,
        });
        self.compiled_cache.insert(name.clone(), res.clone());
        Ok(res)
    }

    // A query reading a member through the path instance a rollup reached it by
    // reads the same column; the candidate lists it under that instance, unless the
    // query also reads the plain cube. Legs of a rollupJoin keep the plain members.
    fn as_candidate(
        &self,
        compiled: Rc<CompiledPreAggregation>,
    ) -> Result<Rc<CompiledPreAggregation>, CubeError> {
        if !self.query_tools.request_options().join_path_instances()
            || !matches!(compiled.source.as_ref(), PreAggregationSource::Single(_))
        {
            return Ok(compiled);
        }
        let groups = &compiled.multi_fact_join_groups;
        let rebase = |members: &Vec<Rc<MemberSymbol>>| -> Result<Vec<_>, CubeError> {
            members
                .iter()
                .map(|member| self.read_through_path_instance(member.clone(), groups))
                .collect()
        };
        Ok(Rc::new(CompiledPreAggregation {
            measures: rebase(&compiled.measures)?,
            dimensions: rebase(&compiled.dimensions)?,
            time_dimensions: rebase(&compiled.time_dimensions)?,
            ..(*compiled).clone()
        }))
    }

    fn read_through_path_instance(
        &self,
        member: Rc<MemberSymbol>,
        groups: &MultiFactJoinGroups,
    ) -> Result<Rc<MemberSymbol>, CubeError> {
        if let Ok(td) = member.as_time_dimension() {
            let base = self.read_through_path_instance(td.base_symbol().clone(), groups)?;
            if Rc::ptr_eq(&base, td.base_symbol()) {
                return Ok(member);
            }
            return Ok(MemberSymbol::new_time_dimension(TimeDimensionSymbol::new(
                base,
                td.granularity().clone(),
                td.granularity_obj().clone(),
                None,
            )));
        }
        let path = match member.as_ref() {
            MemberSymbol::Dimension(_) => groups.resolve_join_path_for_dimension(&member),
            MemberSymbol::Measure(_) => groups.resolve_join_path_for_measure(&member),
            _ => None,
        };
        let Some(path) = path.filter(|path| path.len() >= 2 && !path.iter().any(|c| c.is_joined()))
        else {
            return Ok(member);
        };
        let instance = path[1..].iter().fold(path[0].clone(), |parent, cube| {
            CubeId::joined(parent, cube.target(), cube.target())
        });
        if !self.query_cubes.contains(&instance)
            || self.query_cubes.contains(member.compiled_path().cube_id())
        {
            return Ok(member);
        }
        let reference = path
            .iter()
            .map(|cube| cube.target())
            .chain([member.compiled_path().name().as_str()])
            .join(".");
        let compile = || -> Result<Option<Rc<MemberSymbol>>, CubeError> {
            let symbol_path = SymbolPath::parse(self.query_tools.model_cubes(), &reference)?;
            if symbol_path.cube_id() != &instance {
                return Ok(None);
            }
            let compiler_cell = self.query_tools.compiler().clone();
            let mut compiler = compiler_cell.borrow_mut();
            Ok(match symbol_path.path_type() {
                SymbolPathType::Dimension => {
                    Some(compiler.add_dimension_evaluator_by_path(symbol_path)?)
                }
                SymbolPathType::Measure => {
                    Some(compiler.add_measure_evaluator_by_path(symbol_path)?)
                }
                _ => None,
            })
        };
        // A JS-side failure stays pending there and must surface.
        match compile() {
            Ok(Some(symbol)) => Ok(transforms::with_canonical_alias(
                &symbol,
                member.canonical_alias(),
            )),
            Ok(None) => Ok(member),
            Err(err) if matches!(err.cause, CubeErrorCauseType::User) => Ok(member),
            Err(err) => Err(err),
        }
    }

    fn build_lambda(
        &mut self,
        name: &PreAggregationFullName,
        description: &Rc<dyn PreAggregationDescription>,
    ) -> Result<Rc<CompiledPreAggregation>, CubeError> {
        let rollups = if let Some(refs) = description.rollup_references()? {
            let r = self
                .query_tools
                .cube_evaluator()
                .evaluate_rollup_references(name.cube_name.clone(), refs)?;
            r
        } else {
            Vec::new()
        };
        if rollups.is_empty() {
            return Err(CubeError::user(format!(
                "rollupLambda '{}.{}' should reference at least one rollup",
                name.cube_name, name.name
            )));
        }

        let pre_aggrs_for_lambda = rollups
            .iter()
            .map(|item| -> Result<_, CubeError> {
                self.compile_referenced_pre_aggregation(
                    name,
                    &PreAggregationFullName::from_string(item)?,
                )
            })
            .collect::<Result<Vec<_>, _>>()?;

        let mut sources = vec![];
        for (i, rollup) in pre_aggrs_for_lambda.clone().iter().enumerate() {
            match rollup.source.as_ref() {
                PreAggregationSource::Single(table) => {
                    // Carry this branch's own symbols: each member rollup stores its
                    // columns under its own cube aliases, while the lambda exposes the
                    // first rollup's symbols. The physical builder maps lambda members
                    // to each branch's stored column through these.
                    sources.push(PreAggregationUnionItem {
                        table: Rc::new(table.clone()),
                        measures: rollup.measures.clone(),
                        dimensions: rollup.dimensions.clone(),
                        time_dimensions: rollup.time_dimensions.clone(),
                        segments: rollup.segments.clone(),
                    });
                }
                _ => {
                    return Err(CubeError::user(format!("Rollup lambda can't be nested")));
                }
            }
            if i >= 1 {
                let first = &pre_aggrs_for_lambda[0];
                Self::match_member_names(
                    "measures",
                    first,
                    rollup,
                    Self::member_names(&first.measures),
                    Self::member_names(&rollup.measures),
                )?;
                Self::match_member_names(
                    "dimensions",
                    first,
                    rollup,
                    Self::member_names(&first.dimensions),
                    Self::member_names(&rollup.dimensions),
                )?;
                Self::match_member_names(
                    "time dimensions",
                    first,
                    rollup,
                    Self::time_dimension_names(&first.time_dimensions),
                    Self::time_dimension_names(&rollup.time_dimensions),
                )?;
            }
        }

        let measures = pre_aggrs_for_lambda[0].measures.clone();
        let dimensions = pre_aggrs_for_lambda[0].dimensions.clone();
        let time_dimensions = pre_aggrs_for_lambda[0].time_dimensions.clone();
        let segments = pre_aggrs_for_lambda[0].segments.clone();
        // A lambda cannot declare this itself; a rollup that asked for strict date
        // ranges keeps them, whatever its position in the lambda.
        let allow_non_strict_date_range_match = pre_aggrs_for_lambda
            .iter()
            .all(|p| p.allow_non_strict_date_range_match);
        let granularity = pre_aggrs_for_lambda[0].granularity.clone();
        let multi_fact_join_groups = pre_aggrs_for_lambda[0].multi_fact_join_groups.clone();
        let source = PreAggregationSource::Union(PreAggregationUnion { items: sources });

        let static_data = description.static_data();
        // A rollupLambda is left without an `external` default in the data model;
        // its storage is whatever its member rollups use. The union is rendered as a
        // single query, so it is external only when every member rollup is — then the
        // read renders with the right dialect (e.g. CubeStore `?` placeholders).
        let external = if pre_aggrs_for_lambda
            .iter()
            .all(|p| p.external == Some(true))
        {
            Some(true)
        } else {
            static_data.external
        };
        let res = Rc::new(CompiledPreAggregation {
            name: static_data.name.clone(),
            cube_name: name.cube_name.clone(),
            source: Rc::new(source),
            granularity,
            external,
            measures,
            dimensions,
            time_dimensions,
            segments,
            allow_non_strict_date_range_match,
            multi_fact_join_groups,
        });
        self.compiled_cache.insert(name.clone(), res.clone());
        Ok(res)
    }

    fn match_member_names(
        member_kind: &str,
        first: &CompiledPreAggregation,
        rollup: &CompiledPreAggregation,
        first_names: Vec<String>,
        rollup_names: Vec<String>,
    ) -> Result<(), CubeError> {
        if first_names != rollup_names {
            return Err(CubeError::user(format!(
                "Names for {} don't match between '{}.{}' and '{}.{}': {:?} does not equal to {:?}",
                member_kind,
                first.cube_name,
                first.name,
                rollup.cube_name,
                rollup.name,
                first_names,
                rollup_names
            )));
        }
        Ok(())
    }

    fn member_names(symbols: &[Rc<MemberSymbol>]) -> Vec<String> {
        symbols.iter().map(|s| s.name()).collect()
    }

    fn time_dimension_names(symbols: &[Rc<MemberSymbol>]) -> Vec<String> {
        symbols
            .iter()
            .map(|s| match s.as_time_dimension() {
                Ok(td) => format!(
                    "{}.{}",
                    td.name(),
                    td.granularity().as_deref().unwrap_or_default()
                ),
                Err(_) => s.name(),
            })
            .collect()
    }

    fn join_hints_from_pre_aggregation(&self, symbols: &Vec<Rc<MemberSymbol>>) -> JoinHints {
        let mut result = JoinHints::new();
        for symbol in symbols {
            let path = symbol.path();
            if path.len() == 1 {
                result.push(JoinHint::Single(path[0].clone()));
            } else {
                result.push(JoinHint::Vector(path.clone()));
            }
        }
        result
    }
    fn build_join_source(
        &mut self,
        measures: &Vec<Rc<MemberSymbol>>,
        all_dimensions: &Vec<Rc<MemberSymbol>>,
        rollups: &Vec<String>,
        rollup_join_name: &PreAggregationFullName,
    ) -> Result<PreAggregationJoin, CubeError> {
        let all_symbols = measures
            .iter()
            .cloned()
            .chain(all_dimensions.iter().cloned())
            .collect_vec();
        let pre_aggr_join_hints = self.join_hints_from_pre_aggregation(&all_symbols);

        let join_planner = JoinPlanner::new(self.query_tools.clone());
        let pre_aggrs_for_join = rollups
            .iter()
            .map(|item| -> Result<_, CubeError> {
                self.compile_referenced_pre_aggregation(
                    rollup_join_name,
                    &PreAggregationFullName::from_string(item)?,
                )
            })
            .collect::<Result<Vec<_>, _>>()?;

        let target_joins = join_planner.resolve_join_members_by_hints(&pre_aggr_join_hints)?;
        let mut existing_joins = vec![];
        for join_pre_aggr in pre_aggrs_for_join.iter() {
            let all_symbols = join_pre_aggr
                .measures
                .iter()
                .cloned()
                .chain(join_pre_aggr.dimensions.iter().cloned())
                .chain(join_pre_aggr.time_dimensions.iter().cloned())
                .chain(join_pre_aggr.segments.iter().cloned())
                .collect_vec();
            let join_pre_aggr_join_hints = self.join_hints_from_pre_aggregation(&all_symbols);
            let mut existing =
                join_planner.resolve_join_members_by_hints(&join_pre_aggr_join_hints)?;
            existing_joins.append(&mut existing);
        }

        let not_existing_joins = target_joins
            .into_iter()
            .filter(|join| {
                !existing_joins
                    .iter()
                    .any(|existing| existing.is_same_as(join))
            })
            .collect_vec();

        if not_existing_joins.is_empty() {
            return Err(CubeError::user(format!("Nothing to join in rollup join. Target joins are included in existing rollup joins")));
        }

        let items = not_existing_joins
            .iter()
            .map(|item| {
                self.make_pre_aggregation_join_item(&pre_aggrs_for_join, item, rollup_join_name)
            })
            .collect::<Result<Vec<_>, _>>()?;

        Self::check_join_members_resolve_consistently(&items, rollup_join_name)?;

        let res = PreAggregationJoin {
            root: items[0].from.clone(),
            items,
        };
        Ok(res)
    }

    /// The rendered plan reads every member from one column for the whole pre-aggregation, so
    /// a member shared by two hops must land in the same column in both — otherwise one of the
    /// two ON clauses would name a column its side doesn't have.
    fn check_join_members_resolve_consistently(
        items: &[PreAggregationJoinItem],
        rollup_join_name: &PreAggregationFullName,
    ) -> Result<(), CubeError> {
        let mut columns: HashMap<MemberId, String> = HashMap::new();
        for member in items
            .iter()
            .flat_map(|item| item.from_members.iter().chain(item.to_members.iter()))
        {
            let id = member.symbol.id();
            if let Some(seen) = columns.get(id) {
                if seen != &member.column {
                    return Err(CubeError::user(format!(
                        "The \"{}\" pre-aggregation joins on {} through rollups storing it in different columns ({} and {}), so one of the joins would read a column that isn't there",
                        rollup_join_name.name, id, seen, member.column,
                    )));
                }
            } else {
                columns.insert(id.clone(), member.column.clone());
            }
        }
        Ok(())
    }

    fn make_pre_aggregation_join_item(
        &self,
        pre_aggrs_for_join: &Vec<Rc<CompiledPreAggregation>>,
        join_item: &ResolvedJoinItem,
        rollup_join_name: &PreAggregationFullName,
    ) -> Result<PreAggregationJoinItem, CubeError> {
        let from_pre_aggr = self.find_pre_aggregation_for_join(
            pre_aggrs_for_join,
            &join_item.from_members,
            join_item,
            rollup_join_name,
        )?;
        let to_pre_aggr = self.find_pre_aggregation_for_join(
            pre_aggrs_for_join,
            &join_item.to_members,
            join_item,
            rollup_join_name,
        )?;

        let from_members = Self::resolve_join_members(&from_pre_aggr, &join_item.from_members)?;
        let to_members = Self::resolve_join_members(&to_pre_aggr, &join_item.to_members)?;
        // Each side was picked on its own, and that choice is not revisited: where a side has
        // several candidates, a rollup keeping the key plainly wins even if another candidate
        // would have matched how the opposite side stores it. Hence the rollups are named.
        Self::check_join_members_comparable(
            (&from_pre_aggr, &from_members),
            (&to_pre_aggr, &to_members),
            join_item,
            rollup_join_name,
        )?;

        let res = PreAggregationJoinItem {
            from: from_pre_aggr.source.clone(),
            to: to_pre_aggr.source.clone(),
            from_members,
            to_members,
            on_sql: join_item.on_sql.clone(),
        };
        Ok(res)
    }

    fn resolve_join_members(
        pre_aggr: &CompiledPreAggregation,
        members: &Vec<Rc<MemberSymbol>>,
    ) -> Result<Vec<PreAggregationJoinMember>, CubeError> {
        members
            .iter()
            .map(|symbol| {
                Self::resolve_join_member(pre_aggr, symbol)?.ok_or_else(|| {
                    CubeError::internal(format!(
                        "Rollup {}.{} doesn't store join member {}",
                        pre_aggr.cube_name,
                        pre_aggr.name,
                        symbol.full_name()
                    ))
                })
            })
            .collect()
    }

    /// A rollup stores a time dimension truncated to its granularity, so the two
    /// sides of a hop are only comparable when they were truncated the same way.
    fn check_join_members_comparable(
        from: (&CompiledPreAggregation, &[PreAggregationJoinMember]),
        to: (&CompiledPreAggregation, &[PreAggregationJoinMember]),
        join_item: &ResolvedJoinItem,
        rollup_join_name: &PreAggregationFullName,
    ) -> Result<(), CubeError> {
        // Which key pairs with which is known only to the ON expression, so a hop carrying
        // several keys is accepted only when all of them are stored the same way: pairing a
        // raw column with a truncated one otherwise passes unnoticed.
        let (from_pre_aggr, from_members) = from;
        let (to_pre_aggr, to_members) = to;
        let members = || from_members.iter().chain(to_members.iter());
        if members().map(|m| &m.granularity).sorted().dedup().count() <= 1 {
            return Ok(());
        }
        let describe = |pre_aggr: &CompiledPreAggregation, members: &[PreAggregationJoinMember]| {
            format!(
                "{}.{} stores {}",
                pre_aggr.cube_name,
                pre_aggr.name,
                members
                    .iter()
                    .map(|m| match &m.granularity {
                        Some(granularity) =>
                            format!("{} truncated to {}", m.symbol.full_name(), granularity),
                        None => format!("{} untruncated", m.symbol.full_name()),
                    })
                    .join(", ")
            )
        };
        Err(CubeError::user(format!(
            "The join from \"{}\" to \"{}\" in the \"{}\" pre-aggregation can't be resolved: {}, while {}. A key kept as a rollup's time dimension is truncated to that granularity, and every key of one join has to be stored the same way",
            join_item.original_from,
            join_item.original_to,
            rollup_join_name.name,
            describe(from_pre_aggr, from_members),
            describe(to_pre_aggr, to_members),
        )))
    }

    /// How `pre_aggr` stores the join key `member`, or `None` when it doesn't
    /// store it at all. A key kept as a time dimension rather than a plain one
    /// is truncated to the rollup's granularity and lives under a suffixed name.
    fn resolve_join_member(
        pre_aggr: &CompiledPreAggregation,
        member: &Rc<MemberSymbol>,
    ) -> Result<Option<PreAggregationJoinMember>, CubeError> {
        if pre_aggr.dimensions.iter().any(|pa_m| member == pa_m) {
            return Ok(Some(PreAggregationJoinMember {
                symbol: member.clone(),
                column: member.canonical_alias(),
                granularity: None,
            }));
        }
        let granularities = pre_aggr
            .time_dimensions
            .iter()
            .filter_map(|pa_m| {
                let time_dimension = pa_m.as_time_dimension().ok()?;
                if time_dimension.base_symbol() == member {
                    Some(time_dimension.granularity().clone())
                } else {
                    None
                }
            })
            .collect_vec();
        // The same dimension can be stored at several granularities, each in its own column.
        // Taking whichever comes first would let declaration order pick the joined column.
        if granularities.len() > 1 {
            return Err(CubeError::user(format!(
                "Rollup {}.{} stores {} at more than one granularity ({}), so the one to join on is ambiguous. Declare the join key as a dimension of the rollup",
                pre_aggr.cube_name,
                pre_aggr.name,
                member.full_name(),
                granularities
                    .iter()
                    .map(|g| g.clone().unwrap_or_else(|| "no granularity".to_string()))
                    .join(", "),
            )));
        }
        Ok(granularities.into_iter().next().map(|granularity| {
            let suffix = granularity
                .as_ref()
                .map_or(String::new(), |g| format!("_{}", g));
            PreAggregationJoinMember {
                symbol: member.clone(),
                column: format!("{}{}", member.canonical_alias(), suffix),
                granularity,
            }
        }))
    }

    fn find_pre_aggregation_for_join(
        &self,
        pre_aggrs_for_join: &Vec<Rc<CompiledPreAggregation>>,
        members: &Vec<Rc<MemberSymbol>>,
        join_item: &ResolvedJoinItem,
        rollup_join_name: &PreAggregationFullName,
    ) -> Result<Rc<CompiledPreAggregation>, CubeError> {
        // A rollup declaring the key plainly is preferred over one keeping it as a time
        // dimension, so a hop that already resolved keeps resolving to the same rollup.
        let mut found_pre_aggr = pre_aggrs_for_join
            .iter()
            .filter(|pa| {
                members
                    .iter()
                    .all(|m| pa.dimensions.iter().any(|pa_m| m == pa_m))
            })
            .collect_vec();
        // A rollup storing the key ambiguously is no candidate, but it is the likely cause when
        // nothing else stands in either, so its reason is kept and reported in place of the
        // generic one rather than failing a hop another rollup can serve.
        let mut ambiguous = None;
        if found_pre_aggr.is_empty() {
            let mut widened = Vec::new();
            for pre_aggr in pre_aggrs_for_join.iter() {
                let mut covers_all = true;
                for member in members.iter() {
                    match Self::resolve_join_member(pre_aggr, member) {
                        Ok(Some(_)) => {}
                        Ok(None) => {
                            covers_all = false;
                            break;
                        }
                        Err(e) => {
                            ambiguous.get_or_insert(e);
                            covers_all = false;
                            break;
                        }
                    }
                }
                if covers_all {
                    widened.push(pre_aggr);
                }
            }
            found_pre_aggr = widened;
        }
        if found_pre_aggr.is_empty() {
            if let Some(e) = ambiguous {
                return Err(e);
            }
            return Err(CubeError::user(format!(
                "No rollups found that can be used for a rollup join from \"{}\" ({}) to \"{}\" ({}). Check the \"{}\" pre-aggregation definition — every rollup must declare the dimensions its own joins are on, including keys the query doesn't select",
                join_item.original_from,
                Self::format_join_members(&join_item.from_members),
                join_item.original_to,
                Self::format_join_members(&join_item.to_members),
                rollup_join_name.name,
            )));
        }
        if found_pre_aggr.len() > 1 {
            return Err(CubeError::user(format!(
                "Multiple rollups found that can be used for a rollup join from \"{}\" to \"{}\" in the \"{}\" pre-aggregation: {}",
                join_item.original_from,
                join_item.original_to,
                rollup_join_name.name,
                found_pre_aggr
                    .iter()
                    .map(|pa| format!("{}.{}", pa.cube_name, pa.name))
                    .join(", "),
            )));
        }

        Ok(found_pre_aggr[0].clone())
    }

    fn format_join_members(members: &[Rc<MemberSymbol>]) -> String {
        members.iter().map(|m| m.full_name()).join(", ")
    }

    /// One whose members can't be joined serves no query, so it is skipped; any
    /// other failure is reported.
    pub fn compile_all_pre_aggregations(
        &mut self,
        disable_external_pre_aggregations: bool,
    ) -> Result<Vec<Rc<CompiledPreAggregation>>, CubeError> {
        let mut result = Vec::new();
        for (name, _) in self.descriptions.clone().iter() {
            let pre_aggregation = match self.compile_pre_aggregation(name) {
                Ok(pre_aggregation) => self.as_candidate(pre_aggregation)?,
                Err(_) if self.unjoinable.contains(name) => continue,
                Err(err) => return Err(err),
            };
            if !(disable_external_pre_aggregations && pre_aggregation.external == Some(true)) {
                result.push(pre_aggregation);
            }
        }
        Ok(result)
    }

    /// Only the pre-aggregation named by `id`, when it belongs to the cubes. It
    /// was asked for by name, so failing to compile it is an error.
    pub fn compile_requested_pre_aggregation(
        &mut self,
        id: &str,
        disable_external_pre_aggregations: bool,
    ) -> Result<Vec<Rc<CompiledPreAggregation>>, CubeError> {
        let Ok(name) = PreAggregationFullName::from_string(id) else {
            return Ok(Vec::new());
        };
        if !self.descriptions.iter().any(|(n, _)| n == &name) {
            return Ok(Vec::new());
        }
        let compiled = self.compile_pre_aggregation(&name)?;
        let pre_aggregation = self.as_candidate(compiled)?;
        if disable_external_pre_aggregations && pre_aggregation.external == Some(true) {
            return Ok(Vec::new());
        }
        Ok(vec![pre_aggregation])
    }

    pub fn compile_origin_sql_pre_aggregation(
        &mut self,
        cube_id: &CubeId,
    ) -> Result<Option<Rc<CompiledPreAggregation>>, CubeError> {
        let res = if let Some((name, _)) = self.descriptions.clone().iter().find(|(name, descr)| {
            &CubeId::cube(name.cube_name.clone()) == cube_id
                && &descr.static_data().pre_aggregation_type == "originalSql"
        }) {
            Some(self.compile_pre_aggregation(name)?)
        } else {
            None
        };
        Ok(res)
    }

    fn symbols_from_ref<F: Fn(&Rc<MemberSymbol>) -> Result<(), CubeError>>(
        query_tools: Rc<State>,
        name: &PreAggregationFullName,
        ref_func: Rc<dyn MemberSql>,
        check_type_fn: F,
    ) -> Result<Vec<Rc<MemberSymbol>>, CubeError> {
        let evaluator_compiler_cell = query_tools.compiler().clone();
        let mut evaluator_compiler = evaluator_compiler_cell.borrow_mut();
        let sql_call =
            evaluator_compiler.compile_sql_call(&CubeId::cube(name.cube_name.clone()), ref_func)?;
        let symbols =
            Self::reference_symbols(&query_tools, &mut evaluator_compiler, name, &sql_call)?;
        for symbol in symbols.iter() {
            check_type_fn(symbol)?;
        }
        Ok(symbols)
    }

    fn time_dimension_symbol_from_ref(
        query_tools: Rc<State>,
        name: &PreAggregationFullName,
        ref_func: Rc<dyn MemberSql>,
    ) -> Result<Rc<MemberSymbol>, CubeError> {
        let evaluator_compiler_cell = query_tools.compiler().clone();
        let mut evaluator_compiler = evaluator_compiler_cell.borrow_mut();
        let sql_call =
            evaluator_compiler.compile_sql_call(&CubeId::cube(name.cube_name.clone()), ref_func)?;

        let symbols =
            Self::reference_symbols(&query_tools, &mut evaluator_compiler, name, &sql_call)?;
        for symbol in symbols.iter() {
            Self::check_is_time_dimension(symbol)?;
        }

        symbols.into_iter().next().ok_or_else(|| {
            let path = sql_call.debug_sql(true);
            Self::reference_not_found_error(&path, name)
        })
    }

    /// Members a pre-aggregation reference declaration names, in declaration
    /// order. An element that interpolated the cube instead of the member is
    /// resolved here; an element naming no member at all is an error, so a
    /// reference is never silently dropped.
    fn reference_symbols(
        query_tools: &Rc<State>,
        evaluator_compiler: &mut Compiler,
        name: &PreAggregationFullName,
        sql_call: &SqlCall,
    ) -> Result<Vec<Rc<MemberSymbol>>, CubeError> {
        let mut result = Vec::new();
        for item in sql_call.reference_items() {
            let symbol = match item {
                SqlCallReference::Symbol(symbol) => symbol,
                SqlCallReference::Path(path) => {
                    let full_name = path.join(".");
                    let symbol_path = SymbolPath::parse(query_tools.model_cubes(), &full_name)
                        // A path the data model doesn't know is reported with the
                        // pre-aggregation it came from; anything else (a failure
                        // reaching the model at all) is passed through as it is.
                        .map_err(|e| match e.cause {
                            CubeErrorCauseType::User => {
                                Self::reference_not_found_error(&full_name, name)
                            }
                            _ => e,
                        })?;
                    match symbol_path.path_type() {
                        SymbolPathType::Dimension => {
                            evaluator_compiler.add_dimension_evaluator_by_path(symbol_path)?
                        }
                        SymbolPathType::Measure => {
                            evaluator_compiler.add_measure_evaluator_by_path(symbol_path)?
                        }
                        SymbolPathType::Segment => {
                            evaluator_compiler.add_segment_evaluator_by_path(symbol_path)?
                        }
                        _ => return Err(Self::reference_not_found_error(&full_name, name)),
                    }
                }
                SqlCallReference::Unresolved(rendered) => {
                    return Err(Self::reference_not_found_error(&rendered, name))
                }
            };
            result.push(symbol);
        }
        Ok(result)
    }

    fn reference_not_found_error(path: &str, name: &PreAggregationFullName) -> CubeError {
        let member_name = path.rsplit('.').next().unwrap_or(path);
        CubeError::user(format!(
            "'{}' not found for path '{}' in pre-aggregation '{}.{}'",
            member_name, path, name.cube_name, name.name
        ))
    }

    fn check_is_measure(symbol: &Rc<MemberSymbol>) -> Result<(), CubeError> {
        symbol
            .peel_refs()
            .as_measure()
            .map_err(|_| CubeError::user(format!("Pre-aggregation measure must be a measure")))?;
        Ok(())
    }

    fn check_is_dimension(symbol: &Rc<MemberSymbol>) -> Result<(), CubeError> {
        symbol.peel_refs().as_dimension().map_err(|_| {
            CubeError::user(format!("Pre-aggregation dimension must be a dimension"))
        })?;
        Ok(())
    }

    fn check_is_time_dimension(symbol: &Rc<MemberSymbol>) -> Result<(), CubeError> {
        let dimension = symbol.peel_refs().as_dimension().map_err(|_| {
            CubeError::user(format!(
                "Pre-aggregation time dimension must be a dimension"
            ))
        })?;
        if !dimension.is_time() {
            return Err(CubeError::user(format!(
                "Pre-aggregation time dimension must be a dimension"
            )));
        }
        Ok(())
    }

    fn check_is_segment(symbol: &Rc<MemberSymbol>) -> Result<(), CubeError> {
        symbol.as_member_expression().map_err(|_| {
            CubeError::user(
                "Pre-aggregation segment reference must be a member expression".to_string(),
            )
        })?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_fixtures::cube_bridge::MockSchema;
    use crate::test_fixtures::test_utils::TestContext;
    use indoc::indoc;

    fn create_reference_context() -> TestContext {
        // Template syntax like `\"{CUBE}.created_at\"` models a reference built by
        // interpolating the cube itself — `(CUBE) => `${CUBE}.created_at``, where
        // the member name arrives as literal text next to a cube reference
        // instead of as a member symbol.
        let schema = MockSchema::from_yaml(indoc! {"
            cubes:
              - name: orders
                sql: SELECT * FROM orders
                dimensions:
                  - name: id
                    type: number
                    sql: id
                    primary_key: true
                  - name: status
                    type: string
                    sql: status
                  - name: created_at
                    type: time
                    sql: created_at
                  - name: city
                    type: string
                    sql: city
                measures:
                  - name: count
                    type: count
                  - name: total
                    type: sum
                    sql: amount
                segments:
                  - name: completed
                    sql: \"{CUBE}.status = 'completed'\"
                pre_aggregations:
                  - name: symbol_rollup
                    type: rollup
                    measures:
                      - count
                    time_dimension: created_at
                    granularity: day
                  - name: interpolated_rollup
                    type: rollup
                    measures:
                      - '{CUBE}.count'
                    dimensions:
                      - '{CUBE}.status'
                    segments:
                      - '{CUBE}.completed'
                    time_dimension: '{CUBE}.created_at'
                    granularity: day
                  - name: interpolated_rollup_no_granularity
                    type: rollup
                    measures:
                      - count
                    time_dimension: '{CUBE}.created_at'
                  - name: interpolated_rollup_mixed_list
                    type: rollup
                    measures:
                      - '{CUBE}.total'
                      - count
                    dimensions:
                      - status
                      - '{CUBE}.city'
                    time_dimension: '{CUBE}.created_at'
                    granularity: day
                  - name: broken_rollup_granularity_suffix
                    type: rollup
                    measures:
                      - count
                    time_dimension: '{CUBE}.created_at_day'
                    granularity: day
                  - name: broken_rollup_unknown_measure
                    type: rollup
                    measures:
                      - '{CUBE}.unknown_total'
                    time_dimension: created_at
                    granularity: day
                  - name: interpolated_rollup_granularity_segment
                    type: rollup
                    measures:
                      - count
                    time_dimension: '{CUBE}.created_at.day'
                    granularity: day
                  - name: symbol_rollup_granularity_segment
                    type: rollup
                    measures:
                      - count
                    time_dimension: created_at.day
                    granularity: day
                  - name: broken_rollup_expression_dimension
                    type: rollup
                    measures:
                      - count
                    dimensions:
                      - \"{CUBE}.status = 'completed'\"
                    time_dimension: created_at
                    granularity: day
        "})
        .unwrap();
        TestContext::new(schema).unwrap()
    }

    fn compile_pre_agg(
        ctx: &TestContext,
        pre_agg_name: &str,
    ) -> Result<Rc<CompiledPreAggregation>, CubeError> {
        let cube_names = vec![CubeId::cube("orders")];
        let mut compiler =
            PreAggregationsCompiler::try_new(ctx.query_tools().clone(), &cube_names).unwrap();
        let name = PreAggregationFullName::new("orders".to_string(), pre_agg_name.to_string());
        compiler.compile_pre_aggregation(&name)
    }

    #[test]
    fn test_time_dimension_resolves_to_member_symbol() {
        let ctx = create_reference_context();
        let compiled = compile_pre_agg(&ctx, "symbol_rollup").unwrap();

        assert_eq!(compiled.time_dimensions.len(), 1);
        assert_eq!(
            compiled.time_dimensions[0].full_name(),
            "orders.created_at_day"
        );
        assert_eq!(compiled.granularity, Some("day".to_string()));
    }

    #[test]
    fn test_interpolated_references_resolve_to_member_symbols() {
        let ctx = create_reference_context();
        let compiled = compile_pre_agg(&ctx, "interpolated_rollup").unwrap();

        assert_eq!(
            compiled
                .measures
                .iter()
                .map(|m| m.full_name())
                .collect_vec(),
            vec!["orders.count".to_string()]
        );
        assert_eq!(
            compiled
                .dimensions
                .iter()
                .map(|d| d.full_name())
                .collect_vec(),
            vec!["orders.status".to_string()]
        );
        assert_eq!(
            compiled
                .segments
                .iter()
                .map(|sg| sg.full_name())
                .collect_vec(),
            vec!["orders.completed".to_string()]
        );
        assert_eq!(compiled.time_dimensions.len(), 1);
        assert_eq!(
            compiled.time_dimensions[0].full_name(),
            "orders.created_at_day"
        );
        assert_eq!(compiled.granularity, Some("day".to_string()));
    }

    #[test]
    fn test_interpolated_time_dimension_without_granularity_resolves() {
        let ctx = create_reference_context();
        let compiled = compile_pre_agg(&ctx, "interpolated_rollup_no_granularity").unwrap();

        assert_eq!(compiled.time_dimensions.len(), 1);
        assert_eq!(compiled.time_dimensions[0].full_name(), "orders.created_at");
        assert_eq!(compiled.granularity, None);
    }

    // One list mixing both forms keeps every member it names, in declaration
    // order — join hints and lambda member matching read the list positionally.
    #[test]
    fn test_interpolated_and_symbol_references_in_one_list() {
        let ctx = create_reference_context();
        let compiled = compile_pre_agg(&ctx, "interpolated_rollup_mixed_list").unwrap();

        assert_eq!(
            compiled
                .measures
                .iter()
                .map(|m| m.full_name())
                .collect_vec(),
            vec!["orders.total".to_string(), "orders.count".to_string()]
        );
        assert_eq!(
            compiled
                .dimensions
                .iter()
                .map(|d| d.full_name())
                .collect_vec(),
            vec!["orders.status".to_string(), "orders.city".to_string()]
        );
        assert_eq!(
            compiled.time_dimensions[0].full_name(),
            "orders.created_at_day"
        );
    }

    // An interpolated reference naming the granularity-suffixed member instead
    // of the member itself, e.g. `(CUBE) => `${CUBE}.created_at_day``.
    #[test]
    fn test_interpolated_time_dimension_with_granularity_suffix_returns_error() {
        let ctx = create_reference_context();
        let err = compile_pre_agg(&ctx, "broken_rollup_granularity_suffix")
            .expect_err("Pre-aggregation with unresolvable time dimension should fail to compile");
        assert_eq!(
            err.message,
            "'created_at_day' not found for path 'orders.created_at_day' in pre-aggregation 'orders.broken_rollup_granularity_suffix'"
        );
    }

    // Naming the granularity inside the reference, `${CUBE}.created_at.day`,
    // instead of through `granularity:`. Rejected — and rejected the same way as
    // the equivalent symbol reference `CUBE.created_at.day`.
    #[test]
    fn test_granularity_inside_the_reference_is_rejected_like_the_symbol_form() {
        let ctx = create_reference_context();
        let interpolated = compile_pre_agg(&ctx, "interpolated_rollup_granularity_segment")
            .expect_err("Granularity inside a time dimension reference should fail to compile");
        let symbol = compile_pre_agg(&ctx, "symbol_rollup_granularity_segment")
            .expect_err("Granularity inside a time dimension reference should fail to compile");

        assert_eq!(interpolated.message, symbol.message);
        assert_eq!(
            interpolated.message,
            "Pre-aggregation time dimension must be a dimension"
        );
    }

    #[test]
    fn test_interpolated_measure_that_does_not_exist_returns_error() {
        let ctx = create_reference_context();
        let err = compile_pre_agg(&ctx, "broken_rollup_unknown_measure")
            .expect_err("Pre-aggregation with unresolvable measure should fail to compile");
        assert_eq!(
            err.message,
            "'unknown_total' not found for path 'orders.unknown_total' in pre-aggregation 'orders.broken_rollup_unknown_measure'"
        );
    }

    // An element built as an expression rather than a member reference names no
    // member, so it is reported instead of dropped from the reference list.
    #[test]
    fn test_reference_that_names_no_member_returns_error() {
        let ctx = create_reference_context();
        let err = compile_pre_agg(&ctx, "broken_rollup_expression_dimension")
            .expect_err("Pre-aggregation with an expression reference should fail to compile");
        assert_eq!(
            err.message,
            "'status = 'completed'' not found for path 'orders.status = 'completed'' in pre-aggregation 'orders.broken_rollup_expression_dimension'"
        );
    }

    #[test]
    fn test_compile_simple_rollup() {
        let schema = MockSchema::from_yaml_file("common/pre_aggregations_test.yaml");
        let test_context = TestContext::new(schema).unwrap();
        let query_tools = test_context.query_tools().clone();

        let cube_names = vec![CubeId::cube("visitors")];
        let mut compiler = PreAggregationsCompiler::try_new(query_tools, &cube_names).unwrap();

        let pre_agg_name =
            PreAggregationFullName::new("visitors".to_string(), "daily_rollup".to_string());
        let compiled = compiler.compile_pre_aggregation(&pre_agg_name).unwrap();

        assert_eq!(compiled.name, "daily_rollup");
        assert_eq!(compiled.cube_name, "visitors");
        assert_eq!(compiled.granularity, Some("day".to_string()));

        // Check measures
        assert_eq!(compiled.measures.len(), 2);
        let measure_names: Vec<String> = compiled.measures.iter().map(|m| m.full_name()).collect();
        assert!(measure_names.contains(&"visitors.count".to_string()));
        assert!(measure_names.contains(&"visitors.unique_source_count".to_string()));

        // Check dimensions
        assert_eq!(compiled.dimensions.len(), 1);
        assert_eq!(compiled.dimensions[0].full_name(), "visitors.source");

        // Check time dimensions (with granularity suffix)
        assert_eq!(compiled.time_dimensions.len(), 1);
        assert_eq!(
            compiled.time_dimensions[0].full_name(),
            "visitors.created_at_day"
        );
    }

    #[test]
    fn test_compile_joined_rollup() {
        let schema = MockSchema::from_yaml_file("common/pre_aggregations_test.yaml");
        let test_context = TestContext::new(schema).unwrap();
        let query_tools = test_context.query_tools().clone();

        let cube_names = vec![CubeId::cube("visitor_checkins")];
        let mut compiler = PreAggregationsCompiler::try_new(query_tools, &cube_names).unwrap();

        let pre_agg_name = PreAggregationFullName::new(
            "visitor_checkins".to_string(),
            "joined_rollup".to_string(),
        );
        let compiled = compiler.compile_pre_aggregation(&pre_agg_name).unwrap();

        assert_eq!(compiled.name, "joined_rollup");
        assert_eq!(compiled.cube_name, "visitor_checkins");
        assert_eq!(compiled.granularity, Some("day".to_string()));

        // Check measures
        assert_eq!(compiled.measures.len(), 1);
        assert_eq!(compiled.measures[0].full_name(), "visitor_checkins.count");

        // Check dimensions
        assert_eq!(compiled.dimensions.len(), 2);
        let dimension_names: Vec<String> =
            compiled.dimensions.iter().map(|d| d.full_name()).collect();
        assert!(dimension_names.contains(&"visitor_checkins.visitor_id".to_string()));
        assert!(dimension_names.contains(&"visitors.source".to_string()));

        // Check time dimensions (with granularity suffix)
        assert_eq!(compiled.time_dimensions.len(), 1);
        assert_eq!(
            compiled.time_dimensions[0].full_name(),
            "visitor_checkins.created_at_day"
        );
    }

    #[test]
    fn test_compile_multiplied_rollup() {
        let schema = MockSchema::from_yaml_file("common/pre_aggregations_test.yaml");
        let test_context = TestContext::new(schema).unwrap();
        let query_tools = test_context.query_tools().clone();

        let cube_names = vec![CubeId::cube("visitors")];
        let mut compiler = PreAggregationsCompiler::try_new(query_tools, &cube_names).unwrap();

        let pre_agg_name =
            PreAggregationFullName::new("visitors".to_string(), "multiplied_rollup".to_string());
        let compiled = compiler.compile_pre_aggregation(&pre_agg_name).unwrap();

        assert_eq!(compiled.name, "multiplied_rollup");
        assert_eq!(compiled.cube_name, "visitors");
        assert_eq!(compiled.granularity, Some("day".to_string()));

        // Check measures
        assert_eq!(compiled.measures.len(), 1);
        assert_eq!(compiled.measures[0].full_name(), "visitors.count");

        // Check dimensions
        assert_eq!(compiled.dimensions.len(), 2);
        let dimension_names: Vec<String> =
            compiled.dimensions.iter().map(|d| d.full_name()).collect();
        assert!(dimension_names.contains(&"visitors.source".to_string()));
        assert!(dimension_names.contains(&"visitor_checkins.source".to_string()));

        // Check time dimensions (with granularity suffix)
        assert_eq!(compiled.time_dimensions.len(), 1);
        assert_eq!(
            compiled.time_dimensions[0].full_name(),
            "visitors.created_at_day"
        );
    }

    // A candidate whose members can't be joined is left out, and so is one built from
    // it, whether its rollup failed just now or earlier.
    #[test]
    fn test_compile_all_skips_unjoinable_pre_aggregations() {
        let schema = MockSchema::from_yaml_file("common/hub_spoke_join_path.yaml");
        let test_context = TestContext::new(schema).unwrap();
        let query_tools = test_context.query_tools().clone();

        let mut compiler =
            PreAggregationsCompiler::try_new(query_tools, &vec![CubeId::cube("hub")]).unwrap();
        let compiled = compiler.compile_all_pre_aggregations(false).unwrap();

        let compiled_names: Vec<String> = compiled.iter().map(|pa| pa.name.clone()).collect();
        assert_eq!(
            compiled_names,
            vec!["hub_rollup", "income_by_category", "with_hub_join"]
        );
    }

    // Only a candidate that can't be joined is skipped: a mistake in a definition that
    // can be joined is still reported.
    #[test]
    fn test_compile_all_reports_a_definition_error() {
        let schema = MockSchema::from_yaml_file("common/rollup_join_chain_missing_key.yaml");
        let test_context = TestContext::new(schema).unwrap();
        let query_tools = test_context.query_tools().clone();

        let mut compiler =
            PreAggregationsCompiler::try_new(query_tools, &vec![CubeId::cube("cube_w")]).unwrap();
        let err = compiler
            .compile_all_pre_aggregations(false)
            .map(|_| ())
            .expect_err("a rollup join missing its key is a definition error")
            .to_string();

        assert!(err.contains("chain_rollup_join"), "got: {}", err);
    }

    #[test]
    fn test_compile_all_pre_aggregations() {
        let schema = MockSchema::from_yaml_file("common/pre_aggregations_test.yaml");
        let test_context = TestContext::new(schema).unwrap();
        let query_tools = test_context.query_tools().clone();

        let cube_names = vec![CubeId::cube("visitors"), CubeId::cube("visitor_checkins")];
        let mut compiler = PreAggregationsCompiler::try_new(query_tools, &cube_names).unwrap();

        let compiled = compiler.compile_all_pre_aggregations(false).unwrap();

        // Should compile all 8 pre-aggregations from visitors and visitor_checkins cubes
        //        assert_eq!(compiled.len(), 8);

        let names: Vec<String> = compiled.iter().map(|pa| pa.name.clone()).collect();

        // visitors pre-aggregations
        assert!(names.contains(&"daily_rollup".to_string()));
        assert!(names.contains(&"multiplied_rollup".to_string()));
        assert!(names.contains(&"for_join".to_string()));

        // visitor_checkins pre-aggregations
        assert!(names.contains(&"joined_rollup".to_string()));
        assert!(names.contains(&"checkins_with_visitor_source".to_string()));
        assert!(names.contains(&"for_lambda".to_string()));
        assert!(names.contains(&"lambda_union".to_string()));
    }

    #[test]
    fn test_compile_nonexistent_pre_aggregation() {
        let schema = MockSchema::from_yaml_file("common/pre_aggregations_test.yaml");
        let test_context = TestContext::new(schema).unwrap();
        let query_tools = test_context.query_tools().clone();

        let cube_names = vec![CubeId::cube("visitors")];
        let mut compiler = PreAggregationsCompiler::try_new(query_tools, &cube_names).unwrap();

        let pre_agg_name =
            PreAggregationFullName::new("visitors".to_string(), "nonexistent".to_string());
        let result = compiler.compile_pre_aggregation(&pre_agg_name);

        assert!(result.is_err());
    }

    #[test]
    fn test_compile_rollup_join() {
        let schema = MockSchema::from_yaml_file("common/pre_aggregations_test.yaml");
        let test_context = TestContext::new(schema).unwrap();
        let query_tools = test_context.query_tools().clone();

        // Need both cubes for rollupJoin: visitor_checkins and visitors
        let cube_names = vec![CubeId::cube("visitor_checkins"), CubeId::cube("visitors")];
        let mut compiler = PreAggregationsCompiler::try_new(query_tools, &cube_names).unwrap();

        let pre_agg_name = PreAggregationFullName::new(
            "visitor_checkins".to_string(),
            "checkins_with_visitor_source".to_string(),
        );
        let compiled = compiler.compile_pre_aggregation(&pre_agg_name).unwrap();

        assert_eq!(compiled.name, "checkins_with_visitor_source");
        assert_eq!(compiled.cube_name, "visitor_checkins");

        // Check measures
        assert_eq!(compiled.measures.len(), 1);
        assert_eq!(compiled.measures[0].full_name(), "visitor_checkins.count");

        // Check dimensions
        assert_eq!(compiled.dimensions.len(), 2);
        let dimension_names: Vec<String> =
            compiled.dimensions.iter().map(|d| d.full_name()).collect();
        assert!(dimension_names.contains(&"visitor_checkins.visitor_id".to_string()));
        assert!(dimension_names.contains(&"visitors.source".to_string()));

        // Check source is Join
        match compiled.source.as_ref() {
            PreAggregationSource::Join(_) => {} // Expected
            _ => panic!("Expected PreAggregationSource::Join"),
        }
    }

    #[test]
    fn test_compile_rollup_lambda() {
        let schema = MockSchema::from_yaml_file("common/pre_aggregations_test.yaml");
        let test_context = TestContext::new(schema).unwrap();
        let query_tools = test_context.query_tools().clone();

        let cube_names = vec![CubeId::cube("visitor_checkins")];
        let mut compiler = PreAggregationsCompiler::try_new(query_tools, &cube_names).unwrap();

        let pre_agg_name =
            PreAggregationFullName::new("visitor_checkins".to_string(), "lambda_union".to_string());
        let compiled = compiler.compile_pre_aggregation(&pre_agg_name).unwrap();

        assert_eq!(compiled.name, "lambda_union");
        assert_eq!(compiled.cube_name, "visitor_checkins");
        assert_eq!(compiled.granularity, Some("day".to_string()));

        // Check measures
        assert_eq!(compiled.measures.len(), 1);
        assert_eq!(compiled.measures[0].full_name(), "visitor_checkins.count");

        // Check dimensions
        assert_eq!(compiled.dimensions.len(), 1);
        assert_eq!(
            compiled.dimensions[0].full_name(),
            "visitor_checkins.visitor_id"
        );

        // Check time dimensions
        assert_eq!(compiled.time_dimensions.len(), 1);
        assert_eq!(
            compiled.time_dimensions[0].full_name(),
            "visitor_checkins.created_at_day"
        );

        // Check source is Union
        match compiled.source.as_ref() {
            PreAggregationSource::Union(_) => {} // Expected
            _ => panic!("Expected PreAggregationSource::Union"),
        }
    }

    #[test]
    fn test_pre_aggregation_full_name_from_string() {
        let name = PreAggregationFullName::from_string("visitors.daily_rollup").unwrap();
        assert_eq!(name.cube_name, "visitors");
        assert_eq!(name.name, "daily_rollup");
    }

    #[test]
    fn test_pre_aggregation_full_name_invalid() {
        let result = PreAggregationFullName::from_string("invalid_name");
        assert!(result.is_err());

        let result2 = PreAggregationFullName::from_string("too.many.parts");
        assert!(result2.is_err());
    }

    #[test]
    fn test_compile_rollup_with_segments() {
        let schema = MockSchema::from_yaml_file("common/pre_aggregation_matching_test.yaml");
        let test_context = TestContext::new(schema).unwrap();
        let query_tools = test_context.query_tools().clone();

        let cube_names = vec![CubeId::cube("orders")];
        let mut compiler = PreAggregationsCompiler::try_new(query_tools, &cube_names).unwrap();

        let pre_agg_name =
            PreAggregationFullName::new("orders".to_string(), "segment_rollup".to_string());
        let compiled = compiler.compile_pre_aggregation(&pre_agg_name).unwrap();

        assert_eq!(compiled.name, "segment_rollup");
        assert_eq!(compiled.cube_name, "orders");
        assert_eq!(compiled.granularity, Some("day".to_string()));

        // Check segments
        assert_eq!(compiled.segments.len(), 1);
        assert_eq!(compiled.segments[0].full_name(), "orders.high_priority");

        // Check measures
        assert_eq!(compiled.measures.len(), 2);
        let measure_names: Vec<String> = compiled.measures.iter().map(|m| m.full_name()).collect();
        assert!(measure_names.contains(&"orders.count".to_string()));
        assert!(measure_names.contains(&"orders.total_amount".to_string()));

        // Check dimensions
        assert_eq!(compiled.dimensions.len(), 1);
        assert_eq!(compiled.dimensions[0].full_name(), "orders.status");
    }

    #[test]
    fn test_compile_rollup_join_calculated_measures() {
        let schema = MockSchema::from_yaml_file("common/rollup_join_calculated_measures.yaml");
        let test_context = TestContext::new(schema).unwrap();
        let query_tools = test_context.query_tools().clone();

        let cube_names = vec![
            CubeId::cube("line_items"),
            CubeId::cube("facts"),
            CubeId::cube("campaigns"),
        ];
        let mut compiler = PreAggregationsCompiler::try_new(query_tools, &cube_names).unwrap();

        let pre_agg_name = PreAggregationFullName::new(
            "line_items".to_string(),
            "combined_rollup_join".to_string(),
        );
        let compiled = compiler.compile_pre_aggregation(&pre_agg_name).unwrap();

        // Check source is Join with correct structure
        match compiled.source.as_ref() {
            PreAggregationSource::Join(join) => {
                // Root should be li_rollup
                match join.root.as_ref() {
                    PreAggregationSource::Single(table) => {
                        assert_eq!(table.name, "li_rollup", "Root should be li_rollup");
                    }
                    _ => panic!("Expected Single source for root"),
                }
                // Should have 2 join items (line_items→facts, line_items→campaigns)
                assert_eq!(
                    join.items.len(),
                    2,
                    "Should have 2 join items, got {}",
                    join.items.len()
                );
                let to_names: Vec<String> = join
                    .items
                    .iter()
                    .map(|item| match item.to.as_ref() {
                        PreAggregationSource::Single(table) => table.name.clone(),
                        _ => panic!("Expected Single source"),
                    })
                    .collect();
                assert!(
                    to_names.contains(&"facts_rollup".to_string()),
                    "Should join to facts_rollup, got: {:?}",
                    to_names
                );
                assert!(
                    to_names.contains(&"campaigns_rollup".to_string()),
                    "Should join to campaigns_rollup, got: {:?}",
                    to_names
                );
            }
            _ => panic!("Expected PreAggregationSource::Join"),
        }
    }

    #[test]
    fn test_compile_rollup_join_cube_reached_only_by_time_dimension() {
        let schema = MockSchema::from_yaml_file("common/rollup_join_time_dimension_hints.yaml");
        let test_context = TestContext::new(schema).unwrap();
        let query_tools = test_context.query_tools().clone();

        let cube_names = vec![CubeId::cube("boards"), CubeId::cube("locations")];
        let mut compiler = PreAggregationsCompiler::try_new(query_tools, &cube_names).unwrap();

        let pre_agg_name = PreAggregationFullName::new("boards".to_string(), "joined".to_string());
        let compiled = compiler.compile_pre_aggregation(&pre_agg_name).unwrap();

        let single_name = |source: &PreAggregationSource| match source {
            PreAggregationSource::Single(table) => table.name.clone(),
            _ => panic!("Expected Single source"),
        };

        match compiled.source.as_ref() {
            PreAggregationSource::Join(join) => {
                assert_eq!(join.items.len(), 1);
                assert_eq!(single_name(&join.items[0].from), "locations_rollup");
                assert_eq!(single_name(&join.items[0].to), "boards_rollup");
                assert_eq!(single_name(&join.root), "locations_rollup");
            }
            _ => panic!("Expected PreAggregationSource::Join"),
        }
    }
}
