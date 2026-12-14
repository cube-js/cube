use super::measure_symbol_factory::compile_dimension_remap;
use super::SymbolFactory;
use crate::cube_bridge::case_variant::CaseVariant;
use crate::cube_bridge::dimension_definition::DimensionDefinition;
use crate::cube_bridge::evaluator::CubeEvaluator;
use crate::cube_bridge::member_sql::MemberSql;
use crate::planner::sql_templates::PlanSqlTemplates;
use crate::planner::symbols::dimension_kinds::{
    CaseDimension, DimensionKind, GeoDimension, RegularDimension, SharedDimension, SwitchDimension,
};
use crate::planner::symbols::{
    CalendarDimensionTimeShift, Case, CompiledMemberPath, DimensionSymbol, DimensionType,
    MemberSymbol, MultiStageProperties, RefSymbol, SymbolPath,
};
use crate::planner::GranularityHelper;
use crate::planner::SqlInterval;
use crate::planner::TimeDimensionSymbol;
use crate::planner::{Compiler, MemberId};
use cubenativeutils::CubeError;
use std::rc::Rc;

/// Builds a `DimensionSymbol` from a dimension definition pulled out
/// of the cube schema. When the requested path includes a granularity,
/// the result is wrapped in a `TimeDimensionSymbol` instead.
pub struct DimensionSymbolFactory {
    path: SymbolPath,
    sql: Option<Rc<dyn MemberSql>>,
    mask_sql: Option<Rc<dyn MemberSql>>,
    definition: Rc<dyn DimensionDefinition>,
    cube_evaluator: Rc<dyn CubeEvaluator>,
}

impl DimensionSymbolFactory {
    pub fn try_new(
        path: SymbolPath,
        cube_evaluator: Rc<dyn CubeEvaluator>,
    ) -> Result<Self, CubeError> {
        let definition = cube_evaluator.dimension_by_path(path.member_id()?.target_path())?;
        let sql = definition.sql()?;
        let mask_sql = definition.mask_sql()?;
        Ok(Self {
            path,
            sql,
            mask_sql,
            definition,
            cube_evaluator,
        })
    }
}

impl SymbolFactory for DimensionSymbolFactory {
    fn build(self, compiler: &mut Compiler) -> Result<Rc<MemberSymbol>, CubeError> {
        let Self {
            path,
            sql,
            mask_sql,
            definition,
            cube_evaluator,
        } = self;

        let dimension_type = definition.static_data().dimension_type.clone();

        let sql = if let Some(sql) = sql {
            Some(compiler.compile_sql_call(path.cube_id(), sql)?)
        } else {
            None
        };

        let is_sql_direct_ref = sql.as_ref().is_some_and(|s| s.is_direct_reference());

        // mask.sql references are written in the context of the cube that
        // owns the dimension. When a dimension is exposed through a view,
        // the dimension's sql is a direct reference to the underlying cube
        // member; compile mask.sql against that referenced member's cube so
        // CUBE / cross-cube references inside the mask resolve the same way
        // as on the owning cube — and as they do on the legacy BaseQuery
        // path, which routes mask compilation through aliasMember for the
        // same reason.
        let mask_sql_cube_name = sql
            .as_ref()
            .and_then(|s| s.resolve_direct_reference())
            .map(|dep| dep.cube_id())
            .unwrap_or_else(|| path.cube_id().clone());
        let mask_sql = if let Some(mask_sql) = mask_sql {
            Some(compiler.compile_sql_call(&mask_sql_cube_name, mask_sql)?)
        } else {
            None
        };

        let cube = cube_evaluator.cube_from_path(path.cube_id().target().to_string())?;
        // The alias a query asking for none gets names the member's column in a
        // pre-aggregation table, however the query reading it aliases its own output
        let canonical_alias = if path.cube_id().is_joined() {
            PlanSqlTemplates::member_alias_name(
                &compiler.model_cubes().alias_base(path.cube_id())?,
                path.symbol_name(),
                &None,
            )
        } else {
            PlanSqlTemplates::member_alias_name(
                cube.static_data().resolved_alias(),
                path.symbol_name(),
                &None,
            )
        };
        let alias = compiler
            .alias_for_member(&path.full_name())
            .unwrap_or_else(|| canonical_alias.clone());
        let is_view = cube.static_data().is_view.unwrap_or(false);

        // A member a view re-exports from its `includes` is a `Ref`; one the
        // view declares itself keeps its own definition.
        let static_data = definition.static_data();
        let included = static_data.included.unwrap_or(false);
        if let Some(sql) = sql.as_ref().filter(|_| included) {
            let cube_symbol = compiler.add_cube_table_evaluator(path.cube_id().clone(), vec![])?;
            let compiled_path = CompiledMemberPath::new_with_canonical_alias(
                cube_symbol,
                path.member_id()?,
                path.symbol_name().clone(),
                alias,
                canonical_alias,
                path.path().clone(),
            );
            let dimension_remap = compile_dimension_remap(
                compiler,
                path.cube_id(),
                static_data.dimension_remap.as_ref(),
            )?;
            let reference = RefSymbol::try_new(compiled_path, sql, mask_sql)?
                .with_dimension_remap(dimension_remap);
            let symbol = MemberSymbol::new_ref(reference);
            return with_granularity(symbol, &path, cube_evaluator, compiler);
        }

        let case = if let Some(native_case) = definition.case()? {
            if matches!(native_case, CaseVariant::CaseContext(_)) {
                return Err(CubeError::user(format!(
                    "QUERY_CONTEXT is only available in measure case.when[].context, found in dimension {}",
                    path.full_name()
                )));
            }
            Some(Case::try_new(path.cube_id(), native_case, compiler)?)
        } else {
            None
        };

        let time_shift = if let Some(time_shift) = definition.time_shift()? {
            time_shift
                .iter()
                .map(|item| -> Result<_, CubeError> {
                    let interval = match &item.static_data().interval {
                        Some(raw) => {
                            let mut iv = raw.parse::<SqlInterval>()?;
                            if item.static_data().timeshift_type.as_deref() == Some("next") {
                                iv = -iv;
                            }

                            Some(iv)
                        }
                        None => None,
                    };
                    let name = item.static_data().name.clone();
                    let sql = if let Some(sql) = item.sql()? {
                        Some(compiler.compile_sql_call(path.cube_id(), sql)?)
                    } else {
                        None
                    };
                    Ok(CalendarDimensionTimeShift {
                        interval,
                        name,
                        sql,
                    })
                })
                .collect::<Result<Vec<_>, _>>()?
        } else {
            vec![]
        };

        let is_calendar = cube.static_data().is_calendar.unwrap_or(false);
        let mut is_self_time_shift_pk = false;

        // If the cube is a calendar, we need to find the primary key member
        // so that we can use it for time shifts processing.
        let time_shift_pk = if is_calendar {
            let pk_members = cube_evaluator
                .static_data()
                .primary_keys
                .get(path.cube_id().target())
                .cloned()
                .unwrap_or_else(|| vec![]);

            if pk_members.iter().any(|pk| &**pk == path.symbol_name()) {
                is_self_time_shift_pk = true;
            }

            if pk_members.len() > 1 {
                return Err(CubeError::user(format!(
                    "Cube '{}' has multiple primary keys, but only one is allowed for calendar cubes",
                    path.cube_id()
                )));
            }

            pk_members
                .first()
                .map(|pk| MemberId::member(path.cube_id().clone(), pk))
        } else {
            None
        };

        let multi_stage =
            MultiStageProperties::from_dimension_definition(path.cube_id(), &definition, compiler)?;

        let is_sub_query = definition.static_data().sub_query.unwrap_or(false);
        let is_multi_stage = multi_stage.is_some();

        let kind = if static_data.shared.unwrap_or(false) {
            DimensionKind::Shared(SharedDimension::new(DimensionType::from_str(
                &dimension_type,
            )?))
        } else if let Some(case_val) = case {
            let dim_type = DimensionType::from_str(&dimension_type)?;
            DimensionKind::Case(CaseDimension::new(dim_type, case_val, sql))
        } else if dimension_type == "geo" {
            if let (Some(lat_item), Some(lon_item)) =
                (definition.latitude()?, definition.longitude()?)
            {
                let latitude = compiler.compile_sql_call(path.cube_id(), lat_item.sql()?)?;
                let longitude = compiler.compile_sql_call(path.cube_id(), lon_item.sql()?)?;
                DimensionKind::Geo(GeoDimension::new(latitude, longitude))
            } else {
                return Err(CubeError::user(format!(
                    "Geo dimension '{}' must have latitude and longitude",
                    path.full_name()
                )));
            }
        } else if dimension_type == "switch" {
            let values = definition.static_data().values.clone().unwrap_or_default();
            DimensionKind::Switch(SwitchDimension::new(values, sql))
        } else {
            let dim_type = DimensionType::from_str(&dimension_type)?;
            match sql {
                Some(sql) => DimensionKind::Regular(RegularDimension::new(dim_type, sql)),
                None => {
                    return Err(CubeError::internal(format!(
                        "Dimension '{}' must have sql",
                        path.full_name()
                    )));
                }
            }
        };

        let owned_by_cube = if is_multi_stage || kind.is_switch() {
            false
        } else {
            kind.is_owned_by_cube()
        };
        let is_reference = !owned_by_cube
            && !is_sub_query
            && is_sql_direct_ref
            && !kind.is_case()
            && !kind.is_geo()
            && !is_multi_stage;

        let propagate_filters_to_sub_query = definition
            .static_data()
            .propagate_filters_to_sub_query
            .unwrap_or(false);

        let cube_symbol = compiler.add_cube_table_evaluator(path.cube_id().clone(), vec![])?;

        let compiled_path = CompiledMemberPath::new_with_canonical_alias(
            cube_symbol,
            path.member_id()?,
            path.symbol_name().clone(),
            alias,
            canonical_alias,
            path.path().clone(),
        );

        let symbol = MemberSymbol::new_dimension(DimensionSymbol::new(
            compiled_path,
            kind,
            is_reference,
            is_view,
            multi_stage,
            time_shift,
            time_shift_pk,
            is_self_time_shift_pk,
            is_sub_query,
            propagate_filters_to_sub_query,
            mask_sql,
            definition.static_data().field_type.clone(),
            definition.static_data().local_time.unwrap_or(false),
        ));

        with_granularity(symbol, &path, cube_evaluator, compiler)
    }
}

/// Wraps the dimension in a `TimeDimensionSymbol` when the requested path
/// names a granularity.
fn with_granularity(
    symbol: Rc<MemberSymbol>,
    path: &SymbolPath,
    cube_evaluator: Rc<dyn CubeEvaluator>,
    compiler: &mut Compiler,
) -> Result<Rc<MemberSymbol>, CubeError> {
    let Some(granularity) = path.granularity() else {
        return Ok(symbol);
    };
    match GranularityHelper::make_granularity_obj(
        cube_evaluator,
        compiler,
        &symbol,
        Some(granularity.clone()),
    )? {
        Some(granularity_obj) => Ok(MemberSymbol::new_time_dimension(TimeDimensionSymbol::new(
            symbol,
            Some(granularity.clone()),
            Some(granularity_obj),
            None,
        ))),
        None => Err(CubeError::user(format!(
            "Undefined granularity {} for time dimension {}",
            granularity,
            symbol.full_name()
        ))),
    }
}
