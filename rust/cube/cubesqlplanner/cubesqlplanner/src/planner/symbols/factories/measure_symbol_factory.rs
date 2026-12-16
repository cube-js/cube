use super::{CaseFactory, SymbolFactory};
use crate::cube_bridge::evaluator::CubeEvaluator;
use crate::cube_bridge::measure_definition::MeasureDefinition;
use crate::cube_bridge::member_sql::MemberSql;
use crate::planner::collectors::find_owned_by_cube_child;
use crate::planner::sql_templates::PlanSqlTemplates;
use crate::planner::symbols::measure_kinds::MeasureKind;
use crate::planner::symbols::measure_symbol::MeasureOrderBy;
use crate::planner::symbols::{
    CompiledMemberPath, DimensionRemapping, DimensionTimeShift, MeasureSymbol, MeasureTimeShifts,
    MemberSymbol, MultiStageProperties, RefSymbol, RollingWindow, SymbolPath,
};
use crate::planner::SqlInterval;
use crate::planner::{Compiler, CubeId, MemberId};
use cubenativeutils::CubeError;
use itertools::Itertools;
use std::collections::HashMap;
use std::rc::Rc;

/// Builds a `MeasureSymbol` from a measure definition pulled out of
/// the cube schema.
pub struct MeasureSymbolFactory {
    path: SymbolPath,
    sql: Option<Rc<dyn MemberSql>>,
    mask_sql: Option<Rc<dyn MemberSql>>,
    definition: Rc<dyn MeasureDefinition>,
    cube_evaluator: Rc<dyn CubeEvaluator>,
}

impl MeasureSymbolFactory {
    pub fn try_new(
        path: SymbolPath,
        cube_evaluator: Rc<dyn CubeEvaluator>,
    ) -> Result<Self, CubeError> {
        let definition = cube_evaluator.measure_by_path(path.member_id()?.target_path())?;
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

impl SymbolFactory for MeasureSymbolFactory {
    fn build(self, compiler: &mut Compiler) -> Result<Rc<MemberSymbol>, CubeError> {
        let Self {
            path,
            sql,
            mask_sql,
            definition,
            cube_evaluator,
        } = self;

        let pk_sqls = if sql.is_none() {
            cube_evaluator
                .static_data()
                .primary_keys
                .get(path.cube_id().target())
                .cloned()
                .unwrap_or_else(|| vec![])
                .into_iter()
                .map(|primary_key| -> Result<_, CubeError> {
                    let key_dimension_id = MemberId::member(path.cube_id().clone(), primary_key);
                    let key_dimension_name = key_dimension_id.full_name().clone();
                    let key_dimension =
                        cube_evaluator.dimension_by_path(key_dimension_id.target_path())?;
                    let key_dimension_sql = if let Some(key_dimension_sql) = key_dimension.sql()? {
                        Ok(key_dimension_sql)
                    } else {
                        Err(CubeError::internal(format!(
                            "Key dimension {} hasn't sql evaluator",
                            key_dimension_name
                        )))
                    }?;
                    compiler.compile_sql_call(path.cube_id(), key_dimension_sql)
                })
                .collect::<Result<Vec<_>, _>>()?
        } else {
            vec![]
        };

        let mut measure_filters = vec![];
        if let Some(filters) = definition.filters()? {
            for filter in filters.iter() {
                let node = compiler.compile_sql_call(path.cube_id(), filter.sql()?)?;
                measure_filters.push(node);
            }
        }

        let mut measure_drill_filters = vec![];
        if let Some(filters) = definition.drill_filters()? {
            for filter in filters.iter() {
                let node = compiler.compile_sql_call(path.cube_id(), filter.sql()?)?;
                measure_drill_filters.push(node);
            }
        }

        let sql = if let Some(sql) = sql {
            Some(compiler.compile_sql_call(path.cube_id(), sql)?)
        } else {
            None
        };

        let is_sql_is_direct_ref = sql.as_ref().is_some_and(|s| s.is_direct_reference());

        let cube = cube_evaluator.cube_from_path(path.cube_id().target().to_string())?;
        let is_view = cube.static_data().is_view.unwrap_or(false);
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

        // A member re-exported from the view's `includes` is a `Ref`. Its mask may
        // reference members the view does not re-export, so it compiles against
        // the target's cube.
        let included = definition.static_data().included.unwrap_or(false);
        if let Some(sql) = sql.as_ref().filter(|_| included) {
            let owning_cube_name = sql
                .resolve_direct_reference()
                .map(|dep| dep.cube_id())
                .unwrap_or_else(|| path.cube_id().clone());
            let mask_sql = if let Some(mask_sql) = mask_sql {
                Some(compiler.compile_sql_call(&owning_cube_name, mask_sql)?)
            } else {
                None
            };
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
                definition.static_data().dimension_remap.as_ref(),
            )?;
            let ref_symbol = RefSymbol::try_new(compiled_path, sql, mask_sql)?;
            return Ok(MemberSymbol::new_ref(
                ref_symbol.with_dimension_remap(dimension_remap),
            ));
        }

        let mut measure_order_by = vec![];
        if let Some(group_by) = definition.order_by()? {
            for item in group_by.iter() {
                let node = compiler.compile_sql_call(path.cube_id(), item.sql()?)?;
                measure_order_by.push(MeasureOrderBy::new(node, item.dir()?));
            }
        }

        let mask_sql = if let Some(mask_sql) = mask_sql {
            Some(compiler.compile_sql_call(path.cube_id(), mask_sql)?)
        } else {
            None
        };

        let time_shifts = if let Some(time_shift_references) =
            &definition.static_data().time_shift_references
        {
            let mut shifts: HashMap<MemberId, DimensionTimeShift> = HashMap::new();
            let mut common_shift = None;
            let mut named_shift = None;
            for shift_ref in time_shift_references.iter() {
                let interval = match &shift_ref.interval {
                    Some(raw) => {
                        let mut iv = raw.parse::<SqlInterval>()?;
                        if shift_ref.shift_type.as_deref().unwrap_or("prior") == "next" {
                            iv = -iv;
                        }

                        Some(iv)
                    }
                    None => None,
                };
                let name = shift_ref.name.clone();
                if let Some(time_dimension) = &shift_ref.time_dimension {
                    let dimension = compiler
                        .add_dimension_evaluator_for(path.cube_id(), time_dimension.clone())?;
                    let dimension = find_owned_by_cube_child(&dimension)?;
                    if let Some(exists) = shifts.get(dimension.id()) {
                        if exists.interval != interval || exists.name != name {
                            return Err(CubeError::user(format!(
                                "Different time shifts for one dimension {} not allowed",
                                dimension.full_name()
                            )));
                        }
                    } else {
                        shifts.insert(
                            dimension.id().clone(),
                            DimensionTimeShift {
                                interval: interval.clone(),
                                name: name.clone(),
                                dimension: dimension.clone(),
                            },
                        );
                    };
                } else if let Some(name) = &shift_ref.name {
                    if named_shift.is_none() {
                        named_shift = Some(name.clone());
                    } else {
                        if named_shift != Some(name.clone()) {
                            return Err(CubeError::user(format!(
                                "Measure can contain only one named time_shift (without time_dimension).",
                            )));
                        }
                    }
                } else {
                    if common_shift.is_none() {
                        common_shift = interval;
                    } else {
                        if common_shift != interval {
                            return Err(CubeError::user(format!(
                                    "Measure can contain only one common time_shift (without time_dimension).",
                                )));
                        }
                    }
                }
            }

            if (common_shift.is_some() || named_shift.is_some()) && !shifts.is_empty() {
                return Err(CubeError::user(format!(
                        "Measure cannot mix common time_shifts (without time_dimension) with dimension-specific ones.",
                    )));
            } else if common_shift.is_some() && named_shift.is_some() {
                return Err(CubeError::user(format!(
                    "Measure cannot mix common unnamed and named time_shifts.",
                )));
            } else if let Some(cs) = common_shift {
                Some(MeasureTimeShifts::Common(cs))
            } else if let Some(ns) = named_shift {
                Some(MeasureTimeShifts::Named(ns))
            } else {
                Some(MeasureTimeShifts::Dimensions(
                    shifts.into_values().collect_vec(),
                ))
            }
        } else {
            None
        };

        let case = if let Some(native_case) = definition.case()? {
            Some(CaseFactory::new(path.cube_id(), native_case).build(compiler)?)
        } else {
            None
        };

        let multi_stage = MultiStageProperties::from_measure_definition(
            path.cube_id(),
            &definition,
            time_shifts,
            compiler,
        )?;

        let measure_type_str = &definition.static_data().measure_type;
        let rolling_window = definition
            .static_data()
            .rolling_window
            .clone()
            .map(|window| RollingWindow {
                trailing: window.trailing,
                leading: window.leading,
                offset: window.offset,
                rolling_type: window.rolling_type,
                granularity: window.granularity,
            });
        let is_multi_stage = multi_stage.is_some();

        let kind = MeasureKind::from_type_str(measure_type_str, sql, pk_sqls)?;
        let is_calculated = kind.is_calculated() && !is_multi_stage;

        let owned_by_cube = if is_multi_stage {
            false
        } else {
            let mut owned = kind.is_owned_by_cube();
            for sql in &measure_filters {
                owned |= sql.is_owned_by_cube();
            }
            for sql in &measure_drill_filters {
                owned |= sql.is_owned_by_cube();
            }
            if let Some(case) = &case {
                owned |= case.is_owned_by_cube();
            }
            owned
        };

        let is_reference = !owned_by_cube
            && is_sql_is_direct_ref
            && is_calculated
            && !is_multi_stage
            && case.is_none()
            && measure_filters.is_empty()
            && measure_drill_filters.is_empty()
            && measure_order_by.is_empty();

        let cube_symbol = compiler.add_cube_table_evaluator(path.cube_id().clone(), vec![])?;

        let compiled_path = CompiledMemberPath::new_with_canonical_alias(
            cube_symbol,
            path.member_id()?,
            path.symbol_name().clone(),
            alias,
            canonical_alias,
            path.path().clone(),
        );

        Ok(MemberSymbol::new_measure(MeasureSymbol::new(
            compiled_path,
            is_reference,
            is_view,
            case,
            kind,
            rolling_window,
            multi_stage,
            measure_filters,
            measure_drill_filters,
            measure_order_by,
            mask_sql,
        )))
    }
}

// Sorted by shared dimension name, so planning doesn't depend on map order.
pub(super) fn compile_dimension_remap(
    compiler: &mut Compiler,
    view: &CubeId,
    mappings: Option<&HashMap<String, String>>,
) -> Result<Vec<DimensionRemapping>, CubeError> {
    let Some(mappings) = mappings else {
        return Ok(vec![]);
    };
    mappings
        .iter()
        .sorted_by(|(a, _), (b, _)| a.cmp(b))
        .map(|(name, target)| {
            let dimension = compiler.add_dimension_evaluator(format!("{view}.{name}"))?;
            let target = compiler.add_dimension_evaluator(target.clone())?;
            Ok(DimensionRemapping {
                dimension: dimension.id().clone(),
                target,
            })
        })
        .collect()
}
