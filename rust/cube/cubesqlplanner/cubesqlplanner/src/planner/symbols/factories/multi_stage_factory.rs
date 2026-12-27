use crate::cube_bridge::base_query_options::{FilterItem as NativeFilterItem, FilterValue};
use crate::cube_bridge::dimension_definition::DimensionDefinition;
use crate::cube_bridge::measure_definition::{MeasureDefinition, MeasureDefinitionStatic};
use crate::cube_bridge::multi_stage_filter::MultiStageFilterReferences;
use crate::cube_bridge::multi_stage_grain::MultiStageGrainReferences;
use crate::planner::symbols::{
    GrainDeclaration, IncludeFilter, IncludeFilterValue, MeasureTimeShifts, MemberSymbol,
    MultiStageFilter, MultiStageFilterMode, MultiStageGrain, MultiStageProperties,
};
use crate::planner::{Compiler, CubeId};
use cubenativeutils::CubeError;
use std::rc::Rc;

pub fn compile_measure_multi_stage(
    cube_id: &CubeId,
    definition: &Rc<dyn MeasureDefinition>,
    time_shift: Option<MeasureTimeShifts>,
    compiler: &mut Compiler,
) -> Result<Option<MultiStageProperties>, CubeError> {
    if !definition.static_data().multi_stage.unwrap_or(false) {
        return Ok(None);
    }

    let static_data = definition.static_data();
    let (grain, grain_declaration) = match definition.grain()? {
        Some(g) => (
            build_grain_from_directive(cube_id, g, compiler)?,
            GrainDeclaration::Grain,
        ),
        None => {
            let has_group_by_keys = static_data.reduce_by_references.is_some()
                || static_data.group_by_references.is_some()
                || static_data.add_group_by_references.is_some();
            (
                build_grain_from_legacy(cube_id, &static_data, compiler)?,
                if has_group_by_keys {
                    GrainDeclaration::GroupByKeys
                } else {
                    GrainDeclaration::Grain
                },
            )
        }
    };

    let filter = build_filter(cube_id, definition.filter()?, compiler)?;

    Ok(Some(MultiStageProperties {
        grain,
        grain_declaration,
        filter,
        time_shift,
    }))
}

pub fn compile_dimension_multi_stage(
    cube_id: &CubeId,
    definition: &Rc<dyn DimensionDefinition>,
    compiler: &mut Compiler,
) -> Result<Option<MultiStageProperties>, CubeError> {
    if !definition.static_data().multi_stage.unwrap_or(false) {
        return Ok(None);
    }

    let include = resolve_reference_paths(
        cube_id,
        &definition.static_data().add_group_by_references,
        compiler,
    )?;
    let filter = build_filter(cube_id, definition.filter()?, compiler)?;

    Ok(Some(MultiStageProperties {
        grain: MultiStageGrain {
            include,
            ..Default::default()
        },
        grain_declaration: GrainDeclaration::GroupByKeys,
        filter,
        time_shift: None,
    }))
}

fn resolve_reference_paths(
    cube_id: &CubeId,
    refs: &Option<Vec<String>>,
    compiler: &mut Compiler,
) -> Result<Option<Vec<Rc<MemberSymbol>>>, CubeError> {
    match refs {
        Some(paths) => {
            let symbols = paths
                .iter()
                .map(|p| compiler.add_dimension_evaluator_for(cube_id, p.clone()))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(Some(symbols))
        }
        None => Ok(None),
    }
}

fn build_grain_from_directive(
    cube_id: &CubeId,
    grain: Rc<dyn MultiStageGrainReferences>,
    compiler: &mut Compiler,
) -> Result<MultiStageGrain, CubeError> {
    let static_data = grain.static_data();
    if static_data.exclude.is_some() && static_data.keep_only.is_some() {
        return Err(CubeError::user(
            "Multi-stage grain cannot specify both `exclude` and `keep_only` — they are mutually exclusive ways of restricting the inherited context.".to_string(),
        ));
    }
    Ok(MultiStageGrain {
        exclude: resolve_reference_paths(cube_id, &static_data.exclude, compiler)?,
        keep_only: resolve_reference_paths(cube_id, &static_data.keep_only, compiler)?,
        include: resolve_reference_paths(cube_id, &static_data.include, compiler)?,
    })
}

fn build_grain_from_legacy(
    cube_id: &CubeId,
    static_data: &MeasureDefinitionStatic,
    compiler: &mut Compiler,
) -> Result<MultiStageGrain, CubeError> {
    Ok(MultiStageGrain {
        exclude: resolve_reference_paths(cube_id, &static_data.reduce_by_references, compiler)?,
        keep_only: resolve_reference_paths(cube_id, &static_data.group_by_references, compiler)?,
        include: resolve_reference_paths(cube_id, &static_data.add_group_by_references, compiler)?,
    })
}

fn build_filter(
    cube_id: &CubeId,
    filter: Option<Rc<dyn MultiStageFilterReferences>>,
    compiler: &mut Compiler,
) -> Result<Option<MultiStageFilter>, CubeError> {
    let filter = match filter {
        Some(f) => f,
        None => return Ok(None),
    };

    let static_data = filter.static_data();
    if static_data.exclude.is_some() && static_data.keep_only.is_some() {
        return Err(CubeError::user(
            "Multi-stage filter cannot specify both `exclude` and `keep_only` — they are mutually exclusive ways of restricting the inherited context.".to_string(),
        ));
    }
    let mode = match &static_data.mode {
        Some(s) => parse_filter_mode(s)?,
        None => MultiStageFilterMode::Relative,
    };
    let exclude = resolve_reference_paths(cube_id, &static_data.exclude, compiler)?;
    let keep_only = resolve_reference_paths(cube_id, &static_data.keep_only, compiler)?;

    let include = match &static_data.include {
        Some(items) => IncludeFilter::from_definitions(cube_id, items, compiler)?,
        None => vec![],
    };

    Ok(Some(MultiStageFilter {
        mode,
        exclude,
        keep_only,
        include,
    }))
}

impl IncludeFilter {
    /// The predicate a member of `cube_id` declares as `item`.
    pub fn from_definition(
        cube_id: &CubeId,
        item: &NativeFilterItem,
        compiler: &mut Compiler,
    ) -> Result<Self, CubeError> {
        if let Some(items) = &item.or {
            return Ok(Self::Or(Self::from_definitions(cube_id, items, compiler)?));
        }
        if let Some(items) = &item.and {
            return Ok(Self::And(Self::from_definitions(cube_id, items, compiler)?));
        }
        let (Some(member), Some(operator)) = (item.member(), &item.operator) else {
            return Err(CubeError::user(
                "Member and operator attributes is required for filter".to_string(),
            ));
        };
        Ok(Self::Member {
            member: compiler.add_filter_member_evaluator_for(cube_id, member)?,
            operator: operator.clone(),
            values: item
                .values
                .iter()
                .flatten()
                .map(include_filter_value)
                .collect(),
        })
    }

    fn from_definitions(
        cube_id: &CubeId,
        items: &[NativeFilterItem],
        compiler: &mut Compiler,
    ) -> Result<Vec<Self>, CubeError> {
        items
            .iter()
            .map(|item| Self::from_definition(cube_id, item, compiler))
            .collect()
    }
}

fn include_filter_value(value: &FilterValue) -> IncludeFilterValue {
    match value {
        FilterValue::Str(value) => IncludeFilterValue::Str(value.clone()),
        FilterValue::Bool(value) => IncludeFilterValue::Bool(*value),
        FilterValue::Num(value) => IncludeFilterValue::Num(*value),
        FilterValue::Null => IncludeFilterValue::Null,
    }
}

fn parse_filter_mode(s: &str) -> Result<MultiStageFilterMode, CubeError> {
    match s {
        "relative" => Ok(MultiStageFilterMode::Relative),
        "fixed" => Ok(MultiStageFilterMode::Fixed),
        other => Err(CubeError::user(format!(
            "Unknown multi-stage filter mode '{}', expected 'relative' or 'fixed'",
            other
        ))),
    }
}
