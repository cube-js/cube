use super::common::{Case, CompiledMemberPath, MultiStageProperties};
use super::deps::{self, symbol_deps};
use super::measure_kinds::MeasureKind;
use super::AggregationType;
use super::SymbolPath;
use super::{DimensionRemapping, MemberSymbol, RefSymbol, SymbolFactory};
use crate::cube_bridge::evaluator::CubeEvaluator;
use crate::cube_bridge::measure_definition::{MeasureDefinition, RollingWindow};
use crate::cube_bridge::member_sql::MemberSql;
use crate::planner::collectors::find_owned_by_cube_child;
use crate::planner::sql_templates::PlanSqlTemplates;
use crate::planner::SqlInterval;
use crate::planner::{Compiler, CubeId, MemberId, SqlCall};
use cubenativeutils::CubeError;
use itertools::Itertools;
use std::cmp::{Eq, PartialEq};
use std::collections::HashMap;
use std::rc::Rc;

/// Per-measure `order_by` entry from the data-model definition: a
#[derive(Clone)]
pub struct MeasureOrderBy {
    sql_call: Rc<SqlCall>,
    direction: String,
}

impl MeasureOrderBy {
    pub fn new(sql_call: Rc<SqlCall>, direction: String) -> Self {
        Self {
            sql_call,
            direction,
        }
    }

    pub fn sql_call(&self) -> &Rc<SqlCall> {
        &self.sql_call
    }

    pub fn direction(&self) -> &String {
        &self.direction
    }
}

symbol_deps! {
    MeasureOrderBy {
        sql_call: dep,
        direction: skip,
    }
}

/// Time-shift entry attached to a specific time dimension. Shifts
/// that dimension's date range by either a fixed interval or a named
/// slot.
#[derive(Clone, Debug)]
pub struct DimensionTimeShift {
    pub interval: Option<SqlInterval>,
    pub name: Option<String>,
    pub dimension: Rc<MemberSymbol>,
}

impl PartialEq for DimensionTimeShift {
    fn eq(&self, other: &Self) -> bool {
        self.interval == other.interval
            && self.dimension.id() == other.dimension.id()
            && self.name == other.name
    }
}

impl Eq for DimensionTimeShift {}

/// Form of a measure's `time_shift` declaration.
///
/// - `Dimensions` — one or more shifts, each bound to a specific time
///   dimension.
/// - `Common` — a single interval applied to every time dimension in
///   the query.
/// - `Named` — a single named slot applied to every time dimension.
#[derive(Clone, Debug)]
pub enum MeasureTimeShifts {
    Dimensions(Vec<DimensionTimeShift>),
    Common(SqlInterval),
    Named(String),
}

/// Render-time modifier of how the measure's value is emitted in its
/// select.
///
/// `None` on the symbol means both "no stamping pass has decided yet"
/// and "the usual final aggregation" — the two coincide because
/// stamping only ever fills `None`, so nothing needs to express
/// "explicitly the default" to defend it against a later pass.
#[derive(Clone, Debug)]
pub enum MeasureRenderModifier {
    /// Raw row-level value without the aggregation wrap, re-aggregated
    /// by an enclosing select (measure subqueries, ungrouped
    /// multi-stage leaves).
    RawValue,
    /// Final row-level output of an ungrouped query: count-like
    /// measures render a not-null indicator so an outer count can sum
    /// each row's contribution.
    UngroupedFinal,
    /// Merge of the window's partial values in a rolling-window
    /// select: mergeable aggregations combine the input column
    /// (`sum` for sums and counts, `min`/`max`, an HLL merge for
    /// `count_distinct_approx`); the rest re-aggregate the raw rows.
    RollingMerge,
    /// `rank() OVER (PARTITION BY ...)` in the multi-stage select
    /// that computes a rank measure.
    MultiStageRank { partition: Vec<Rc<MemberSymbol>> },
    /// A window aggregation `agg(agg(x)) OVER (PARTITION BY ...)` in
    /// the multi-stage select whose partition is narrower than the
    /// full dimension set.
    MultiStageWindow { partition: Vec<Rc<MemberSymbol>> },
}

impl MeasureRenderModifier {
    /// True when the measure can take this form. The single authority
    /// for the decision: stamping consults it, render nodes assert it.
    pub fn applies_to(&self, measure: &MeasureSymbol) -> bool {
        match self {
            Self::RawValue | Self::UngroupedFinal => true,
            Self::RollingMerge => measure.is_cumulative(),
            Self::MultiStageRank { .. } => {
                measure.is_multi_stage() && matches!(measure.kind(), MeasureKind::Rank)
            }
            Self::MultiStageWindow { .. } => measure.is_multi_stage() && !measure.is_calculated(),
        }
    }

    /// Render-side check that the measure reaching a form's node really
    /// carries that form's prerequisites.
    pub fn ensure_applies_to(&self, measure: &MeasureSymbol) -> Result<(), CubeError> {
        if self.applies_to(measure) {
            return Ok(());
        }
        Err(CubeError::internal(format!(
            "{} render modifier on incompatible measure {}",
            self.name(),
            measure.full_name()
        )))
    }

    fn name(&self) -> &'static str {
        match self {
            Self::RawValue => "RawValue",
            Self::UngroupedFinal => "UngroupedFinal",
            Self::RollingMerge => "RollingMerge",
            Self::MultiStageRank { .. } => "MultiStageRank",
            Self::MultiStageWindow { .. } => "MultiStageWindow",
        }
    }
}

/// `MemberSymbol::Measure` body: Tesseract representation of a
/// `measure` declared in the data model — an aggregation, count or
/// calculated value the query exposes.
#[derive(Clone)]
pub struct MeasureSymbol {
    pub(super) compiled_path: CompiledMemberPath,
    pub(super) kind: MeasureKind,
    pub(super) rolling_window: Option<RollingWindow>,
    pub(super) multi_stage: Option<MultiStageProperties>,
    pub(super) is_reference: bool,
    pub(super) is_view: bool,
    pub(super) case: Option<Case>,
    pub(super) measure_filters: Vec<Rc<SqlCall>>,
    pub(super) measure_drill_filters: Vec<Rc<SqlCall>>,
    pub(super) measure_order_by: Vec<MeasureOrderBy>,
    pub(super) mask_sql: Option<Rc<SqlCall>>,
    pub(super) render_modifier: Option<MeasureRenderModifier>,
    /// Data type declared next to `agg_type`. `None` for a measure whose
    /// `type` names the aggregate: its operand type isn't known.
    pub(super) value_type: Option<String>,
}

symbol_deps! {
    MeasureSymbol {
        kind: dep,
        measure_filters: dep,
        measure_drill_filters: dep,
        measure_order_by: dep,
        case: dep,
        mask_sql: dep,
        compiled_path: skip,
        rolling_window: skip,
        multi_stage: skip,
        is_reference: skip,
        is_view: skip,
        render_modifier: skip,
        value_type: skip,
    }
}

impl MeasureSymbol {
    pub fn new(
        compiled_path: CompiledMemberPath,
        is_reference: bool,
        is_view: bool,
        case: Option<Case>,
        kind: MeasureKind,
        rolling_window: Option<RollingWindow>,
        multi_stage: Option<MultiStageProperties>,
        measure_filters: Vec<Rc<SqlCall>>,
        measure_drill_filters: Vec<Rc<SqlCall>>,
        measure_order_by: Vec<MeasureOrderBy>,
        mask_sql: Option<Rc<SqlCall>>,
        value_type: Option<String>,
    ) -> Rc<Self> {
        Rc::new(Self {
            compiled_path,
            is_reference,
            is_view,
            case,
            kind,
            rolling_window,
            measure_filters,
            measure_drill_filters,
            measure_order_by,
            multi_stage,
            mask_sql,
            render_modifier: None,
            value_type,
        })
    }

    pub fn compiled_path(&self) -> &CompiledMemberPath {
        &self.compiled_path
    }

    pub fn render_modifier(&self) -> Option<&MeasureRenderModifier> {
        self.render_modifier.as_ref()
    }

    /// Full unique identifier of the symbol: cube path, member name
    /// and any suffix that distinguishes one symbol from another.
    pub fn full_name(&self) -> String {
        self.compiled_path.full_name().clone()
    }

    pub fn id(&self) -> &crate::planner::MemberId {
        self.compiled_path.id()
    }

    /// Default alias of the measure, derived from the compiled member
    /// path.
    pub fn alias(&self) -> String {
        self.compiled_path.alias().clone()
    }

    pub fn time_shift(&self) -> Option<&MeasureTimeShifts> {
        self.multi_stage
            .as_ref()
            .and_then(|m| m.time_shift.as_ref())
    }

    pub fn is_calculated(&self) -> bool {
        self.kind.is_calculated()
    }

    pub fn case(&self) -> Option<&Case> {
        self.case.as_ref()
    }

    /// Optional SQL expression that wraps the measure's rendered
    /// output to mask its value (data hiding / column-level masking).
    pub fn mask_sql(&self) -> &Option<Rc<SqlCall>> {
        &self.mask_sql
    }

    /// True when the measure's aggregation distributes over row union
    /// (sum-like). A time-shift proxy is additive when the plain measure it
    /// reads is; a rolling window stores overlapping windows, which are not.
    pub fn is_additive(&self) -> bool {
        match self.rollup_target() {
            Some(target) => {
                !target.is_multi_stage() && !target.is_cumulative() && target.kind.is_additive()
            }
            None => !self.is_multi_stage() && self.kind.is_additive(),
        }
    }

    /// The kind whose roll-up rules a stored column of this measure follows.
    /// A time-shift proxy stores the value of the measure it reads, so it
    /// rolls up by that measure's kind, an HLL state included.
    pub fn rollup_kind(&self) -> MeasureKind {
        match self.rollup_target() {
            Some(target) => target.kind.clone(),
            None => self.kind.clone(),
        }
    }

    fn rollup_target(&self) -> Option<Rc<MeasureSymbol>> {
        let target = self.time_shift_proxy_target()?.as_measure().ok()?;
        Some(target.rollup_target().unwrap_or(target))
    }

    /// The measure a multi-stage measure reads unchanged under its time
    /// shift: `sql` is a bare reference, the shift is the only modifier, and
    /// the measure's own aggregation returns a single value as it is.
    pub fn time_shift_proxy_target(&self) -> Option<Rc<MemberSymbol>> {
        let multi_stage = self.multi_stage.as_ref()?;
        multi_stage.time_shift.as_ref()?;
        let grain = &multi_stage.grain;
        let keeps_single_value = match &self.kind {
            MeasureKind::Calculated(_) => true,
            MeasureKind::Aggregated(a) => matches!(
                a.agg_type(),
                AggregationType::Sum
                    | AggregationType::Min
                    | AggregationType::Max
                    | AggregationType::Avg
            ),
            _ => false,
        };
        if grain.exclude.is_some()
            || grain.keep_only.is_some()
            || grain.include.is_some()
            || multi_stage.filter.is_some()
            || self.rolling_window.is_some()
            || self.case.is_some()
            || !self.measure_filters.is_empty()
            || !keeps_single_value
        {
            return None;
        }
        self.kind
            .member_sql()?
            .resolve_direct_reference()
            .map(|target| target.resolve_reference_chain())
    }

    /// SQL calls inside the measure's kind and `case` body.
    /// `mask_sql` is excluded, as it is for dimensions.
    /// `measure_filters` and `measure_order_by` are also skipped here
    /// — the legacy BaseQuery validator does not check them, and we
    /// preserve that behaviour for compatibility.
    pub fn iter_sql_calls(&self) -> Box<dyn Iterator<Item = &Rc<SqlCall>> + '_> {
        let result = self
            .kind
            .iter_sql_calls()
            .chain(self.case.iter().flat_map(|case| case.iter_sql_calls()));
        Box::new(result)
    }

    /// True when the cube on the symbol's path is required in the
    /// join to read the measure from the database. Multi-stage
    /// measures are never owned by a cube; otherwise ownership is the
    /// union of the kind, the measure filters and the `case` body.
    pub fn owned_by_cube(&self) -> bool {
        if self.is_multi_stage() {
            return false;
        }
        let mut owned = self.kind.is_owned_by_cube();
        for sql in &self.measure_filters {
            owned |= sql.is_owned_by_cube();
        }
        for sql in &self.measure_drill_filters {
            owned |= sql.is_owned_by_cube();
        }
        if let Some(case) = &self.case {
            owned |= case.is_owned_by_cube();
        }
        owned
    }

    pub fn is_reference(&self) -> bool {
        self.is_reference
    }

    pub fn is_view(&self) -> bool {
        self.is_view
    }

    /// The member this measure references, or `None` if it is not a
    /// reference.
    pub fn reference_member(&self) -> Option<Rc<MemberSymbol>> {
        if !self.is_reference() {
            return None;
        }
        self.get_dependencies().first().cloned()
    }

    pub fn get_dependencies(&self) -> Vec<Rc<MemberSymbol>> {
        deps::collect_deps(self)
    }

    pub fn measure_type(&self) -> &str {
        self.kind.measure_type_str()
    }

    pub fn value_type(&self) -> Option<&str> {
        self.value_type.as_deref()
    }

    pub fn kind(&self) -> &MeasureKind {
        &self.kind
    }

    pub fn rolling_window(&self) -> &Option<RollingWindow> {
        &self.rolling_window
    }

    pub fn is_rolling_window(&self) -> bool {
        self.rolling_window().is_some()
    }

    /// True for rolling-window measures.
    pub fn is_cumulative(&self) -> bool {
        self.is_rolling_window()
    }

    pub fn measure_filters(&self) -> &Vec<Rc<SqlCall>> {
        &self.measure_filters
    }

    pub fn measure_drill_filters(&self) -> &Vec<Rc<SqlCall>> {
        &self.measure_drill_filters
    }

    pub fn measure_order_by(&self) -> &Vec<MeasureOrderBy> {
        &self.measure_order_by
    }

    pub fn multi_stage(&self) -> Option<&MultiStageProperties> {
        self.multi_stage.as_ref()
    }

    pub fn is_multi_stage(&self) -> bool {
        self.multi_stage.is_some()
    }

    pub fn cube_id(&self) -> CubeId {
        self.compiled_path.cube_id().clone()
    }

    pub fn join_map(&self) -> &Option<Vec<Vec<String>>> {
        self.compiled_path.join_map()
    }

    pub fn name(&self) -> String {
        self.compiled_path.name().clone()
    }

    pub fn path(&self) -> &Vec<CubeId> {
        self.compiled_path.path()
    }
}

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
            Some(Case::try_new(path.cube_id(), native_case, compiler)?)
        } else {
            None
        };

        let multi_stage = MultiStageProperties::from_measure_definition(
            path.cube_id(),
            &definition,
            time_shifts,
            compiler,
        )?;

        let static_data = definition.static_data();
        let agg_type = static_data.agg_type.as_ref().filter(|_| !included);
        let value_type = agg_type.map(|_| static_data.measure_type.clone());
        let measure_type_str = agg_type.unwrap_or(&static_data.measure_type);
        let rolling_window = definition.static_data().rolling_window.clone();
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
            value_type,
        )))
    }
}

impl crate::utils::debug::DebugSql for MeasureSymbol {
    fn debug_sql(&self, expand_deps: bool) -> String {
        // Handle case expressions
        if let Some(case) = &self.case {
            return case.debug_sql(expand_deps);
        }

        // Get base SQL
        let base_sql = if let Some(sql) = self.kind.member_sql() {
            sql.debug_sql(expand_deps)
        } else {
            "".to_string()
        };

        // Handle filtered measures
        if !self.measure_filters.is_empty() {
            let filters = self
                .measure_filters
                .iter()
                .map(|f| f.debug_sql(expand_deps))
                .collect::<Vec<_>>()
                .join(" AND ");
            return format!("{} FILTER (WHERE {})", base_sql, filters);
        }

        base_sql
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
