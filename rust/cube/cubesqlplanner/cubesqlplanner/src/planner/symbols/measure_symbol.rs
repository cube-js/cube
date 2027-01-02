use super::common::{Case, CompiledMemberPath, MultiStageProperties, RollingWindow};
use super::deps::{self, symbol_deps};
use super::measure_kinds::MeasureKind;
use super::AggregationType;
use super::MemberSymbol;
use crate::planner::SqlInterval;
use crate::planner::{CubeId, SqlCall};
use cubenativeutils::CubeError;
use std::cmp::{Eq, PartialEq};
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
        })
    }

    pub fn with_id_and_alias(&self, id: crate::planner::MemberId, alias: String) -> Rc<Self> {
        let mut cloned = self.clone();
        cloned.compiled_path = self.compiled_path.with_id_and_alias(id, alias);
        Rc::new(cloned)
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

    /// True for a calculated kind (`number`, `string`, `time`, `boolean`),
    /// multi-stage or not.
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

    /// True when stored values of this measure re-aggregate into coarser
    /// groups: an additive kind outside multi-stage and without a rolling
    /// window, or a time-shift proxy of such a measure.
    pub fn is_rollup_additive(&self) -> bool {
        let target = self.rollup_target();
        let measure = target.as_deref().unwrap_or(self);
        !measure.is_multi_stage() && !measure.is_cumulative() && measure.kind.is_additive()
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
        Self::is_owned_by_cube(
            &self.kind,
            self.case.as_ref(),
            &self.measure_filters,
            &self.measure_drill_filters,
            self.is_multi_stage(),
        )
    }

    pub(super) fn is_owned_by_cube(
        kind: &MeasureKind,
        case: Option<&Case>,
        measure_filters: &[Rc<SqlCall>],
        measure_drill_filters: &[Rc<SqlCall>],
        is_multi_stage: bool,
    ) -> bool {
        !is_multi_stage
            && (kind.is_owned_by_cube()
                || measure_filters.iter().any(|sql| sql.is_owned_by_cube())
                || measure_drill_filters
                    .iter()
                    .any(|sql| sql.is_owned_by_cube())
                || case.is_some_and(|case| case.is_owned_by_cube()))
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
