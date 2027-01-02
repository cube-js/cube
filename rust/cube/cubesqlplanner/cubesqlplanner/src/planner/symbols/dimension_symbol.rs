use super::common::Case;
use super::common::CompiledMemberPath;
use super::common::MultiStageProperties;
use super::deps::{self, symbol_deps};
use super::dimension_kinds::DimensionKind;
use super::MemberSymbol;
use crate::planner::SqlInterval;
use crate::planner::{CubeId, MemberId, SqlCall};
use std::rc::Rc;

/// Time-shift entry on a dimension of a calendar cube: shifts the
/// date range by either a fixed interval, a named slot (e.g.
/// `prev_year`), or a custom SQL expression.
#[derive(Clone)]
pub struct CalendarDimensionTimeShift {
    pub interval: Option<SqlInterval>,
    pub name: Option<String>,
    pub sql: Option<Rc<SqlCall>>,
}

/// `MemberSymbol::Dimension` body: Tesseract representation of a
/// `dimension` declared in the data model — a value the query can
/// group, filter or order by, but never aggregate.
#[derive(Clone)]
pub struct DimensionSymbol {
    pub(super) compiled_path: CompiledMemberPath,
    pub(super) kind: DimensionKind,
    pub(super) is_reference: bool, // Symbol is a direct reference to another symbol without any calculations
    pub(super) is_view: bool,
    pub(super) multi_stage: Option<MultiStageProperties>,
    pub(super) time_shift: Vec<CalendarDimensionTimeShift>,
    pub(super) time_shift_pk: Option<MemberId>,
    pub(super) is_self_time_shift_pk: bool, // If the dimension itself is a primary key and has time shifts, we can not reevaluate itself again while processing time shifts to avoid infinite recursion. So we raise this flag instead.
    pub(super) is_sub_query: bool,
    pub(super) propagate_filters_to_sub_query: bool,
    pub(super) mask_sql: Option<Rc<SqlCall>>,
    pub(super) field_type: Option<String>,
    pub(super) local_time: bool,
}

symbol_deps! {
    DimensionSymbol {
        kind: dep,
        mask_sql: dep,
        compiled_path: skip,
        is_reference: skip,
        is_view: skip,
        multi_stage: skip,
        time_shift: skip,
        time_shift_pk: skip,
        is_self_time_shift_pk: skip,
        is_sub_query: skip,
        propagate_filters_to_sub_query: skip,
        field_type: skip,
        local_time: skip,
    }
}

impl DimensionSymbol {
    pub fn new(
        compiled_path: CompiledMemberPath,
        kind: DimensionKind,
        is_reference: bool,
        is_view: bool,
        multi_stage: Option<MultiStageProperties>,
        time_shift: Vec<CalendarDimensionTimeShift>,
        time_shift_pk: Option<MemberId>,
        is_self_time_shift_pk: bool,
        is_sub_query: bool,
        propagate_filters_to_sub_query: bool,
        mask_sql: Option<Rc<SqlCall>>,
        field_type: Option<String>,
        local_time: bool,
    ) -> Rc<Self> {
        Rc::new(Self {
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
            field_type,
            local_time,
        })
    }

    pub fn is_calc_group(&self) -> bool {
        self.kind.is_calc_group()
    }

    /// String values declared on a `Switch` dimension; empty for any
    /// other kind.
    pub fn values(&self) -> &[String] {
        match &self.kind {
            DimensionKind::Switch(s) => s.values(),
            _ => &[],
        }
    }

    /// Case-expression body for `DimensionKind::Case`; `None` otherwise.
    pub fn case(&self) -> Option<&Case> {
        match &self.kind {
            DimensionKind::Case(c) => Some(c.case()),
            _ => None,
        }
    }

    /// `None` if the dimension has no primary SQL expression of its own.
    pub fn member_sql(&self) -> Option<&Rc<SqlCall>> {
        match &self.kind {
            DimensionKind::Regular(r) => Some(r.member_sql()),
            DimensionKind::Switch(s) => s.member_sql(),
            DimensionKind::Case(c) => c.member_sql(),
            DimensionKind::Geo(_) | DimensionKind::Shared(_) => None,
        }
    }

    pub fn time_shift(&self) -> &Vec<CalendarDimensionTimeShift> {
        &self.time_shift
    }

    pub fn time_shift_pk(&self) -> Option<&MemberId> {
        self.time_shift_pk.as_ref()
    }

    pub fn compiled_path(&self) -> &CompiledMemberPath {
        &self.compiled_path
    }

    /// Full unique identifier of the symbol: cube path, member name and
    /// any suffix that distinguishes one symbol from another.
    pub fn full_name(&self) -> String {
        self.compiled_path.full_name().clone()
    }

    pub fn id(&self) -> &crate::planner::MemberId {
        self.compiled_path.id()
    }

    /// Default alias of the dimension, derived from the compiled member
    /// path.
    pub fn alias(&self) -> String {
        self.compiled_path.alias().clone()
    }

    /// True when the cube on the symbol's path actually owns this
    /// dimension — the cube is required in the join to read the
    /// dimension from the database. False for view-exposed dimensions,
    /// multi-stage dimensions, switches, and members defined as pure
    /// compositions of other members (no `{CUBE}` references).
    pub fn owned_by_cube(&self) -> bool {
        Self::is_owned_by_cube(&self.kind, self.is_multi_stage())
    }

    pub(super) fn is_owned_by_cube(kind: &DimensionKind, is_multi_stage: bool) -> bool {
        !is_multi_stage && !kind.is_switch() && kind.is_owned_by_cube()
    }

    pub fn multi_stage(&self) -> Option<&MultiStageProperties> {
        self.multi_stage.as_ref()
    }

    pub fn is_multi_stage(&self) -> bool {
        self.multi_stage.is_some()
    }

    /// Direct mapping from the `sub_query` field of the dimension
    /// definition in the data model.
    pub fn is_sub_query(&self) -> bool {
        self.is_sub_query
    }

    /// Optional SQL expression that wraps the dimension's rendered
    /// output to mask its value (data hiding / column-level masking).
    pub fn mask_sql(&self) -> &Option<Rc<SqlCall>> {
        &self.mask_sql
    }

    pub fn dimension_type(&self) -> &str {
        self.kind.dimension_type_str()
    }

    pub fn local_time(&self) -> bool {
        self.local_time
    }

    /// Direct mapping from the `field_type` field of the dimension
    /// definition in the data model.
    pub fn field_type(&self) -> Option<&str> {
        self.field_type.as_deref()
    }

    pub fn kind(&self) -> &DimensionKind {
        &self.kind
    }

    pub fn is_time(&self) -> bool {
        self.kind.is_time()
    }

    pub fn is_geo(&self) -> bool {
        self.kind.is_geo()
    }

    pub fn is_switch(&self) -> bool {
        self.kind.is_switch()
    }

    pub fn is_case(&self) -> bool {
        self.kind.is_case()
    }

    /// Direct mapping from the `propagate_filters_to_sub_query` field
    /// of the dimension definition in the data model.
    pub fn propagate_filters_to_sub_query(&self) -> bool {
        self.propagate_filters_to_sub_query
    }

    pub fn is_reference(&self) -> bool {
        self.is_reference
    }

    pub fn is_view(&self) -> bool {
        self.is_view
    }

    /// The member this dimension references, or `None` if it is not a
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

    /// SQL calls inside the kind body. `mask_sql` is intentionally
    /// excluded: for a view member it is compiled against the cube that
    /// owns the member it references, which differs from the symbol's
    /// own `cube_name`. Including it in cube-ref validation would
    /// produce false foreign-cube errors.
    pub fn iter_sql_calls(&self) -> Box<dyn Iterator<Item = &Rc<SqlCall>> + '_> {
        self.kind.iter_sql_calls()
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

    /// Finds the calendar time-shift defined for the exact `interval`
    /// and returns it together with the primary key. `None`
    /// when either the matching shift or the primary key is missing.
    pub fn calendar_time_shift_for_interval(
        &self,
        interval: &SqlInterval,
    ) -> Option<(MemberId, CalendarDimensionTimeShift)> {
        if let Some(ts) = self.time_shift.iter().find(|shift| {
            if let Some(s_i) = &shift.interval {
                s_i == interval
            } else {
                false
            }
        }) {
            if let Some(pk) = self.time_shift_pk() {
                return Some((pk.clone(), ts.clone()));
            }
        }
        None
    }

    /// Finds the named calendar time-shift and returns it together
    /// with the primary key. Falls back to this dimension's own id when
    /// the dimension is itself the calendar primary key.
    pub fn calendar_time_shift_for_named_interval(
        &self,
        interval_name: &String,
    ) -> Option<(MemberId, CalendarDimensionTimeShift)> {
        if let Some(ts) = self.time_shift.iter().find(|shift| {
            if let Some(s_n) = &shift.name {
                s_n == interval_name
            } else {
                false
            }
        }) {
            if let Some(pk) = &self.time_shift_pk {
                return Some((pk.clone(), ts.clone()));
            } else if self.is_self_time_shift_pk {
                return Some((self.compiled_path.id().clone(), ts.clone()));
            }
        }
        None
    }
}

impl crate::utils::debug::DebugSql for DimensionSymbol {
    fn debug_sql(&self, expand_deps: bool) -> String {
        match &self.kind {
            DimensionKind::Case(c) => c.case().debug_sql(expand_deps),
            DimensionKind::Geo(g) => {
                let lat = g.latitude().debug_sql(expand_deps);
                let lon = g.longitude().debug_sql(expand_deps);
                format!("GEO({}, {})", lat, lon)
            }
            DimensionKind::Switch(s) if s.is_calc_group() => {
                format!("SWITCH({})", self.full_name())
            }
            _ => {
                if let Some(sql) = self.member_sql() {
                    sql.debug_sql(expand_deps)
                } else {
                    "".to_string()
                }
            }
        }
    }
}
