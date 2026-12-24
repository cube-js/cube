use super::super::measure_symbol::MeasureTimeShifts;
use super::super::MemberSymbol;
use std::rc::Rc;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MultiStageFilterMode {
    Relative,
    Fixed,
}

/// Compiled multi-stage `filter:` directive.
///
/// `mode` defaults to `Relative` when omitted in the user-facing schema —
/// normalized at construction time so the planner sees a single concrete
/// value. The `include` predicates are AND-combined with whatever survives
/// `exclude` / `keep_only` against the chosen base state.
#[derive(Clone)]
pub struct MultiStageFilter {
    pub mode: MultiStageFilterMode,
    pub exclude: Option<Vec<Rc<MemberSymbol>>>,
    pub keep_only: Option<Vec<Rc<MemberSymbol>>>,
    pub include: Vec<IncludeFilter>,
}

/// A predicate of `filter.include` as the model declares it: its member is
/// resolved, its operator and values are left for the filters to interpret.
#[derive(Clone)]
pub enum IncludeFilter {
    Member {
        member: Rc<MemberSymbol>,
        operator: String,
        values: Vec<IncludeFilterValue>,
    },
    And(Vec<IncludeFilter>),
    Or(Vec<IncludeFilter>),
}

#[derive(Clone, Debug, PartialEq)]
pub enum IncludeFilterValue {
    Str(String),
    Bool(bool),
    Num(f64),
    Null,
}

/// Set operation on the inherited grain context of a multi-stage member.
///
/// The three lists mutate the parent grain — `exclude` removes,
/// `keep_only` intersects, `include` adds.
#[derive(Clone, Default)]
pub struct MultiStageGrain {
    pub exclude: Option<Vec<Rc<MemberSymbol>>>,
    pub keep_only: Option<Vec<Rc<MemberSymbol>>>,
    pub include: Option<Vec<Rc<MemberSymbol>>>,
}

impl MultiStageGrain {
    /// The partition grain `dims` narrow to: `exclude` removes, then
    /// `keep_only` intersects what's left. `include` is not applied here.
    pub fn partition(&self, dims: &[Rc<MemberSymbol>]) -> Vec<Rc<MemberSymbol>> {
        let dims: Vec<Rc<MemberSymbol>> = if let Some(exclude) = &self.exclude {
            dims.iter()
                .filter(|d| !exclude.iter().any(|m| d.matches_grain_reference(m)))
                .cloned()
                .collect()
        } else {
            dims.to_vec()
        };
        if let Some(keep_only) = &self.keep_only {
            dims.into_iter()
                .filter(|d| keep_only.iter().any(|m| d.matches_grain_reference(m)))
                .collect()
        } else {
            dims
        }
    }
}

/// Which model keys declare the member's grain. A `grain:` block replaces
/// `reduce_by` / `group_by` / `add_group_by` entirely, and dimensions accept
/// only `add_group_by`, so widening the grain has to go through the same keys.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GrainDeclaration {
    Grain,
    GroupByKeys,
}

impl GrainDeclaration {
    /// The key that adds a dimension to the grain.
    pub fn include_key(&self) -> &'static str {
        match self {
            Self::Grain => "grain.include",
            Self::GroupByKeys => "add_group_by",
        }
    }
}

#[derive(Clone)]
pub struct MultiStageProperties {
    pub grain: MultiStageGrain,
    pub grain_declaration: GrainDeclaration,
    pub filter: Option<MultiStageFilter>,
    pub time_shift: Option<MeasureTimeShifts>,
}
