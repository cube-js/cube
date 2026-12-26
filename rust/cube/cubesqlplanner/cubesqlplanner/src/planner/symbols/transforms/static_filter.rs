use super::super::common::Case;
use super::super::dimension_kinds::DimensionKind;
use super::super::{DimensionSymbol, MeasureSymbol, MemberSymbol, QueryNodeContext};
use crate::planner::symbols::deps::{DepVisitorMut, SymbolDeps};
use crate::planner::{SqlCall, SqlCallFilterParamsItem};
use cubenativeutils::CubeError;
use std::rc::Rc;

/// The values a query node's filters leave each member they restrict.
#[derive(Default)]
pub struct AllowedValues {
    members: Vec<(Rc<MemberSymbol>, Vec<String>)>,
}

impl AllowedValues {
    pub fn add(&mut self, member: Rc<MemberSymbol>, values: Vec<String>) {
        self.members.push((member, values));
    }

    /// `None` when nothing restricts `member`; an empty list when its filters
    /// contradict each other.
    pub fn get(&self, member: &Rc<MemberSymbol>) -> Option<&[String]> {
        self.members
            .iter()
            .find(|(restricted, _)| restricted == member)
            .map(|(_, values)| values.as_slice())
    }
}

/// A predicate of a query node that only applies as a whole, by the names of
/// what it filters: a leaf may answer to several, or to none.
pub struct FilterPredicate {
    leaves: Vec<Vec<String>>,
}

impl FilterPredicate {
    pub fn new(leaves: Vec<Vec<String>>) -> Self {
        Self { leaves }
    }

    /// Whether `members` name every leaf.
    pub fn is_covered_by(&self, members: &[&String]) -> bool {
        self.leaves
            .iter()
            .all(|names| names.iter().any(|name| members.contains(&name)))
    }
}

/// What `Specializer` reads of the query node it specializes against.
pub struct SpecializerInputs {
    /// By the node's dimension filters.
    pub allowed_values: AllowedValues,
    /// Of all the node's filters: a FILTER_PARAMS binding may name any filtered
    /// member, not only a dimension.
    pub predicates: Vec<FilterPredicate>,
    pub node_context: QueryNodeContext,
}

/// Specializes symbols against the query node that computes them: prunes
/// `case` branches the node's filters rule out, picks the branch of a
/// QUERY_CONTEXT case and marks which `FILTER_PARAMS` bindings they reach.
pub struct Specializer {
    inputs: SpecializerInputs,
    reach: Reach,
}

enum Reach {
    // A multi-stage stage's member: the members it reads are planned with
    // states of their own.
    OwnNode,
    // Every member the query computes itself, stopping at the ones another
    // query computes.
    ComputedHere { plans_multi_stage: bool },
}

impl Specializer {
    pub fn for_query(inputs: SpecializerInputs, plans_multi_stage: bool) -> Self {
        Self::new(inputs, Reach::ComputedHere { plans_multi_stage })
    }

    pub fn for_stage_member(inputs: SpecializerInputs) -> Self {
        Self::new(inputs, Reach::OwnNode)
    }

    fn new(inputs: SpecializerInputs, reach: Reach) -> Self {
        Self { inputs, reach }
    }

    pub fn specialize(&self, symbol: &Rc<MemberSymbol>) -> Result<Rc<MemberSymbol>, CubeError> {
        let pruned = self.prune_case(symbol)?;
        // Checked after pruning: a multi-stage case pruned to one branch is
        // computed here as a regular member.
        if self.computed_elsewhere(&pruned) {
            return Ok(symbol.clone());
        }
        let mut node = pruned.as_ref().clone();
        node.visit_deps_mut(&mut SpecializeVisitor { specializer: self })?;
        Ok(Rc::new(node))
    }

    fn prune_case(&self, symbol: &Rc<MemberSymbol>) -> Result<Rc<MemberSymbol>, CubeError> {
        match symbol.as_ref() {
            MemberSymbol::Dimension(dim) => {
                if let Some(new_case) = dim.case().and_then(|case| self.reachable_case(case)) {
                    return Ok(MemberSymbol::new_dimension(replace_dimension_case(
                        dim, new_case,
                    )));
                }
            }
            MemberSymbol::Measure(meas) => match meas.case() {
                // The stage computing a multi-stage measure resolves it at its own grain.
                Some(Case::CaseContext(case)) if !self.computed_elsewhere(symbol) => {
                    let sql = case.resolve(&self.inputs.node_context)?;
                    return Ok(MemberSymbol::new_measure(resolve_measure_case(meas, sql)));
                }
                Some(case) => {
                    if let Some(new_case) = self.reachable_case(case) {
                        return Ok(MemberSymbol::new_measure(replace_measure_case(
                            meas, new_case,
                        )));
                    }
                }
                None => {}
            },
            MemberSymbol::TimeDimension(_)
            | MemberSymbol::MemberExpression(_)
            | MemberSymbol::Ref(_) => {}
        }
        Ok(symbol.clone())
    }

    // `case` without the branches the node's filters rule out; `None` when they
    // leave its switch unrestricted.
    fn reachable_case(&self, case: &Case) -> Option<Case> {
        // `allowed_values` holds the members behind the references.
        let switch = case.case_switch_dimension()?.resolve_reference_chain();
        case.keep_values(self.inputs.allowed_values.get(&switch)?)
    }

    // Whether another query computes `symbol`, so this one leaves it as is.
    fn computed_elsewhere(&self, symbol: &MemberSymbol) -> bool {
        match self.reach {
            Reach::ComputedHere { plans_multi_stage } => {
                is_computed_elsewhere(symbol, plans_multi_stage)
            }
            Reach::OwnNode => false,
        }
    }
}

// The body of a subquery dimension, and of a multi-stage member when the query
// plans those as stages, is computed by another query against its own filters.
// A view member or a time dimension only wraps a member, so it is looked through.
fn is_computed_elsewhere(symbol: &MemberSymbol, plans_multi_stage: bool) -> bool {
    match symbol {
        MemberSymbol::Dimension(d) => (plans_multi_stage && d.is_multi_stage()) || d.is_sub_query(),
        MemberSymbol::Measure(m) => plans_multi_stage && m.is_multi_stage(),
        MemberSymbol::TimeDimension(_)
        | MemberSymbol::Ref(_)
        | MemberSymbol::MemberExpression(_) => false,
    }
}

struct SpecializeVisitor<'s> {
    specializer: &'s Specializer,
}

impl DepVisitorMut for SpecializeVisitor<'_> {
    fn symbol(&mut self, slot: &mut Rc<MemberSymbol>) -> Result<(), CubeError> {
        if let Reach::ComputedHere { .. } = self.specializer.reach {
            *slot = self.specializer.specialize(slot)?;
        }
        Ok(())
    }

    fn filter_params_group(
        &mut self,
        items: &mut [SqlCallFilterParamsItem],
    ) -> Result<(), CubeError> {
        // Matched against the whole group, since that is the predicate the group
        // renders: an OR group survives only when every member of it matches.
        let members = items
            .iter()
            .map(|item| &item.filter_symbol_name)
            .collect::<Vec<_>>();
        let active = self
            .specializer
            .inputs
            .predicates
            .iter()
            .any(|predicate| predicate.is_covered_by(&members));
        for item in items.iter_mut() {
            item.active = active;
        }
        Ok(())
    }
}

// The measure computing the chosen branch: its kind aggregates that branch's
// SQL in place of the case.
fn resolve_measure_case(measure: &MeasureSymbol, sql: Rc<SqlCall>) -> Rc<MeasureSymbol> {
    let mut new = measure.clone();
    new.kind = measure.kind.over_input_sql(sql);
    new.case = None;
    Rc::new(new)
}

fn replace_measure_case(measure: &MeasureSymbol, new_case: Case) -> Rc<MeasureSymbol> {
    let mut new = measure.clone();
    new.case = Some(new_case);
    Rc::new(new)
}

fn replace_dimension_case(dimension: &DimensionSymbol, new_case: Case) -> Rc<DimensionSymbol> {
    let mut new = dimension.clone();
    if new_case.is_single_value() {
        //FIXME - Hack: we don't treat a single-element case as a multi-stage dimension
        new.multi_stage = None;
    }
    if let DimensionKind::Case(ref c) = new.kind {
        new.kind = DimensionKind::Case(c.replace_case(new_case));
    }
    Rc::new(new)
}
