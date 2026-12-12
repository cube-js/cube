use super::has_multi_stage_members;
use crate::planner::{MemberId, MemberSymbol};
use cubenativeutils::CubeError;
use std::collections::HashSet;
use std::rc::Rc;

/// The measures with no multi-stage member that `measures` are computed from,
/// in the order they are reached. A measure with no multi-stage member is its
/// own leaf.
pub fn collect_multi_stage_leaf_measures(
    measures: &[Rc<MemberSymbol>],
) -> Result<Vec<Rc<MemberSymbol>>, CubeError> {
    let mut visited = HashSet::new();
    let mut leaves = Vec::new();
    for measure in measures {
        push_leaves(measure, &mut visited, &mut leaves)?;
    }
    Ok(leaves)
}

fn push_leaves(
    measure: &Rc<MemberSymbol>,
    visited: &mut HashSet<MemberId>,
    leaves: &mut Vec<Rc<MemberSymbol>>,
) -> Result<(), CubeError> {
    let measure = measure.peel_refs();
    if !visited.insert(measure.id().clone()) {
        return Ok(());
    }
    if !has_multi_stage_members(&measure, true)? {
        leaves.push(measure);
        return Ok(());
    }
    for input in measure.get_dependencies() {
        if input.is_measure() {
            push_leaves(&input, visited, leaves)?;
        }
    }
    Ok(())
}
