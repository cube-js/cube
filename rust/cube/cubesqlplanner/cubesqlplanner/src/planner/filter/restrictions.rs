//! What a node's filters say about its members, as the plain data symbol
//! transforms take.

use super::{Filter, FilterGroup, FilterGroupOperator, FilterItem};
use crate::planner::symbols::transforms::{AllowedValues, FilterPredicate};
use crate::planner::MemberSymbol;
use std::rc::Rc;

/// The values ANDed `filters` leave each member they restrict.
pub fn allowed_values(filters: &[FilterItem]) -> AllowedValues {
    let all = all_of(filters);
    let mut result = AllowedValues::default();
    for member in filtered_members(filters) {
        if result.get(&member).is_none() {
            if let Some(values) = all.find_value_restriction(&member) {
                result.add(member, values);
            }
        }
    }
    result
}

/// The predicates of ANDed `filters` that hold on their own: `find_subtree_for_members`
/// finds a subtree exactly when the members cover one of these.
pub fn standalone_predicates(filters: &[FilterItem]) -> Vec<FilterPredicate> {
    let mut result = Vec::new();
    for item in filters {
        match item {
            FilterItem::Group(group) if group.operator == FilterGroupOperator::And => {
                result.extend(standalone_predicates(&group.items));
            }
            // An OR narrows nothing unless the whole of it is kept.
            FilterItem::Group(_) | FilterItem::Item(_) | FilterItem::Segment(_) => {
                let mut leaves = Vec::new();
                if collect_leaves(item, &mut leaves) {
                    result.push(FilterPredicate::new(leaves));
                }
            }
        }
    }
    result
}

/// The values of a `switch` dimension that `filter` leaves; all the values of
/// any other dimension.
pub fn get_filtered_values(symbol: &Rc<MemberSymbol>, filter: &Option<Filter>) -> Vec<String> {
    let Ok(dimension) = symbol.peel_refs().as_dimension() else {
        return vec![];
    };
    let allowed = filter
        .as_ref()
        .filter(|_| dimension.is_switch())
        .and_then(|filter| all_of(&filter.items).find_value_restriction(symbol));
    match allowed {
        Some(allowed) => dimension
            .values()
            .iter()
            .filter(|value| allowed.contains(value))
            .cloned()
            .collect(),
        None => dimension.values().to_vec(),
    }
}

fn all_of(filters: &[FilterItem]) -> FilterItem {
    FilterItem::Group(Rc::new(FilterGroup::new(
        FilterGroupOperator::And,
        filters.to_vec(),
    )))
}

// The members of the value filters, resolved the way `find_value_restriction`
// compares them.
fn filtered_members(filters: &[FilterItem]) -> Vec<Rc<MemberSymbol>> {
    let mut result: Vec<Rc<MemberSymbol>> = Vec::new();
    for item in filters {
        let members = match item {
            FilterItem::Group(group) => filtered_members(&group.items),
            FilterItem::Item(filter) => vec![filter.member_evaluator().resolve_reference_chain()],
            FilterItem::Segment(_) => vec![],
        };
        for member in members {
            if !result.contains(&member) {
                result.push(member);
            }
        }
    }
    result
}

// False when the tree holds an empty group, which no members cover.
fn collect_leaves(item: &FilterItem, leaves: &mut Vec<Vec<String>>) -> bool {
    match item {
        FilterItem::Group(group) => {
            !group.items.is_empty() && group.items.iter().all(|item| collect_leaves(item, leaves))
        }
        FilterItem::Item(filter) => {
            let member = filter.member_evaluator().resolve_reference_chain();
            leaves.push(vec![member.full_name()]);
            true
        }
        FilterItem::Segment(segment) => {
            leaves.push(segment.binding_names());
            true
        }
    }
}
