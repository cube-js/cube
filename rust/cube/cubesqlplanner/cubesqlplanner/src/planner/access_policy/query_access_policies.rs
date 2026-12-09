use super::policy_filter::{PolicyFilter, RowLevel};
use super::policy_members::PolicyMemberAccess;
use crate::cube_bridge::base_query_options::FilterValue;
use std::collections::{HashMap, HashSet};

/// The filter values a query's policy computed: `None` when there are none.
pub type QueryFilterValues = Option<Vec<FilterValue>>;

/// An access policy that applies to a query's user.
#[derive(Clone, Debug, PartialEq)]
pub struct QueryAccessPolicy {
    member_access: PolicyMemberAccess,
    row_level: RowLevel<QueryFilterValues>,
}

impl QueryAccessPolicy {
    pub fn new(member_access: PolicyMemberAccess, row_level: RowLevel<QueryFilterValues>) -> Self {
        Self {
            member_access,
            row_level,
        }
    }

    pub fn member_access(&self) -> &PolicyMemberAccess {
        &self.member_access
    }

    pub fn row_level(&self) -> &RowLevel<QueryFilterValues> {
        &self.row_level
    }

    // `None` when the policy grants every row.
    fn row_filter(&self) -> Option<QueryPolicyFilter> {
        match &self.row_level {
            RowLevel::All => None,
            RowLevel::Filtered(filters) => Some(all_of(filters.clone())),
        }
    }
}

pub type QueryPolicyFilter = PolicyFilter<QueryFilterValues>;

/// The rows of a cube a query may read.
#[derive(Clone, Debug, PartialEq)]
pub enum RowAccess {
    Unrestricted,
    Filtered(QueryPolicyFilter),
    Denied,
}

fn all_of(mut filters: Vec<QueryPolicyFilter>) -> QueryPolicyFilter {
    if filters.len() == 1 {
        filters.remove(0)
    } else {
        PolicyFilter::And(filters)
    }
}

fn any_of(mut filters: Vec<QueryPolicyFilter>) -> QueryPolicyFilter {
    if filters.len() == 1 {
        filters.remove(0)
    } else {
        PolicyFilter::Or(filters)
    }
}

/// The access policies of the cubes a query reads, compiled for its user.
#[derive(Clone, Debug, Default)]
pub struct QueryAccessPolicies {
    by_cube: HashMap<String, Vec<QueryAccessPolicy>>,
}

impl QueryAccessPolicies {
    pub fn new(by_cube: HashMap<String, Vec<QueryAccessPolicy>>) -> Self {
        Self { by_cube }
    }

    /// `None` for a cube without policies; an empty list when none applies to the user.
    pub fn for_cube(&self, cube_name: &str) -> Option<&[QueryAccessPolicy]> {
        self.by_cube
            .get(cube_name)
            .map(|policies| policies.as_slice())
    }

    /// The rows of `cube_name` a query reading `members` of it may see. Each
    /// member is visible on the rows of any policy granting it, and the query
    /// sees the rows every member is visible on. A cube read without naming
    /// its members, such as through a view, is granted by every policy.
    pub fn row_access<'a>(
        &self,
        cube_name: &str,
        members: impl IntoIterator<Item = &'a str>,
    ) -> RowAccess {
        let Some(policies) = self.for_cube(cube_name) else {
            return RowAccess::Unrestricted;
        };
        let mut granting_sets = Vec::new();
        let mut seen = HashSet::new();
        for member in members {
            let granting = (0..policies.len())
                .filter(|&i| policies[i].member_access().grants(member))
                .collect::<Vec<_>>();
            if seen.insert(granting.clone()) {
                granting_sets.push(granting);
            }
        }
        if granting_sets.is_empty() {
            granting_sets.push((0..policies.len()).collect());
        }

        let mut constraints = Vec::new();
        for granting in granting_sets {
            if granting.is_empty() {
                return RowAccess::Denied;
            }
            let filters = granting
                .iter()
                .map(|&i| policies[i].row_filter())
                .collect::<Option<Vec<_>>>();
            if let Some(filters) = filters {
                constraints.push(any_of(filters));
            }
        }
        if constraints.is_empty() {
            RowAccess::Unrestricted
        } else {
            RowAccess::Filtered(all_of(constraints))
        }
    }
}
