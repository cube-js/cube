use super::policy_filter::RowLevel;
use super::policy_members::PolicyMemberAccess;
use crate::cube_bridge::base_query_options::FilterValue;
use std::collections::HashMap;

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
}
