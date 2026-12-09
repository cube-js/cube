use crate::cube_bridge::access_policy_definition::AccessPolicyMembers;
use std::collections::HashSet;

/// Members an access policy covers: those it includes and doesn't exclude.
#[derive(Clone, Debug, PartialEq)]
pub struct PolicyMembers {
    includes: HashSet<String>,
    excludes: HashSet<String>,
}

impl PolicyMembers {
    pub fn new(members: &AccessPolicyMembers) -> Self {
        Self {
            includes: members.includes_members.iter().cloned().collect(),
            excludes: members.excludes_members.iter().cloned().collect(),
        }
    }

    pub fn covers(&self, member: &str) -> bool {
        self.includes.contains(member) && !self.excludes.contains(member)
    }
}

/// The members an access policy grants and masks. A policy without
/// `memberLevel` grants every member in full.
#[derive(Clone, Debug, PartialEq)]
pub struct PolicyMemberAccess {
    member_level: Option<PolicyMembers>,
    member_masking: Option<PolicyMembers>,
}

impl PolicyMemberAccess {
    pub fn new(
        member_level: Option<&AccessPolicyMembers>,
        member_masking: Option<&AccessPolicyMembers>,
    ) -> Self {
        Self {
            member_level: member_level.map(PolicyMembers::new),
            member_masking: member_masking.map(PolicyMembers::new),
        }
    }

    pub fn grants_in_full(&self, member: &str) -> bool {
        self.member_level
            .as_ref()
            .is_none_or(|members| members.covers(member))
    }

    pub fn grants_masked(&self, member: &str) -> bool {
        self.member_masking
            .as_ref()
            .is_some_and(|members| members.covers(member))
    }

    pub fn grants(&self, member: &str) -> bool {
        self.grants_in_full(member) || self.grants_masked(member)
    }
}
