use super::policy_filter::{PolicyFilter, RowLevel};
use super::policy_members::PolicyMemberAccess;
use super::query_access_policies::{QueryAccessPolicies, QueryAccessPolicy};
use crate::cube_bridge::access_policy_callback::{AccessPolicyCondition, AccessPolicyFilterValues};
use crate::cube_bridge::access_policy_definition::AccessPolicyDefinition;
use crate::cube_bridge::access_policy_filter::AccessPolicyFilter;
use crate::cube_bridge::security_context::SecurityContext;
use cubenativeutils::CubeError;
use std::collections::{HashMap, HashSet};
use std::rc::Rc;

const ALL_GROUPS: &str = "*";

#[derive(Clone, Debug, PartialEq)]
enum PolicyGroups {
    AnyOf(Vec<String>),
    // Both `group` and `groups`: an error for every query the policy is evaluated for.
    Conflicting { group: String, groups: Vec<String> },
}

impl PolicyGroups {
    fn new(group: &Option<String>, groups: &Option<Vec<String>>) -> Self {
        match (group, groups) {
            (Some(group), Some(groups)) => Self::Conflicting {
                group: group.clone(),
                groups: groups.clone(),
            },
            (Some(group), None) => Self::AnyOf(vec![group.clone()]),
            (None, Some(groups)) => Self::AnyOf(groups.clone()),
            (None, None) => Self::AnyOf(vec![ALL_GROUPS.to_string()]),
        }
    }

    fn admit(&self, cube_name: &str, user_groups: &HashSet<String>) -> Result<bool, CubeError> {
        match self {
            Self::AnyOf(groups) => Ok(groups
                .iter()
                .any(|group| group == ALL_GROUPS || user_groups.contains(group))),
            Self::Conflicting { group, groups } => Err(CubeError::user(format!(
                "Access policy cannot have both 'group' and 'groups' properties.\nPolicy in cube '{}' has group '{}' and groups '{}'.\nUse either 'group' or 'groups', not both.",
                cube_name,
                group,
                groups.join(", ")
            ))),
        }
    }
}

type ModelFilterValues = Option<Rc<dyn AccessPolicyFilterValues>>;

struct ModelAccessPolicy {
    groups: PolicyGroups,
    conditions: Vec<Rc<dyn AccessPolicyCondition>>,
    member_access: PolicyMemberAccess,
    row_level: RowLevel<ModelFilterValues>,
}

impl ModelAccessPolicy {
    fn try_new(definition: &dyn AccessPolicyDefinition) -> Result<Self, CubeError> {
        let data = definition.static_data();
        let row_level = match definition.row_level()? {
            Some(row_level) if row_level.static_data().allow_all != Some(true) => {
                let filters = row_level
                    .filters()?
                    .unwrap_or_default()
                    .iter()
                    .map(|filter| policy_filter(filter.as_ref(), &data.cube_name))
                    .collect::<Result<Vec<_>, _>>()?;
                if filters.is_empty() {
                    RowLevel::All
                } else {
                    RowLevel::Filtered(filters)
                }
            }
            _ => RowLevel::All,
        };
        Ok(Self {
            groups: PolicyGroups::new(&data.group, &data.groups),
            conditions: definition.conditions()?.unwrap_or_default(),
            member_access: PolicyMemberAccess::new(
                data.member_level.as_ref(),
                data.member_masking.as_ref(),
            ),
            row_level,
        })
    }

    fn applies(
        &self,
        cube_name: &str,
        security_context: &Rc<dyn SecurityContext>,
        user_groups: &HashSet<String>,
    ) -> Result<bool, CubeError> {
        let admitted = self.groups.admit(cube_name, user_groups)?;
        // Conditions are evaluated even when the groups already rule the
        // policy out, so a failing condition fails every query on the cube.
        let mut conditions_hold = true;
        for condition in &self.conditions {
            conditions_hold &= condition.evaluate(security_context.clone())?;
        }
        Ok(admitted && conditions_hold)
    }

    fn compile(
        &self,
        security_context: &Rc<dyn SecurityContext>,
    ) -> Result<QueryAccessPolicy, CubeError> {
        let row_level = self.row_level.try_map_values(&mut |values| match values {
            Some(values) => values.evaluate(security_context.clone()),
            None => Ok(None),
        })?;
        Ok(QueryAccessPolicy::new(
            self.member_access.clone(),
            row_level,
        ))
    }
}

fn policy_filter(
    filter: &dyn AccessPolicyFilter,
    cube_name: &str,
) -> Result<PolicyFilter<ModelFilterValues>, CubeError> {
    let nested = |items: Vec<Rc<dyn AccessPolicyFilter>>| {
        items
            .iter()
            .map(|item| policy_filter(item.as_ref(), cube_name))
            .collect::<Result<Vec<_>, _>>()
    };
    if let Some(items) = filter.and()? {
        return Ok(PolicyFilter::And(nested(items)?));
    }
    if let Some(items) = filter.or()? {
        return Ok(PolicyFilter::Or(nested(items)?));
    }
    let data = filter.static_data();
    match (&data.member_reference, &data.operator) {
        (Some(member), Some(operator)) => Ok(PolicyFilter::Member {
            member: member.clone(),
            operator: operator.clone(),
            values: filter.values()?,
        }),
        _ => Err(CubeError::user(format!(
            "An access policy filter of cube '{}' needs a member and an operator, or 'and' / 'or'",
            cube_name
        ))),
    }
}

/// The access policies of a compiled data model, by the cube or view that declares them.
#[derive(Default)]
pub struct ModelAccessPolicies {
    by_cube: HashMap<String, Vec<ModelAccessPolicy>>,
}

impl ModelAccessPolicies {
    pub fn try_new(definitions: &[Rc<dyn AccessPolicyDefinition>]) -> Result<Self, CubeError> {
        let mut by_cube: HashMap<String, Vec<ModelAccessPolicy>> = HashMap::new();
        for definition in definitions {
            by_cube
                .entry(definition.static_data().cube_name.clone())
                .or_default()
                .push(ModelAccessPolicy::try_new(definition.as_ref())?);
        }
        Ok(Self { by_cube })
    }

    /// The policies of `cubes` that apply to a user, with their values computed
    /// for the user's security context. Cubes without policies are left out.
    pub fn compile<'a>(
        &self,
        cubes: impl IntoIterator<Item = &'a str>,
        security_context: &Rc<dyn SecurityContext>,
        user_groups: &HashSet<String>,
    ) -> Result<QueryAccessPolicies, CubeError> {
        let mut by_cube = HashMap::new();
        for cube_name in cubes {
            let Some(policies) = self.by_cube.get(cube_name) else {
                continue;
            };
            let mut applicable = Vec::new();
            for policy in policies {
                if policy.applies(cube_name, security_context, user_groups)? {
                    applicable.push(policy.compile(security_context)?);
                }
            }
            by_cube.insert(cube_name.to_string(), applicable);
        }
        Ok(QueryAccessPolicies::new(by_cube))
    }
}
