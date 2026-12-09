use crate::cube_bridge::access_policy_definition::AccessPolicyMembers;
use crate::cube_bridge::base_query_options::FilterValue;
use crate::test_fixtures::cube_bridge::{
    MockAccessPolicyDefinition, MockAccessPolicyFilter, MockAccessPolicyRowLevel,
};
use serde::Deserialize;

/// An `access_policy` entry of a cube or view, written as in a data model.
/// Conditions and filter values are literals: they don't depend on the security context.
#[derive(Debug, Deserialize)]
pub struct YamlAccessPolicy {
    #[serde(default)]
    group: Option<String>,
    #[serde(default)]
    groups: Option<Vec<String>>,
    #[serde(default)]
    conditions: Vec<YamlAccessPolicyCondition>,
    #[serde(default)]
    member_level: Option<YamlAccessPolicyMembers>,
    #[serde(default)]
    member_masking: Option<YamlAccessPolicyMembers>,
    #[serde(default)]
    row_level: Option<YamlAccessPolicyRowLevel>,
}

#[derive(Debug, Deserialize)]
struct YamlAccessPolicyCondition {
    #[serde(rename = "if")]
    result: bool,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum YamlMemberList {
    // `*`, or a single member.
    One(String),
    List(Vec<String>),
}

#[derive(Debug, Deserialize)]
struct YamlAccessPolicyMembers {
    #[serde(default)]
    includes: Option<YamlMemberList>,
    #[serde(default)]
    excludes: Option<YamlMemberList>,
}

#[derive(Debug, Deserialize)]
struct YamlAccessPolicyRowLevel {
    #[serde(default)]
    allow_all: Option<bool>,
    #[serde(default)]
    filters: Option<Vec<YamlAccessPolicyFilter>>,
}

#[derive(Debug, Deserialize)]
struct YamlAccessPolicyFilter {
    #[serde(default)]
    member: Option<String>,
    #[serde(default)]
    operator: Option<String>,
    #[serde(default)]
    values: Option<Vec<FilterValue>>,
    #[serde(default)]
    and: Option<Vec<YamlAccessPolicyFilter>>,
    #[serde(default)]
    or: Option<Vec<YamlAccessPolicyFilter>>,
}

fn member_path(cube_name: &str, member: &str) -> String {
    if member.contains('.') {
        member.to_string()
    } else {
        format!("{}.{}", cube_name, member)
    }
}

impl YamlMemberList {
    fn resolve(&self, cube_name: &str, cube_members: &[String]) -> Vec<String> {
        match self {
            Self::One(all) if all == "*" => cube_members
                .iter()
                .map(|member| member_path(cube_name, member))
                .collect(),
            Self::One(member) => vec![member_path(cube_name, member)],
            Self::List(members) => members
                .iter()
                .map(|member| member_path(cube_name, member))
                .collect(),
        }
    }
}

impl YamlAccessPolicyMembers {
    // As the schema compiler prepares them: `includes` defaults to every member.
    fn build(&self, cube_name: &str, cube_members: &[String]) -> AccessPolicyMembers {
        AccessPolicyMembers {
            includes_members: self
                .includes
                .as_ref()
                .unwrap_or(&YamlMemberList::One("*".to_string()))
                .resolve(cube_name, cube_members),
            excludes_members: self
                .excludes
                .as_ref()
                .map(|excludes| excludes.resolve(cube_name, cube_members))
                .unwrap_or_default(),
        }
    }
}

impl YamlAccessPolicyFilter {
    fn build(&self, cube_name: &str) -> MockAccessPolicyFilter {
        let nested = |filters: &Option<Vec<YamlAccessPolicyFilter>>| {
            filters.as_ref().map(|filters| {
                filters
                    .iter()
                    .map(|filter| filter.build(cube_name))
                    .collect::<Vec<_>>()
            })
        };
        MockAccessPolicyFilter::builder()
            .member_reference_opt(
                self.member
                    .as_ref()
                    .map(|member| member_path(cube_name, member)),
            )
            .operator_opt(self.operator.clone())
            .values(self.values.clone())
            .and(nested(&self.and))
            .or(nested(&self.or))
            .build()
    }
}

impl YamlAccessPolicy {
    pub fn build(&self, cube_name: &str, cube_members: &[String]) -> MockAccessPolicyDefinition {
        let row_level = self.row_level.as_ref().map(|row_level| {
            MockAccessPolicyRowLevel::builder()
                .allow_all(row_level.allow_all)
                .filters(row_level.filters.as_ref().map(|filters| {
                    filters
                        .iter()
                        .map(|filter| filter.build(cube_name))
                        .collect()
                }))
                .build()
        });
        MockAccessPolicyDefinition::builder()
            .cube_name(cube_name)
            .group(self.group.clone())
            .groups(self.groups.clone())
            .member_level(
                self.member_level
                    .as_ref()
                    .map(|members| members.build(cube_name, cube_members)),
            )
            .member_masking(
                self.member_masking
                    .as_ref()
                    .map(|members| members.build(cube_name, cube_members)),
            )
            .conditions(self.conditions.iter().map(|c| c.result).collect())
            .row_level(row_level)
            .build()
    }
}
