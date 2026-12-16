use crate::cube_bridge::base_query_options::FilterValue;
use crate::cube_bridge::security_context::SecurityContext;
use crate::planner::access_policy::{PolicyFilter, QueryAccessPolicies, RowLevel};
use crate::test_fixtures::cube_bridge::{MockSchema, MockSecurityContext};
use cubenativeutils::CubeError;
use indoc::indoc;
use std::collections::HashSet;
use std::rc::Rc;

const CUBES: &str = indoc! {r#"
    cubes:
      - name: orders
        sql_table: orders
        dimensions:
          - name: id
            type: number
            sql: id
            primary_key: true
          - name: status
            type: string
            sql: status
          - name: amount
            type: number
            sql: amount
        measures:
          - name: count
            type: count
"#};

fn schema(access_policy: &str) -> MockSchema {
    let policy = access_policy
        .lines()
        .map(|line| format!("      {}", line))
        .collect::<Vec<_>>()
        .join("\n");
    MockSchema::from_yaml(&format!("{}    access_policy:\n{}\n", CUBES, policy)).unwrap()
}

fn compile_for(
    schema: &MockSchema,
    cubes: &[&str],
    groups: &[&str],
) -> Result<QueryAccessPolicies, CubeError> {
    let security_context: Rc<dyn SecurityContext> = Rc::new(MockSecurityContext);
    let groups = groups.iter().map(|g| g.to_string()).collect::<HashSet<_>>();
    schema
        .create_access_policies()?
        .compile(cubes.iter().copied(), &security_context, &groups)
}

fn applicable_count(schema: &MockSchema, groups: &[&str]) -> usize {
    compile_for(schema, &["orders"], groups)
        .unwrap()
        .for_cube("orders")
        .unwrap()
        .len()
}

fn member_filter(
    member: &str,
    operator: &str,
    values: &[&str],
) -> PolicyFilter<Option<Vec<FilterValue>>> {
    PolicyFilter::Member {
        member: member.to_string(),
        operator: operator.to_string(),
        values: Some(
            values
                .iter()
                .map(|v| FilterValue::Str(v.to_string()))
                .collect(),
        ),
    }
}

#[test]
fn group_selects_policies() {
    let schema = schema(indoc! {r#"
        - group: manager
        - groups: [analyst, auditor]
        - group: "*"
    "#});

    assert_eq!(applicable_count(&schema, &[]), 1);
    assert_eq!(applicable_count(&schema, &["manager"]), 2);
    assert_eq!(applicable_count(&schema, &["auditor", "manager"]), 3);
}

#[test]
fn policy_without_groups_applies_to_everyone() {
    let schema = schema("- row_level:\n    allow_all: true");

    assert_eq!(applicable_count(&schema, &[]), 1);
}

#[test]
fn conditions_must_all_hold() {
    let schema = schema(indoc! {r#"
        - group: "*"
          conditions:
            - if: true
            - if: false
        - group: "*"
          conditions:
            - if: true
    "#});

    assert_eq!(applicable_count(&schema, &[]), 1);
}

#[test]
fn group_and_groups_together_fail_the_queries_on_the_cube() {
    let schema = schema(indoc! {r#"
        - group: manager
          groups: [analyst]
    "#});

    let error = compile_for(&schema, &["orders"], &["manager"]).unwrap_err();
    assert!(error
        .message
        .contains("cannot have both 'group' and 'groups'"));
    assert!(compile_for(&schema, &[], &["manager"]).is_ok());
}

#[test]
fn cubes_without_policies_are_left_out() {
    let schema = schema("- group: manager");
    let policies = compile_for(&schema, &["orders", "users"], &[]).unwrap();

    assert_eq!(policies.for_cube("orders").map(|p| p.len()), Some(0));
    assert!(policies.for_cube("users").is_none());
}

#[test]
fn row_level_filters_carry_their_values() {
    let schema = schema(indoc! {r#"
        - group: "*"
          row_level:
            filters:
              - member: status
                operator: equals
                values: [completed]
              - or:
                  - member: orders.amount
                    operator: gt
                    values: ["100"]
                  - and:
                      - member: status
                        operator: set
    "#});
    let policies = compile_for(&schema, &["orders"], &[]).unwrap();

    assert_eq!(
        policies.for_cube("orders").unwrap()[0].row_level(),
        &RowLevel::Filtered(vec![
            member_filter("orders.status", "equals", &["completed"]),
            PolicyFilter::Or(vec![
                member_filter("orders.amount", "gt", &["100"]),
                PolicyFilter::And(vec![PolicyFilter::Member {
                    member: "orders.status".to_string(),
                    operator: "set".to_string(),
                    values: None,
                }]),
            ]),
        ])
    );
}

#[test]
fn allow_all_and_missing_row_level_grant_every_row() {
    let schema = schema(indoc! {r#"
        - group: "*"
          row_level:
            allow_all: true
        - group: "*"
          member_level:
            includes: [status]
    "#});
    let policies = compile_for(&schema, &["orders"], &[]).unwrap();

    for policy in policies.for_cube("orders").unwrap() {
        assert_eq!(policy.row_level(), &RowLevel::All);
    }
}

#[test]
fn member_level_and_masking_grant_members() {
    let schema = schema(indoc! {r#"
        - group: "*"
          member_level:
            excludes: [amount]
          member_masking:
            includes: [amount]
        - group: "*"
          member_level:
            includes: [status]
        - group: "*"
    "#});
    let policies = compile_for(&schema, &["orders"], &[]).unwrap();
    let [masking, narrow, open] = policies.for_cube("orders").unwrap() else {
        panic!("expected three policies");
    };

    let masking = masking.member_access();
    assert!(masking.grants_in_full("orders.status"));
    assert!(!masking.grants_in_full("orders.amount"));
    assert!(masking.grants_masked("orders.amount"));
    assert!(masking.grants("orders.amount"));

    let narrow = narrow.member_access();
    assert!(narrow.grants("orders.status"));
    assert!(!narrow.grants("orders.count"));

    assert!(open.member_access().grants_in_full("orders.count"));
}

#[test]
fn filter_without_member_or_nesting_is_rejected() {
    let schema = schema(indoc! {r#"
        - group: "*"
          row_level:
            filters:
              - operator: equals
                values: [x]
    "#});

    let error = schema.create_access_policies().err().unwrap();
    assert!(error.message.contains("needs a member and an operator"));
}
