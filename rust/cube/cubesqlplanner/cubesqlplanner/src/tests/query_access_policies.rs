use crate::cube_bridge::base_query_options::FilterValue;
use crate::cube_bridge::security_context::SecurityContext;
use crate::planner::access_policy::{PolicyFilter, QueryAccessPolicies, RowAccess};
use crate::planner::filter::compiler::FilterCompiler;
use crate::test_fixtures::cube_bridge::{MockSchema, MockSecurityContext};
use crate::test_fixtures::test_utils::TestContext;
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
          - name: region
            type: string
            sql: region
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

fn policies(schema: &MockSchema, groups: &[&str]) -> QueryAccessPolicies {
    let security_context: Rc<dyn SecurityContext> = Rc::new(MockSecurityContext);
    let groups = groups.iter().map(|g| g.to_string()).collect::<HashSet<_>>();
    schema
        .create_access_policies()
        .unwrap()
        .compile(["orders"], &security_context, &groups)
        .unwrap()
}

fn equals(member: &str, value: &str) -> PolicyFilter<Option<Vec<FilterValue>>> {
    PolicyFilter::Member {
        member: member.to_string(),
        operator: "equals".to_string(),
        values: Some(vec![FilterValue::Str(value.to_string())]),
    }
}

fn row_access(policies: &QueryAccessPolicies, members: &[&str]) -> RowAccess {
    policies.row_access("orders", members.iter().copied(), false)
}

// Two policies with overlapping members: status and region by the region,
// region and amount by the status.
const OVERLAPPING: &str = indoc! {r#"
    - group: "*"
      member_level:
        includes: [status, region]
      row_level:
        filters:
          - member: region
            operator: equals
            values: ["eu"]
    - group: "*"
      member_level:
        includes: [region, amount]
      row_level:
        filters:
          - member: status
            operator: equals
            values: ["active"]
"#};

#[test]
fn a_member_sees_the_rows_of_every_policy_granting_it() {
    let policies = policies(&schema(OVERLAPPING), &[]);
    assert_eq!(
        row_access(&policies, &["orders.region"]),
        RowAccess::Filtered(PolicyFilter::Or(vec![
            equals("orders.region", "eu"),
            equals("orders.status", "active"),
        ]))
    );
}

#[test]
fn the_query_sees_the_rows_every_member_is_visible_on() {
    let policies = policies(&schema(OVERLAPPING), &[]);
    assert_eq!(
        row_access(&policies, &["orders.status", "orders.region"]),
        RowAccess::Filtered(PolicyFilter::And(vec![
            equals("orders.region", "eu"),
            PolicyFilter::Or(vec![
                equals("orders.region", "eu"),
                equals("orders.status", "active"),
            ]),
        ]))
    );
    assert_eq!(
        row_access(&policies, &["orders.status", "orders.amount"]),
        RowAccess::Filtered(PolicyFilter::And(vec![
            equals("orders.region", "eu"),
            equals("orders.status", "active"),
        ]))
    );
}

#[test]
fn members_granted_by_the_same_policies_constrain_rows_once() {
    let policies = policies(&schema(OVERLAPPING), &[]);
    assert_eq!(
        row_access(
            &policies,
            &["orders.amount", "orders.amount", "orders.amount"]
        ),
        RowAccess::Filtered(equals("orders.status", "active"))
    );
}

#[test]
fn a_read_through_a_view_is_held_to_the_members_read_directly_too() {
    let policies = policies(&schema(OVERLAPPING), &[]);
    assert_eq!(
        policies.row_access("orders", ["orders.amount"], true),
        RowAccess::Filtered(PolicyFilter::And(vec![
            equals("orders.status", "active"),
            PolicyFilter::Or(vec![
                equals("orders.region", "eu"),
                equals("orders.status", "active"),
            ]),
        ]))
    );
    assert_eq!(
        policies.row_access("orders", ["orders.id"], true),
        RowAccess::Denied
    );
}

#[test]
fn a_member_no_policy_grants_denies_the_cube() {
    let policies = policies(&schema(OVERLAPPING), &[]);
    assert_eq!(
        row_access(&policies, &["orders.status", "orders.id"]),
        RowAccess::Denied
    );
}

#[test]
fn a_policy_granting_all_rows_lifts_the_member_constraint() {
    let policies = policies(
        &schema(indoc! {r#"
            - group: manager
              member_level:
                includes: [status]
            - group: "*"
              row_level:
                filters:
                  - member: region
                    operator: equals
                    values: ["eu"]
        "#}),
        &["manager"],
    );
    assert_eq!(
        row_access(&policies, &["orders.status"]),
        RowAccess::Unrestricted
    );
    assert_eq!(
        row_access(&policies, &["orders.status", "orders.amount"]),
        RowAccess::Filtered(equals("orders.region", "eu"))
    );
}

#[test]
fn a_masked_member_is_granted() {
    let policies = policies(
        &schema(indoc! {r#"
            - group: "*"
              member_level:
                includes: [status]
              member_masking:
                includes: [amount]
              row_level:
                filters:
                  - member: region
                    operator: equals
                    values: ["eu"]
        "#}),
        &[],
    );
    assert_eq!(
        row_access(&policies, &["orders.amount"]),
        RowAccess::Filtered(equals("orders.region", "eu"))
    );
}

#[test]
fn a_cube_read_without_members_is_granted_by_every_policy() {
    let policies = policies(&schema(OVERLAPPING), &[]);
    assert_eq!(
        row_access(&policies, &[]),
        RowAccess::Filtered(PolicyFilter::Or(vec![
            equals("orders.region", "eu"),
            equals("orders.status", "active"),
        ]))
    );
}

#[test]
fn a_cube_no_policy_applies_to_is_denied() {
    let policies = policies(
        &schema(indoc! {r#"
            - group: manager
              row_level:
                allow_all: true
        "#}),
        &["analyst"],
    );
    assert_eq!(row_access(&policies, &[]), RowAccess::Denied);
    assert_eq!(row_access(&policies, &["orders.status"]), RowAccess::Denied);
}

#[test]
fn a_cube_without_policies_is_unrestricted() {
    let policies = policies(&schema(OVERLAPPING), &[]);
    assert_eq!(
        policies.row_access("customers", ["customers.id"], false),
        RowAccess::Unrestricted
    );
}

#[test]
fn a_policy_with_several_filters_needs_all_of_them() {
    let policies = policies(
        &schema(indoc! {r#"
            - group: "*"
              row_level:
                filters:
                  - member: region
                    operator: equals
                    values: ["eu"]
                  - or:
                      - member: status
                        operator: equals
                        values: ["active"]
                      - member: amount
                        operator: gt
                        values: ["100"]
        "#}),
        &[],
    );
    let RowAccess::Filtered(filter) = row_access(&policies, &["orders.status"]) else {
        panic!("expected a row filter");
    };
    let context = TestContext::new(schema(OVERLAPPING)).unwrap();
    let mut compiler = context.query_tools().compiler().borrow_mut();
    let mut filter_compiler =
        FilterCompiler::new(&mut compiler, context.query_tools().query_tools().clone());
    let compiled = filter.compile(&mut filter_compiler).unwrap();
    assert_eq!(
        format!("{:?}", compiled),
        indoc! {"
            AND: [
              {orders.region} equals: ['eu'],
              OR: [
                {orders.status} equals: ['active'],
                {orders.amount} gt: ['100']
              ]
            ]"}
    );
}

#[test]
fn a_row_filter_on_a_measure_is_an_error() {
    let context = TestContext::new(schema(OVERLAPPING)).unwrap();
    let mut compiler = context.query_tools().compiler().borrow_mut();
    let mut filter_compiler =
        FilterCompiler::new(&mut compiler, context.query_tools().query_tools().clone());
    let error = PolicyFilter::Member {
        member: "orders.count".to_string(),
        operator: "gt".to_string(),
        values: Some(vec![FilterValue::Str("1".to_string())]),
    }
    .compile(&mut filter_compiler)
    .unwrap_err();
    assert!(error.message.contains("can only reference dimensions"));
}
