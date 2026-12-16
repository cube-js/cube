use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::TestContext;
use indoc::indoc;

fn create_context() -> TestContext {
    let schema =
        MockSchema::from_yaml_file("common/sub_query_filters.yaml").only_pre_aggregations(&[]);
    TestContext::new(schema).unwrap()
}

// Everything the sub-query named `alias` selects from, up to its alias
fn sub_query_sql<'a>(sql: &'a str, alias: &str) -> &'a str {
    let end = sql
        .find(&format!(") AS \"{alias}\""))
        .unwrap_or_else(|| panic!("no sub-query {alias} in {sql}"));
    let mut depth = 0;
    for (i, c) in sql[..=end].char_indices().rev() {
        match c {
            ')' => depth += 1,
            '(' => {
                depth -= 1;
                if depth == 0 {
                    return &sql[i..end];
                }
            }
            _ => {}
        }
    }
    panic!("unbalanced sub-query {alias} in {sql}")
}

// Without order 1 Alice spends 50, not 130: the filter applies though the
// dimension doesn't propagate filters and the query has none
#[test]
fn test_sub_query_filter_applies_without_propagation() {
    let ctx = create_context();

    let query = indoc! {r#"
        measures:
          - Customers.count
        dimensions:
          - Customers.totalSpend
          - Customers.name
        order:
          - id: Customers.name
        subQueryFilters:
          - dimension: Customers.totalSpend
            filter:
              member: CustomerOrders.id
              operator: notEquals
              values:
                - "1"
    "#};

    let sql = ctx.build_sql(query).unwrap();
    assert!(
        sub_query_sql(&sql, "Customers_totalSpend_subquery").contains("<>"),
        "{sql}"
    );
}

// The filter belongs to one dimension: the other sub-query over the same
// measure keeps every row (50 next to 130 for Alice)
#[test]
fn test_sub_query_filter_applies_to_its_dimension_only() {
    let ctx = create_context();

    let query = indoc! {r#"
        measures:
          - Customers.count
        dimensions:
          - Customers.totalSpend
          - Customers.totalSpendPropagated
          - Customers.name
        order:
          - id: Customers.name
        subQueryFilters:
          - dimension: Customers.totalSpend
            filter:
              member: CustomerOrders.id
              operator: notEquals
              values:
                - "1"
    "#};

    let sql = ctx.build_sql(query).unwrap();
    assert!(
        sub_query_sql(&sql, "Customers_totalSpend_subquery").contains("<>"),
        "{sql}"
    );
    assert!(
        !sub_query_sql(&sql, "Customers_totalSpendPropagated_subquery").contains("<>"),
        "{sql}"
    );
}

// The rollup stores the dimension computed over every row
#[test]
fn test_rollup_does_not_serve_filtered_sub_query_dimension() {
    let ctx =
        TestContext::new(MockSchema::from_yaml_file("common/sub_query_filters.yaml")).unwrap();

    let plain = indoc! {r#"
        measures:
          - Customers.count
        dimensions:
          - Customers.totalSpend
          - Customers.name
    "#};
    let (_, usages) = ctx.build_sql_with_used_pre_aggregations(plain).unwrap();
    assert_eq!(usages.len(), 1);

    let filtered = format!(
        "{plain}{}",
        indoc! {r#"
            subQueryFilters:
              - dimension: Customers.totalSpend
                filter:
                  member: CustomerOrders.id
                  operator: notEquals
                  values:
                    - "1"
        "#}
    );
    let (sql, usages) = ctx.build_sql_with_used_pre_aggregations(&filtered).unwrap();
    assert!(usages.is_empty(), "{sql}");
    assert!(
        sub_query_sql(&sql, "Customers_totalSpend_subquery").contains("<>"),
        "{sql}"
    );
}

// The sub-query computes the dimension unmasked, so the query must not read
// a masked one from it, in the projection or in a filter
#[test]
fn test_masked_sub_query_dimension_renders_mask() {
    let ctx = create_context();

    let query = indoc! {r#"
        measures:
          - Customers.count
        dimensions:
          - Customers.totalSpend
          - Customers.name
        filters:
          - dimension: Customers.totalSpend
            operator: notSet
        order:
          - id: Customers.name
        maskedMembers:
          - member: Customers.totalSpend
    "#};

    let sql = ctx.build_sql(query).unwrap();
    assert!(!sql.contains("customer_orders"), "{sql}");
    assert!(sql.contains(r#"(NULL) "customers__total_spend""#), "{sql}");
    assert!(sql.contains("WHERE ((NULL) IS NULL)"), "{sql}");
}

// A mask filter reads the dimension unmasked, so the sub-query is joined for
// it even when the dimension itself is masked
#[test]
fn test_mask_filter_joins_masked_sub_query_dimension() {
    let ctx = create_context();

    let query = indoc! {r#"
        dimensions:
          - Customers.name
        order:
          - id: Customers.name
        maskedMembers:
          - member: Customers.name
            filter:
              member: Customers.totalSpend
              operator: gt
              values:
                - "100"
          - member: Customers.totalSpend
    "#};

    let sql = ctx.build_sql(query).unwrap();
    assert!(sql.contains("CASE WHEN"), "{sql}");
    assert!(
        sub_query_sql(&sql, "Customers_totalSpend_subquery").contains("customer_orders"),
        "{sql}"
    );
}
