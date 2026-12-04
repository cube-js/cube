use crate::cube_bridge::base_query_options::{FilterItem, FilterValue};
use crate::cube_bridge::member_expression::MemberExpressionExpressionDef;
use crate::cube_bridge::member_sql::MemberSql;
use crate::cube_bridge::options_member::OptionsMember;
use crate::planner::params_allocator::PLACEHOLDER_DOLLAR;
use crate::test_fixtures::cube_bridge::{
    members_from_strings, MockBaseQueryOptions, MockMemberExpressionDefinition, MockMemberSql,
    MockSchema,
};
use crate::test_fixtures::test_utils::TestContext;
use indoc::indoc;
use std::rc::Rc;

/// The cube SQL reads a security context value, so the query carries a param
/// allocated on the JS side (`$0$`) next to the one the planner allocates for
/// the filter (`$_0_$`).
fn schema() -> MockSchema {
    MockSchema::from_yaml(indoc! {"
        cubes:
            - name: orders
              sql: \"SELECT * FROM orders WHERE tenant_id = {SECURITY_VALUE:acme}\"
              dimensions:
                  - name: id
                    type: number
                    sql: id
                    primary_key: true
                  - name: status
                    type: string
                    sql: status
              measures:
                  - name: count
                    type: count
    "})
    .unwrap()
}

fn measure_expression(name: &str) -> OptionsMember {
    let member_sql: Rc<dyn MemberSql> = Rc::new(MockMemberSql::new("COUNT(*)").unwrap());
    let expr = MockMemberExpressionDefinition::builder()
        .expression_name(Some(name.to_string()))
        .name(Some(name.to_string()))
        .cube_name(Some("orders".to_string()))
        .expression(MemberExpressionExpressionDef::Sql(member_sql))
        .build();
    OptionsMember::MemberExpression(Rc::new(expr))
}

fn build(ctx: &TestContext, alias: &str, annotated: bool) -> (String, Vec<FilterValue>) {
    let filter = FilterItem {
        member: None,
        dimension: Some("orders.status".to_string()),
        operator: Some("equals".to_string()),
        values: Some(vec![FilterValue::Str("shipped".to_string())]),
        or: None,
        and: None,
    };
    let options = Rc::new(
        MockBaseQueryOptions::builder()
            .cube_evaluator(ctx.query_tools().cube_evaluator().clone())
            .base_tools(ctx.query_tools().base_tools().clone())
            .join_graph(ctx.query_tools().join_graph().clone())
            .security_context(ctx.security_context().clone())
            .measures(Some(vec![measure_expression(alias)]))
            .dimensions(Some(members_from_strings(vec!["orders.status"])))
            .filters(Some(vec![filter]))
            .export_annotated_sql(annotated)
            .build(),
    );
    ctx.build_sql_and_params_from_options(options)
        .unwrap_or_else(|e| panic!("alias {}: {}", alias, e))
}

// `$_0_$` is the planner's own placeholder, `$0$` the one of the JS allocator;
// `$_9_$` and `$9$` name params that do not exist.
const ALIASES: [&str; 6] = ["cap$_0_$", "$_0_$", "cap$0$", "$0$", "$_9_$", "$9$"];

fn expected_params() -> Vec<FilterValue> {
    vec![
        FilterValue::Str("acme".to_string()),
        FilterValue::Str("shipped".to_string()),
    ]
}

#[test]
fn marker_in_alias_is_not_a_param_on_positional_dialects() {
    for alias in ALIASES {
        let ctx = TestContext::new_with_positional_params(schema()).unwrap();

        let (sql, params) = build(&ctx, alias, false);

        assert!(
            sql.contains(&format!("\"{}\"", alias)),
            "alias {} must reach the SQL as written: {}",
            alias,
            sql
        );
        assert_eq!(sql.matches('?').count(), 2, "alias {}: {}", alias, sql);
        assert_eq!(params, expected_params(), "alias {}: {}", alias, sql);
    }
}

#[test]
fn marker_in_alias_is_not_a_param_on_indexed_dialects() {
    for alias in ALIASES {
        let ctx = TestContext::new(schema()).unwrap();

        let (sql, params) = build(&ctx, alias, false);

        assert!(
            sql.contains(&format!("\"{}\"", alias)),
            "alias {} must reach the SQL as written: {}",
            alias,
            sql
        );
        // Apart from the alias, the SQL holds `$1` and `$2` once each.
        let without_alias = sql.replace(&format!("\"{}\"", alias), "");
        assert_eq!(
            without_alias.matches('$').count(),
            2,
            "alias {}: {}",
            alias,
            sql
        );
        assert_eq!(without_alias.matches("$1").count(), 1, "sql: {}", sql);
        assert_eq!(without_alias.matches("$2").count(), 1, "sql: {}", sql);
        assert_eq!(params, expected_params(), "alias {}: {}", alias, sql);
    }
}

/// cubesql resolves `$N$` over the whole annotated SQL, so the alias must not
/// carry a `$` there: it gets it back from cubesql.
#[test]
fn marker_in_alias_stays_protected_in_annotated_sql() {
    for alias in ALIASES {
        let ctx = TestContext::new_with_positional_params(schema()).unwrap();

        let (sql, params) = build(&ctx, alias, true);

        assert!(
            sql.contains(&format!("\"{}\"", alias.replace('$', PLACEHOLDER_DOLLAR))),
            "alias {}: {}",
            alias,
            sql
        );
        assert_eq!(sql.matches('$').count(), 4, "alias {}: {}", alias, sql);
        assert_eq!(sql.matches("$0$").count(), 1, "alias {}: {}", alias, sql);
        assert_eq!(sql.matches("$1$").count(), 1, "alias {}: {}", alias, sql);
        assert_eq!(params, expected_params(), "alias {}: {}", alias, sql);
    }
}
