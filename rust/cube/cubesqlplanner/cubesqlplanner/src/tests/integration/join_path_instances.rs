use crate::test_fixtures::cube_bridge::MockSchema;
use crate::test_fixtures::test_utils::TestContext;
use indoc::indoc;

const SEED: &str = "join_path_instances_tables.sql";

#[tokio::test(flavor = "multi_thread")]
async fn test_two_paths_to_one_cube() {
    let ctx = TestContext::new(MockSchema::from_yaml_file(
        "common/join_path_instances.yaml",
    ))
    .unwrap();
    let query = indoc! {r#"
        measures:
          - orders_view.count
        dimensions:
          - orders_view.name
          - orders.stores.brands.name
        order:
          - id: orders_view.name
          - id: orders.stores.brands.name
        join_path_instances: true
    "#};

    ctx.build_sql(query).unwrap();

    if let Some(result) = ctx.try_execute_pg(query, SEED).await {
        insta::assert_snapshot!(result);
    }
}
