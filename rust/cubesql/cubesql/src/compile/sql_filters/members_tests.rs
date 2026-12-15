//! `/v1/sql-members` over a model of two views and a cube.

use super::*;
use crate::{
    compile::{
        test::{get_test_tenant_ctx_with_meta, TestContext},
        DatabaseProtocol,
    },
    config::ConfigObjImpl,
    transport::{CubeMeta, CubeMetaDimension, CubeMetaMeasure, CubeMetaSegment},
};
use cubeclient::models::V1CubeMetaType;
use serde_json::{json, Value};

fn dimension(name: &str, r#type: &str) -> CubeMetaDimension {
    CubeMetaDimension {
        name: name.to_string(),
        r#type: r#type.to_string(),
        ..CubeMetaDimension::default()
    }
}

fn measure(name: &str, agg_type: &str) -> CubeMetaMeasure {
    CubeMetaMeasure {
        name: name.to_string(),
        r#type: "number".to_string(),
        agg_type: Some(agg_type.to_string()),
        ..CubeMetaMeasure::default()
    }
}

fn segment(name: &str) -> CubeMetaSegment {
    CubeMetaSegment {
        name: name.to_string(),
        title: name.to_string(),
        short_title: name.to_string(),
        ..CubeMetaSegment::default()
    }
}

fn cube(
    name: &str,
    r#type: V1CubeMetaType,
    dimensions: Vec<CubeMetaDimension>,
    measures: Vec<CubeMetaMeasure>,
    segments: Vec<CubeMetaSegment>,
) -> CubeMeta {
    CubeMeta {
        name: name.to_string(),
        description: None,
        title: None,
        r#type,
        dimensions,
        measures,
        segments,
        joins: None,
        folders: None,
        nested_folders: None,
        hierarchies: None,
        meta: None,
    }
}

/// `orders_view` and `marketing_view` both have a `channel`; `legacy_orders`
/// is a cube queried directly.
fn meta() -> Arc<MetaContext> {
    get_test_tenant_ctx_with_meta(vec![
        cube(
            "orders_view",
            V1CubeMetaType::View,
            vec![
                dimension("orders_view.channel", "string"),
                dimension("orders_view.status", "string"),
                dimension("orders_view.amount", "number"),
                dimension("orders_view.created_at", "time"),
            ],
            vec![
                measure("orders_view.total", "sum"),
                measure("orders_view.count", "count"),
            ],
            vec![segment("orders_view.big_orders")],
        ),
        cube(
            "marketing_view",
            V1CubeMetaType::View,
            vec![
                dimension("marketing_view.channel", "string"),
                dimension("marketing_view.spent_at", "time"),
            ],
            vec![measure("marketing_view.spend", "sum")],
            vec![],
        ),
        cube(
            "legacy_orders",
            V1CubeMetaType::Cube,
            vec![
                dimension("legacy_orders.channel", "string"),
                dimension("legacy_orders.created_at", "time"),
            ],
            vec![measure("legacy_orders.total", "sum")],
            vec![],
        ),
    ])
}

/// Plans the query on a context that records what Cube is asked, and
/// returns the scans and whether Cube was asked for any SQL.
async fn members_and_sql_calls(sql: &str) -> Result<(Vec<Value>, usize), CubeError> {
    let meta = meta();
    let context = TestContext::with_config_and_meta(
        DatabaseProtocol::PostgreSQL,
        Arc::new(ConfigObjImpl::default()),
        meta.clone(),
    )
    .await;
    let scans = get_sql_members(sql, meta, context.session().clone()).await?;
    let scans = scans
        .into_iter()
        .map(|scan| serde_json::to_value(scan).unwrap())
        .collect();
    Ok((scans, context.sql_calls().await.len()))
}

async fn members(sql: &str) -> Vec<Value> {
    members_and_sql_calls(sql)
        .await
        .unwrap_or_else(|e| panic!("{}: {}", sql, e))
        .0
}

/// A scan as the API reports it.
fn scan(
    measures: &[&str],
    dimensions: &[&str],
    time_dimensions: Value,
    segments: &[&str],
    filters: Value,
) -> Value {
    json!({
        "measures": measures,
        "dimensions": dimensions,
        "timeDimensions": time_dimensions,
        "segments": segments,
        "filters": filters,
    })
}

#[tokio::test]
async fn test_sql_members_single_scan() {
    assert_eq!(
        members("SELECT channel, MEASURE(total) FROM orders_view GROUP BY 1").await,
        vec![scan(
            &["orders_view.total"],
            &["orders_view.channel"],
            json!([]),
            &[],
            json!([])
        )]
    );
}

/// Two views with a member of the same name stay apart, one scan each
#[tokio::test]
async fn test_sql_members_views_joined_through_subqueries() {
    let (scans, sql_calls) = members_and_sql_calls(
        "SELECT o.channel, o.revenue / m.spend AS roas \
         FROM (SELECT channel, MEASURE(total) AS revenue FROM orders_view GROUP BY 1) o \
         JOIN (SELECT channel, MEASURE(spend) AS spend FROM marketing_view GROUP BY 1) m \
         ON o.channel = m.channel",
    )
    .await
    .unwrap();
    assert_eq!(
        scans,
        vec![
            scan(
                &["orders_view.total"],
                &["orders_view.channel"],
                json!([]),
                &[],
                json!([])
            ),
            scan(
                &["marketing_view.spend"],
                &["marketing_view.channel"],
                json!([]),
                &[],
                json!([])
            ),
        ]
    );
    // Planned to describe the result only: no pushed-down SQL is generated
    assert_eq!(sql_calls, 0);
}

#[tokio::test]
async fn test_sql_members_union_of_views_and_a_cube() {
    assert_eq!(
        members(
            "SELECT channel FROM orders_view GROUP BY 1 \
             UNION ALL SELECT channel FROM marketing_view GROUP BY 1 \
             UNION ALL SELECT channel FROM legacy_orders GROUP BY 1"
        )
        .await,
        vec![
            scan(&[], &["orders_view.channel"], json!([]), &[], json!([])),
            scan(&[], &["marketing_view.channel"], json!([]), &[], json!([])),
            scan(&[], &["legacy_orders.channel"], json!([]), &[], json!([])),
        ]
    );
}

#[tokio::test]
async fn test_sql_members_cte() {
    assert_eq!(
        members(
            "WITH c AS (SELECT channel, MEASURE(total) AS t FROM orders_view \
             WHERE status = 'done' GROUP BY 1) \
             SELECT channel, t * 2 FROM c"
        )
        .await,
        vec![scan(
            &["orders_view.total"],
            &["orders_view.channel"],
            json!([]),
            &[],
            json!([{"member": "orders_view.status", "operator": "equals", "values": ["done"]}])
        )]
    );
}

/// A CTE joined to a subquery; the CTE's grain stays on its time dimension
#[tokio::test]
async fn test_sql_members_cte_joined_to_subquery() {
    assert_eq!(
        members(
            "WITH o AS (SELECT channel, DATE_TRUNC('month', created_at) AS m, \
             MEASURE(total) AS t FROM orders_view GROUP BY 1, 2) \
             SELECT o.channel, SUM(o.t) FROM o \
             JOIN (SELECT channel FROM marketing_view GROUP BY 1) mk ON o.channel = mk.channel \
             GROUP BY 1"
        )
        .await,
        vec![
            scan(
                &["orders_view.total"],
                &["orders_view.channel"],
                json!([{"dimension": "orders_view.created_at", "granularity": "month"}]),
                &[],
                json!([])
            ),
            scan(&[], &["marketing_view.channel"], json!([]), &[], json!([])),
        ]
    );
}

/// The subquery of an `IN` is a scan of its own; the condition on the outer
/// member has no filter to state it
#[tokio::test]
async fn test_sql_members_in_subquery_and_grain() {
    assert_eq!(
        members(
            "SELECT DATE_TRUNC('quarter', created_at) AS q, MEASURE(total) FROM orders_view \
             WHERE channel IN (SELECT channel FROM marketing_view WHERE spend > 100 GROUP BY 1) \
             GROUP BY 1"
        )
        .await,
        vec![
            scan(
                &["orders_view.total"],
                &["orders_view.channel"],
                json!([{"dimension": "orders_view.created_at", "granularity": "quarter"}]),
                &[],
                json!([{"member": "orders_view.channel"}])
            ),
            scan(
                &[],
                &["marketing_view.channel"],
                json!([]),
                &[],
                json!([{"member": "marketing_view.spend", "operator": "gt", "values": ["100"]}])
            ),
        ]
    );
}

/// `COUNT(*)` is the cube's count measure and reads no other member
#[tokio::test]
async fn test_sql_members_count_rows() {
    assert_eq!(
        members("SELECT LOWER(status), COUNT(*) FROM orders_view GROUP BY 1").await,
        vec![scan(
            &["orders_view.count"],
            &["orders_view.status"],
            json!([]),
            &[],
            json!([])
        )]
    );
}

/// A dimension aggregated in SQL is read as a dimension; a segment in `WHERE`
/// is a segment, not a filter
#[tokio::test]
async fn test_sql_members_segment_and_aggregated_dimension() {
    assert_eq!(
        members("SELECT channel, SUM(amount) FROM orders_view WHERE big_orders GROUP BY 1").await,
        vec![scan(
            &[],
            &["orders_view.channel", "orders_view.amount"],
            json!([]),
            &["orders_view.big_orders"],
            json!([])
        )]
    );
}

#[tokio::test]
async fn test_sql_members_conditions() {
    let cases = vec![
        (
            "SELECT channel, MEASURE(total) FROM orders_view \
             WHERE big_orders AND (status = 'a' OR status IS NULL) GROUP BY 1",
            json!([{"or": [
                {"member": "orders_view.status", "operator": "equals", "values": ["a"]},
                {"member": "orders_view.status", "operator": "notSet"},
            ]}]),
        ),
        (
            "SELECT DATE_TRUNC('quarter', created_at), COUNT(*) FROM orders_view \
             WHERE created_at >= '2024-01-01' AND status LIKE '%paid%' GROUP BY 1",
            json!([
                {"member": "orders_view.created_at", "operator": "afterOrOnDate", "values": ["2024-01-01"]},
                {"member": "orders_view.status", "operator": "contains", "values": ["paid"]},
            ]),
        ),
        (
            "SELECT channel, MEASURE(total) FROM orders_view WHERE amount BETWEEN 1 AND 5 GROUP BY 1",
            json!([
                {"member": "orders_view.amount", "operator": "gte", "values": ["1"]},
                {"member": "orders_view.amount", "operator": "lte", "values": ["5"]},
            ]),
        ),
        // A pattern with `_`, or a function over the member, has no filter to
        // state it, so the member stands alone
        (
            "SELECT LOWER(channel) AS c, MEASURE(total) FROM orders_view \
             WHERE status LIKE 'a_b' GROUP BY 1",
            json!([{"member": "orders_view.status"}]),
        ),
        (
            "SELECT channel, MEASURE(total) FROM orders_view WHERE LOWER(status) = 'x' GROUP BY 1",
            json!([{"member": "orders_view.status"}]),
        ),
        // The aggregate of a dimension is a value of its own, not the dimension
        (
            "SELECT channel, COUNT(DISTINCT status) FROM orders_view \
             GROUP BY 1 HAVING COUNT(DISTINCT status) > 5",
            json!([{"member": "orders_view.status"}]),
        ),
        // `HAVING` stands over the select that aggregates the measure
        (
            "SELECT LOWER(channel) AS c, MEASURE(total) FROM orders_view \
             GROUP BY 1 HAVING MEASURE(total) > 10",
            json!([{"member": "orders_view.total", "operator": "gt", "values": ["10"]}]),
        ),
    ];
    for (sql, filters) in cases {
        let scans = members(sql).await;
        assert_eq!(scans.len(), 1, "{}: {:?}", sql, scans);
        assert_eq!(scans[0]["filters"], filters, "{}: {:?}", sql, scans);
    }
}

/// A date range on a time dimension is the range of its time dimension entry
#[tokio::test]
async fn test_sql_members_date_range() {
    assert_eq!(
        members(
            "SELECT LOWER(channel), MEASURE(total) FROM orders_view \
             WHERE created_at BETWEEN '2024-01-01' AND '2024-03-31' GROUP BY 1"
        )
        .await,
        vec![scan(
            &["orders_view.total"],
            &["orders_view.channel"],
            json!([{"dimension": "orders_view.created_at", "dateRange": ["2024-01-01", "2024-03-31"]}]),
            &[],
            json!([])
        )]
    );
}

/// A grain the engine applies over what a subquery reads joins the time
/// dimension the subquery reads as is
#[tokio::test]
async fn test_sql_members_grain_over_a_subquery() {
    assert_eq!(
        members(
            "SELECT DATE_TRUNC('month', t.created_at), SUM(t.total) FROM \
             (SELECT created_at, MEASURE(total) AS total FROM orders_view GROUP BY 1) t \
             WHERE t.total > 5 GROUP BY 1"
        )
        .await,
        vec![scan(
            &["orders_view.total"],
            &[],
            json!([
                {"dimension": "orders_view.created_at"},
                {"dimension": "orders_view.created_at", "granularity": "month"},
            ]),
            &[],
            json!([{"member": "orders_view.total", "operator": "gt", "values": ["5"]}])
        )]
    );
}

/// A condition on the joined side of a join stands on that side's scan
#[tokio::test]
async fn test_sql_members_condition_on_joined_side() {
    let scans = members(
        "SELECT o.channel, o.revenue, m.spend \
         FROM (SELECT channel, MEASURE(total) AS revenue FROM orders_view GROUP BY 1) o \
         JOIN (SELECT channel, MEASURE(spend) AS spend FROM marketing_view GROUP BY 1) m \
         ON o.channel = m.channel \
         WHERE LOWER(m.channel) = 'x'",
    )
    .await;
    assert_eq!(scans.len(), 2, "{:?}", scans);
    assert_eq!(scans[0]["filters"], json!([]), "{:?}", scans);
    assert_eq!(
        scans[1]["filters"],
        json!([{"member": "marketing_view.channel"}]),
        "{:?}",
        scans
    );
}

/// A member the query only sorts by is read
#[tokio::test]
async fn test_sql_members_order_only_member() {
    assert_eq!(
        members(
            "SELECT channel, MEASURE(total) FROM orders_view GROUP BY 1 ORDER BY MEASURE(count) DESC"
        )
        .await,
        vec![scan(
            &["orders_view.total", "orders_view.count"],
            &["orders_view.channel"],
            json!([]),
            &[],
            json!([])
        )]
    );
}

/// A segment that is not a condition of its own is not applied
#[tokio::test]
async fn test_sql_members_negated_segment() {
    let scans = members(
        "SELECT channel, MEASURE(total) FROM orders_view \
         WHERE NOT big_orders OR channel = 'a' GROUP BY 1",
    )
    .await;
    assert_eq!(scans.len(), 1, "{:?}", scans);
    assert_eq!(scans[0]["segments"], json!([]), "{:?}", scans);
    let filters = scans[0]["filters"].as_array().unwrap();
    assert!(
        filters.contains(&json!({"member": "orders_view.big_orders"})),
        "{:?}",
        scans
    );
}

/// A range written as two bounds reads back in the form it was written in
#[tokio::test]
async fn test_sql_members_date_range_from_bounds() {
    let scans = members(
        "SELECT channel, MEASURE(total) FROM orders_view \
         WHERE created_at >= '2024-01-01' AND created_at < '2024-02-01' GROUP BY 1",
    )
    .await;
    assert_eq!(scans.len(), 1, "{:?}", scans);
    assert_eq!(
        scans[0]["timeDimensions"],
        json!([{"dimension": "orders_view.created_at", "dateRange": ["2024-01-01", "2024-01-31"]}]),
        "{:?}",
        scans
    );
}

#[tokio::test]
async fn test_sql_members_select_star_reads_every_member() {
    assert_eq!(
        members("SELECT * FROM orders_view").await,
        vec![scan(
            &["orders_view.total", "orders_view.count"],
            &[
                "orders_view.channel",
                "orders_view.status",
                "orders_view.amount"
            ],
            json!([{"dimension": "orders_view.created_at"}]),
            &[],
            json!([])
        )]
    );
}

#[tokio::test]
async fn test_sql_members_errors() {
    for (sql, message) in [
        ("SELECT chanel FROM orders_view", "Failed to plan the query"),
        (
            "SELECT channel FROM no_such_view",
            "Failed to plan the query",
        ),
        ("SET ROLE foo", "Only SELECT queries are supported"),
        ("SELECT 1; SELECT 2", "Only SELECT queries are supported"),
    ] {
        let error = members_and_sql_calls(sql).await.unwrap_err();
        assert!(
            matches!(error.cause, crate::CubeErrorCauseType::User(_)),
            "{}: {:?}",
            sql,
            error
        );
        assert!(
            error.message.contains(message),
            "{}: {}",
            sql,
            error.message
        );
    }
}

/// A query on no cube reads nothing
#[tokio::test]
async fn test_sql_members_no_scan() {
    assert_eq!(members("SELECT 1").await, Vec::<Value>::new());
}
