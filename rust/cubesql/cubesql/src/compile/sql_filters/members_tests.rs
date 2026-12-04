//! `/v1/sql-members` over a model of two views and a cube.

use super::*;
use crate::{
    compile::{
        test::{get_test_session, get_test_tenant_ctx_with_meta},
        DatabaseProtocol,
    },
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

async fn members(sql: &str) -> Result<Vec<Value>, CubeError> {
    let meta = meta();
    let session = get_test_session(DatabaseProtocol::PostgreSQL, meta.clone()).await;
    let scans = get_sql_members(sql, meta, session).await?;
    Ok(scans
        .into_iter()
        .map(|scan| serde_json::to_value(scan).unwrap())
        .collect())
}

#[tokio::test]
async fn explore_sql_members() {
    let cases = [
        "SELECT channel, MEASURE(total) FROM orders_view GROUP BY 1",
        "SELECT o.channel, o.revenue, m.spend FROM (SELECT channel, MEASURE(total) AS revenue FROM orders_view GROUP BY 1) o JOIN (SELECT channel, MEASURE(spend) AS spend FROM marketing_view GROUP BY 1) m ON o.channel = m.channel",
        "SELECT DATE_TRUNC('quarter', created_at) AS q, MEASURE(total) FROM orders_view WHERE channel IN (SELECT channel FROM marketing_view WHERE spend > 100 GROUP BY 1) GROUP BY 1",
        "SELECT channel FROM orders_view GROUP BY 1 UNION ALL SELECT channel FROM marketing_view GROUP BY 1 UNION ALL SELECT channel FROM legacy_orders GROUP BY 1",
        "WITH c AS (SELECT channel, MEASURE(total) AS t FROM orders_view WHERE status = 'done' GROUP BY 1) SELECT channel, t * 2 FROM c",
        "SELECT DATE_TRUNC('quarter', created_at), COUNT(*) FROM orders_view WHERE created_at >= '2024-01-01' AND status LIKE '%paid%' GROUP BY 1",
        "SELECT channel, SUM(amount) FROM orders_view WHERE big_orders GROUP BY 1",
        "SELECT channel, MEASURE(total) FROM orders_view WHERE big_orders AND (status = 'a' OR status IS NULL) GROUP BY 1",
        "SELECT channel, LOWER(status) AS s, MEASURE(total) FROM orders_view WHERE amount BETWEEN 1 AND 5 AND LENGTH(status) > 2 GROUP BY 1, 2",
        "SELECT channel, (SELECT MAX(spend) FROM (SELECT channel, MEASURE(spend) AS spend FROM marketing_view GROUP BY 1) t) AS m FROM orders_view GROUP BY 1",
        "SELECT * FROM orders_view",
        "SELECT channel FROM (SELECT * FROM orders_view) t GROUP BY 1",
    ];
    for sql in cases {
        let meta = meta();
        let session = get_test_session(DatabaseProtocol::PostgreSQL, meta.clone()).await;
        let plan = plan_select(sql, meta.clone(), session, "Failed", true).await;
        match plan {
            Ok(plan) => {
                let lp = plan.try_as_logical_plan().unwrap();
                println!("=== {}\n{:#?}", sql, lp);
                println!(
                    "--> {}",
                    serde_json::to_string_pretty(&extract_members_from_plan(lp, &meta).unwrap())
                        .unwrap()
                );
            }
            Err(e) => println!("=== {}\nERROR {}", sql, e),
        }
    }
}
