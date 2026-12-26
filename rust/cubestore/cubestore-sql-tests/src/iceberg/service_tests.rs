//! Tests that need settings of their own.

use super::lake::Lake;
use super::tests::{create_orders, query, query_error, string, TestResult};
use crate::BasicSqlClient;
use cubestore::config::{Config, ConfigObjImpl};
use cubestore::sql::SqlService;
use datafusion::arrow::array::StringArray;
use pretty_assertions::assert_eq;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

async fn with_service<T: Future<Output = TestResult> + Send>(
    name: &str,
    update_config: impl FnOnce(&mut ConfigObjImpl),
    test: impl FnOnce(Arc<dyn SqlService>) -> T,
) {
    let config = Config::test(name).update_config(|mut c| {
        update_config(&mut c);
        c
    });
    config
        .start_test(|services| test(services.sql_service))
        .await;
}

fn client(service: &Arc<dyn SqlService>) -> BasicSqlClient {
    BasicSqlClient {
        prefix: "in_process",
        service: service.clone(),
    }
}

#[tokio::test]
async fn late_queries_fail() {
    let limit = |c: &mut ConfigObjImpl| {
        c.query_timeout = 1;
        c.iceberg.memory_limit = 8 << 30;
    };
    with_service("iceberg_late_queries", limit, |service| async move {
        let service = client(&service);
        let lake = Lake::connect(&service).await;
        create_orders(&lake).await;
        // Has rows from the start, so a part of them could be taken for the result.
        let numbers = "(SELECT unnest(generate_series(1, 100000)) n FROM lake.db.orders)";
        let sql = format!("SELECT a.n FROM {numbers} a JOIN {numbers} b ON a.n <> b.n");
        let message = query_error(&service, &sql).await;
        assert!(message.contains("timed out"), "{}", message);
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn dropped_results_free_memory() {
    let limit = |c: &mut ConfigObjImpl| c.iceberg.memory_limit = 8 << 20;
    with_service("iceberg_dropped_results", limit, |service| async move {
        let client = client(&service);
        let lake = Lake::connect(&client).await;
        lake.create_table("wide", vec![("text", string())], None)
            .await;
        let text = StringArray::from_iter_values((0..10_000).map(|n| format!("{:0>200}", n)));
        lake.append("wide", vec![Arc::new(text)]).await;
        // Each result takes a quarter of the memory.
        for _ in 0..20 {
            let result = service.exec_query("SELECT text FROM lake.db.wide").await?;
            tokio::time::sleep(Duration::from_millis(50)).await;
            drop(result);
        }
        let sql = "SELECT text FROM lake.db.wide";
        assert_eq!(query(&client, sql).await.len(), 10_000);
        Ok(())
    })
    .await;
}
