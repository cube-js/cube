use super::lake::Lake;
use crate::rows::{rows, NULL};
use crate::tests::to_rows;
use crate::SqlClient;
use cubestore::metastore::{Column, ColumnType};
use cubestore::sql::{InlineTable, SqlQueryContext};
use cubestore::store::DataFrame;
use cubestore::table::{Row, TableValue};
use cubestore::CubeError;
use datafusion::arrow::array::{
    ArrayRef, Date32Array, Decimal128Array, FixedSizeBinaryArray, Float64Array, Int64Array,
    ListArray, StringArray, TimestampMicrosecondArray,
};
use datafusion::arrow::datatypes::Int32Type;
use datafusion::parquet::file::properties::WriterProperties;
use iceberg::spec::{ListType, NestedField, PrimitiveType, Transform, Type};
use iceberg::NamespaceIdent;
use pretty_assertions::assert_eq;
use std::sync::Arc;

type TestResult = Result<(), CubeError>;

fn long() -> Type {
    Type::Primitive(PrimitiveType::Long)
}

fn string() -> Type {
    Type::Primitive(PrimitiveType::String)
}

fn longs(values: impl IntoIterator<Item = i64>) -> ArrayRef {
    Arc::new(Int64Array::from_iter_values(values))
}

fn strings(values: &[&str]) -> ArrayRef {
    Arc::new(StringArray::from(values.to_vec()))
}

async fn query(service: &dyn SqlClient, sql: &str) -> Vec<Vec<TableValue>> {
    match service.exec_query(sql).await {
        Ok(result) => to_rows(&result),
        Err(e) => panic!("{}\n{}", sql, e),
    }
}

async fn query_error(service: &dyn SqlClient, sql: &str) -> String {
    match service.exec_query(sql).await {
        Ok(_) => panic!("Expected an error from {}", sql),
        Err(e) => e.message,
    }
}

async fn plan(service: &dyn SqlClient, sql: &str) -> String {
    let rows = query(service, &format!("EXPLAIN ANALYZE {}", sql)).await;
    match rows[0].last() {
        Some(TableValue::String(plan)) => plan.clone(),
        x => panic!("Expected a plan, got {:?}", x),
    }
}

/// `orders(id, city, amount)`, partitioned by city.
async fn create_orders(lake: &Lake) {
    lake.create_table(
        "orders",
        vec![("id", long()), ("city", string()), ("amount", long())],
        Some(("city", Transform::Identity)),
    )
    .await;
    lake.append(
        "orders",
        vec![
            longs([1, 2, 3, 4]),
            strings(&["Paris", "Paris", "Oslo", "Rome"]),
            longs([10, 20, 30, 40]),
        ],
    )
    .await;
}

pub async fn iceberg_select(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    create_orders(&lake).await;
    lake.append("orders", vec![longs([5]), strings(&["Oslo"]), longs([50])])
        .await;

    assert_eq!(
        query(service, "SELECT city, sum(amount) total, count(*) FROM lake.db.orders WHERE id > 1 GROUP BY city ORDER BY total DESC").await,
        rows(&[("Oslo", 80, 2), ("Rome", 40, 1), ("Paris", 20, 1)])
    );
    assert_eq!(
        query(service, "SELECT count(*) FROM lake.db.orders").await,
        rows(&[5])
    );
    assert_eq!(
        query(
            service,
            "SELECT id, amount FROM lake.db.orders ORDER BY id DESC LIMIT 2"
        )
        .await,
        rows(&[(5, 50), (4, 40)])
    );
    // No rows still have columns.
    let empty = service
        .exec_query("SELECT id, city FROM lake.db.orders WHERE id > 100")
        .await?;
    assert_eq!(empty.get_rows().len(), 0);
    assert_eq!(empty.get_columns().len(), 2);
    Ok(())
}

pub async fn iceberg_joins(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    create_orders(&lake).await;
    lake.create_table(
        "cities",
        vec![("name", string()), ("country", string())],
        None,
    )
    .await;
    lake.append(
        "cities",
        vec![strings(&["Paris", "Oslo"]), strings(&["France", "Norway"])],
    )
    .await;

    assert_eq!(
        query(service, "SELECT c.country, sum(o.amount) FROM lake.db.orders o LEFT JOIN lake.db.cities c ON o.city = c.name GROUP BY 1 ORDER BY 2").await,
        vec![
            rows(&[("France", 30)]).remove(0),
            rows(&[("Norway", 30)]).remove(0),
            rows(&[(NULL, 40)]).remove(0),
        ]
    );
    assert_eq!(
        query(service, "WITH big AS (SELECT * FROM lake.db.orders WHERE amount >= 30) SELECT count(*) FROM lake.db.orders o JOIN big ON o.city = big.city WHERE o.id IN (SELECT id FROM lake.db.orders WHERE city <> 'Rome')").await,
        rows(&[1])
    );

    // Inline tables come with the request, as Cube sends them.
    let inline = InlineTable::new(
        1000,
        "targets".to_string(),
        Arc::new(DataFrame::new(
            vec![
                Column::new("city".to_string(), ColumnType::String, 0),
                Column::new("goal".to_string(), ColumnType::Int, 1),
            ],
            vec![Row::new(vec![
                TableValue::String("Oslo".to_string()),
                TableValue::Int(25),
            ])],
        )),
    );
    let result = service
        .exec_query_with_context(
            SqlQueryContext::default().with_inline_tables(&vec![inline]),
            "SELECT o.id FROM lake.db.orders o JOIN targets t ON o.city = t.city AND o.amount > t.goal",
        )
        .await?;
    assert_eq!(to_rows(&result), rows(&[3]));
    Ok(())
}

pub async fn iceberg_deletes(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    lake.create_table("events", vec![("id", long()), ("kind", string())], None)
        .await;
    let files = lake
        .append(
            "events",
            vec![longs(0..6), strings(&["a", "b", "c", "a", "b", "c"])],
        )
        .await;
    let ids = "SELECT id FROM lake.db.events ORDER BY id";
    let count = "SELECT count(*) FROM lake.db.events";

    lake.delete_positions("events", &files[0], vec![0, 5]).await;
    assert_eq!(query(service, ids).await, rows(&[1, 2, 3, 4]));
    assert_eq!(query(service, count).await, rows(&[4]));

    lake.delete_equal("events", 2, strings(&["b"])).await;
    assert_eq!(query(service, ids).await, rows(&[2, 3]));
    assert_eq!(query(service, count).await, rows(&[2]));

    // An equality delete does not touch rows that were added after it.
    lake.append("events", vec![longs([7]), strings(&["b"])])
        .await;
    assert_eq!(query(service, ids).await, rows(&[2, 3, 7]));
    assert_eq!(
        query(service, "SELECT id FROM lake.db.events WHERE kind = 'b'").await,
        rows(&[7])
    );
    Ok(())
}

pub async fn iceberg_pruning(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    create_orders(&lake).await;

    let sql = "SELECT sum(amount) FROM lake.db.orders";
    assert!(plan(service, sql).await.contains("files=3,"));
    // By partition value, by column statistics, and by a filter on both.
    for (filter, files) in [
        ("city = 'Oslo'", 1),
        ("amount > 25", 2),
        ("city = 'Paris' AND amount > 25", 0),
        ("city IN ('Oslo', 'Rome')", 2),
    ] {
        let plan = plan(service, &format!("{} WHERE {}", sql, filter)).await;
        if files == 0 {
            // The scan is gone from the plan or has nothing to read.
            assert!(
                !plan.contains("files=") || plan.contains("files=0,"),
                "{}",
                plan
            );
        } else {
            assert!(
                plan.contains(&format!("files={},", files)),
                "{}: {}",
                filter,
                plan
            );
        }
    }

    let logical = query(service, &format!("EXPLAIN {}", sql)).await;
    assert!(format!("{:?}", logical).contains("TableScan: lake.db.orders"));
    Ok(())
}

pub async fn iceberg_large_files(service: Box<dyn SqlClient>) -> TestResult {
    const ROWS: i64 = 6_000_000;

    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    lake.create_table("numbers", vec![("n", long())], None)
        .await;
    // Uncompressed plain values: 48 MB in row groups of 4 MB.
    let properties = WriterProperties::builder()
        .set_dictionary_enabled(false)
        .set_max_row_group_row_count(Some(500_000))
        .build();
    let files = lake
        .append_with("numbers", vec![longs(0..ROWS)], properties)
        .await;

    let sql = "SELECT count(*), sum(n), min(n), max(n) FROM lake.db.numbers WHERE n >= 0";
    let all = rows(&[(ROWS, ROWS * (ROWS - 1) / 2, 0, ROWS - 1)]);
    assert_eq!(query(service, sql).await, all);
    let plan = plan(service, sql).await;
    assert!(plan.contains("files=1, splits=3"), "{}", plan);

    // Positions count from the start of the file, not of the range.
    let last = ROWS - 1;
    lake.delete_positions("numbers", &files[0], vec![0, 3_000_000, last])
        .await;
    assert_eq!(
        query(service, sql).await,
        rows(&[(ROWS - 3, ROWS * last / 2 - 3_000_000 - last, 1, last - 1)])
    );
    Ok(())
}

pub async fn iceberg_types(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    let element = NestedField::list_element(100, Type::Primitive(PrimitiveType::Int), false);
    lake.create_table(
        "types",
        vec![
            ("day", Type::Primitive(PrimitiveType::Date)),
            ("at", Type::Primitive(PrimitiveType::Timestamptz)),
            (
                "price",
                Type::Primitive(PrimitiveType::Decimal {
                    precision: 10,
                    scale: 2,
                }),
            ),
            ("key", Type::Primitive(PrimitiveType::Uuid)),
            ("ratio", Type::Primitive(PrimitiveType::Double)),
            ("tags", Type::List(ListType::new(element.into()))),
            ("digest", Type::Primitive(PrimitiveType::Fixed(16))),
            ("valid_to", Type::Primitive(PrimitiveType::Date)),
        ],
        None,
    )
    .await;
    let uuid = uuid::Uuid::parse_str("f79c3e09-677c-4bbd-a479-3f349cb785e7").unwrap();
    let second = 1_000_000;
    lake.append(
        "types",
        vec![
            Arc::new(Date32Array::from(vec![Some(1), None])),
            Arc::new(TimestampMicrosecondArray::from(vec![Some(second), None]).with_timezone_utc()),
            Arc::new(
                Decimal128Array::from(vec![Some(1234), None])
                    .with_precision_and_scale(10, 2)
                    .unwrap(),
            ),
            Arc::new(
                FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                    [Some(uuid.as_bytes()), None].into_iter(),
                    16,
                )
                .unwrap(),
            ),
            Arc::new(Float64Array::from(vec![Some(0.5), None])),
            Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
                Some(vec![Some(1), Some(2)]),
                None,
            ])),
            Arc::new(
                FixedSizeBinaryArray::try_from_iter([[1u8; 16], [2; 16]].into_iter()).unwrap(),
            ),
            // 9999-12-31, the usual end of a row that is still valid.
            Arc::new(Date32Array::from(vec![2932896, 1])),
        ],
    )
    .await;

    let result = query(
        service,
        "SELECT CAST(day AS VARCHAR), CAST(price AS VARCHAR), \"key\", ratio, tags FROM lake.db.types ORDER BY ratio NULLS LAST",
    )
    .await;
    assert_eq!(
        format!("{:?}", result[0]),
        format!(
            "{:?}",
            vec![
                TableValue::String("1970-01-02".to_string()),
                TableValue::String("12.34".to_string()),
                TableValue::String(uuid.to_string()),
                TableValue::Float(0.5.into()),
                TableValue::String("[1,2]".to_string()),
            ]
        )
    );
    assert_eq!(result[1], vec![TableValue::Null; 5]);

    let at = |seconds: i64| {
        TableValue::Timestamp(cubestore::table::TimestampValue::new(
            seconds * 1_000_000_000,
        ))
    };
    assert_eq!(
        query(service, "SELECT day, at FROM lake.db.types WHERE at >= '1970-01-01T00:00:00Z' AND day > '1970-01-01'").await,
        vec![vec![at(24 * 60 * 60), at(1)]]
    );

    assert_eq!(
        query(service, "SELECT digest FROM lake.db.types WHERE ratio > 0").await,
        vec![vec![TableValue::Bytes(vec![1; 16])]]
    );
    assert_eq!(
        query(
            service,
            "SELECT CAST(max(valid_to) AS VARCHAR) FROM lake.db.types"
        )
        .await,
        rows(&["9999-12-31"])
    );
    let message = query_error(service, "SELECT valid_to FROM lake.db.types").await;
    assert!(message.contains("'valid_to'"), "{}", message);
    Ok(())
}

pub async fn iceberg_changed_schema(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    create_orders(&lake).await;

    lake.change_columns(
        "orders",
        vec![
            (1, "id", long()),
            (2, "town", string()),
            (3, "amount", long()),
            (4, "note", string()),
        ],
    )
    .await;
    assert_eq!(
        query(
            service,
            "SELECT * FROM lake.db.orders WHERE town = 'Paris' AND note IS NULL ORDER BY id"
        )
        .await,
        rows(&[(1, "Paris", 10, NULL), (2, "Paris", 20, NULL)])
    );
    query_error(service, "SELECT city FROM lake.db.orders").await;

    lake.append(
        "orders",
        vec![
            longs([5]),
            strings(&["Paris"]),
            longs([50]),
            strings(&["new"]),
        ],
    )
    .await;
    assert_eq!(
        query(
            service,
            "SELECT id, coalesce(note, 'none') FROM lake.db.orders WHERE town = 'Paris' ORDER BY id"
        )
        .await,
        rows(&[(1, "none"), (2, "none"), (5, "new")])
    );
    assert_eq!(
        query(service, "SELECT id FROM lake.db.orders WHERE note = 'new'").await,
        rows(&[5])
    );
    Ok(())
}

pub async fn iceberg_snapshots(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    create_orders(&lake).await;
    lake.append("orders", vec![longs([5]), strings(&["Oslo"]), longs([1])])
        .await;

    // Every reference to a table in a query uses one snapshot, so it is loaded once.
    let before = lake.server.loads("db", "orders");
    assert_eq!(
        query(service, "SELECT (SELECT count(*) FROM lake.db.orders) orders, count(*) snapshots FROM lake.db.\"orders$snapshots\"").await,
        rows(&[(5, 2)])
    );
    assert_eq!(lake.server.loads("db", "orders") - before, 1);

    assert_eq!(
        query(
            service,
            "SELECT operation FROM lake.db.\"orders$snapshots\" LIMIT 1"
        )
        .await,
        rows(&["append"])
    );
    assert_eq!(
        query(service, "SELECT count(*) FROM lake.db.\"orders$history\"").await,
        rows(&[2])
    );
    Ok(())
}

pub async fn iceberg_names(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    let levels = ["sales", "eu"];
    lake.create_namespace(&levels).await;
    lake.create_table_in(
        &NamespaceIdent::from_strs(levels).unwrap(),
        "Orders",
        vec![("Id", long())],
        None,
    )
    .await;

    assert_eq!(
        query(
            service,
            "SELECT count(*), max(\"Id\") FROM lake.\"sales.eu\".Orders"
        )
        .await,
        rows(&[(0, NULL)])
    );
    for (table, error) in [
        ("lake.db.missing", "not found"),
        ("lake.missing.orders", "not found"),
        ("missing.db.orders", "Iceberg source 'missing' is not found"),
        ("lake.sales.eu.Orders", "quote a namespace"),
        ("lake.\"sales..eu\".Orders", "not found"),
    ] {
        let message = query_error(service, &format!("SELECT * FROM {}", table)).await;
        assert!(message.contains(error), "{}: {}", table, message);
    }

    service.exec_query("CREATE SCHEMA local").await?;
    service.exec_query("CREATE TABLE local.t (id int)").await?;
    let message = query_error(
        service,
        "SELECT * FROM lake.\"sales.eu\".Orders o JOIN local.t ON o.Id = t.id",
    )
    .await;
    assert!(message.contains("local.t"), "{}", message);
    Ok(())
}

pub async fn iceberg_sources(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let first = Lake::connect(service).await;
    create_orders(&first).await;
    let count = "SELECT count(*) FROM lake.db.orders";
    assert_eq!(query(service, count).await, rows(&[4]));

    // A changed source is used from the next query on.
    let second = Lake::start().await;
    create_orders(&second).await;
    second
        .append("orders", vec![longs([9]), strings(&["Bern"]), longs([1])])
        .await;
    second.create_source(service, "lake").await;
    assert_eq!(query(service, count).await, rows(&[5]));

    first.create_source(service, "cubestore").await;
    let both = "SELECT count(*) FROM cubestore.db.orders JOIN lake.db.orders ON cubestore.db.orders.id = lake.db.orders.id";
    assert_eq!(query(service, both).await, rows(&[4]));

    let created = service
        .exec_query(
            "CREATE SOURCE OR UPDATE secret AS 'iceberg' VALUES (type = 'rest', uri = 'http://127.0.0.1:1', token = 'hidden')",
        )
        .await?;
    assert!(!format!("{:?}", created).contains("hidden"));
    let message = query_error(service, "SELECT * FROM secret.db.orders").await;
    assert!(message.contains("from source 'secret'"), "{}", message);
    assert!(!message.contains("hidden"), "{}", message);

    service
        .exec_query("CREATE SOURCE OR UPDATE stream AS 'kafka' VALUES (host = 'localhost:9092')")
        .await?;
    let message = query_error(service, "SELECT * FROM stream.db.orders").await;
    assert!(message.contains("not an iceberg source"), "{}", message);
    Ok(())
}

/// Sorts and aggregates more than fits in the memory limit of the test configuration.
pub async fn iceberg_spilling(service: Box<dyn SqlClient>) -> TestResult {
    const ROWS: i64 = 400_000;
    const FILES: i64 = 5;

    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    lake.create_table("wide", vec![("n", long()), ("text", string())], None)
        .await;
    for file in 0..FILES {
        let numbers = (0..ROWS).map(|n| (n * 7919) % ROWS * FILES + file);
        let text = StringArray::from_iter_values(numbers.clone().map(|n| format!("{:0>200}", n)));
        lake.append("wide", vec![longs(numbers), Arc::new(text)])
            .await;
    }

    let total = ROWS * FILES;
    let sql = "SELECT count(*), sum(rn) FROM (SELECT n, row_number() OVER (ORDER BY text) rn FROM lake.db.wide) t WHERE n + 1 = rn";
    let plan = plan(service, sql).await;
    assert!(spilled(&plan), "{}", plan);
    assert_eq!(
        query(service, sql).await,
        rows(&[(total, total * (total + 1) / 2)])
    );

    let sql =
        "SELECT count(*), max(c) FROM (SELECT text, count(*) c FROM lake.db.wide GROUP BY text) t";
    assert_eq!(query(service, sql).await, rows(&[(total, 1)]));

    // Results are answered from memory, so one that is too large is refused.
    let message = query_error(
        service,
        "SELECT concat(text, text, text, text) FROM lake.db.wide",
    )
    .await;
    assert!(
        message.contains("CUBESTORE_ICEBERG_MEMORY_LIMIT"),
        "{}",
        message
    );
    Ok(())
}

/// Whether any step of the plan wrote a spill file.
fn spilled(plan: &str) -> bool {
    plan.split("spill_count=")
        .skip(1)
        .any(|s| !s.starts_with('0'))
}

/// Tests that need settings of their own.
#[cfg(test)]
mod service_tests {
    use super::*;
    use crate::BasicSqlClient;
    use cubestore::config::{Config, ConfigObjImpl};
    use cubestore::sql::SqlService;
    use pretty_assertions::assert_eq;
    use std::future::Future;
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
}
