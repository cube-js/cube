use super::cleanup_tests;
use super::hive_server::HiveServer;
use super::lake::Lake;
use super::s3_server::S3Server;
use crate::rows::{rows, NULL};
use crate::tests::to_rows;
use crate::SqlClient;
use cubestore::metastore::{Column, ColumnType};
use cubestore::sql::{InlineTable, SqlQueryContext};
use cubestore::store::DataFrame;
use cubestore::table::{Row, TableValue};
use cubestore::{CubeError, CubeErrorCauseType};
use datafusion::arrow::array::{
    ArrayRef, Date32Array, Decimal128Array, FixedSizeBinaryArray, Float32Array, Float64Array,
    Int32Array, Int64Array, ListArray, StringArray, TimestampMicrosecondArray,
};
use datafusion::arrow::datatypes::Int32Type;
use datafusion::parquet::basic::Type as PhysicalType;
use datafusion::parquet::file::properties::WriterProperties;
use iceberg::puffin::{PuffinReader, APACHE_DATASKETCHES_THETA_V1};
use iceberg::spec::{
    DataFileFormat, ListType, NestedField, PrimitiveType, SnapshotReference, SnapshotRetention,
    Transform, Type,
};
use iceberg::{MetadataLocation, NamespaceIdent};
use pretty_assertions::assert_eq;
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

pub(super) type TestResult = Result<(), CubeError>;

pub(super) fn long() -> Type {
    Type::Primitive(PrimitiveType::Long)
}

pub(super) fn string() -> Type {
    Type::Primitive(PrimitiveType::String)
}

/// Creates `lake.db.wide` of `files` files with 40,000 texts of 200 bytes that don't compress. Those
/// of a file sort after those of the files before it.
pub(super) async fn create_wide(lake: &Lake, files: u64) {
    lake.create_table("wide", vec![("text", string())], None)
        .await;
    let mut state = 1u64;
    let mut word = || {
        state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
        format!("{:0>20}", state)
    };
    for file in 0..files {
        let text = (0..40_000).map(|_| {
            let words = (0..10).map(|_| word()).collect::<String>();
            format!("{:0>3}{}", file, &words[3..])
        });
        let text = Arc::new(StringArray::from_iter_values(text));
        lake.append("wide", vec![text]).await;
    }
}

pub(super) fn longs(values: impl IntoIterator<Item = i64>) -> ArrayRef {
    Arc::new(Int64Array::from_iter_values(values))
}

pub(super) fn strings(values: &[&str]) -> ArrayRef {
    Arc::new(StringArray::from(values.to_vec()))
}

pub(super) async fn query(service: &dyn SqlClient, sql: &str) -> Vec<Vec<TableValue>> {
    match service.exec_query(sql).await {
        Ok(result) => to_rows(&result),
        Err(e) => panic!("{}\n{}", sql, e),
    }
}

pub(super) async fn query_error(service: &dyn SqlClient, sql: &str) -> String {
    match service.exec_query(sql).await {
        Ok(_) => panic!("Expected an error from {}", sql),
        Err(e) => e.message,
    }
}

pub(super) async fn plan(service: &dyn SqlClient, sql: &str) -> String {
    let rows = query(service, &format!("EXPLAIN ANALYZE {}", sql)).await;
    match rows[0].last() {
        Some(TableValue::String(plan)) => plan.clone(),
        x => panic!("Expected a plan, got {:?}", x),
    }
}

/// Files or splits that all scans of a plan read together, on any node.
pub(super) fn scanned(plan: &str, what: &str) -> usize {
    let name = format!(" {}=", what);
    let counts = plan.split(&name).skip(1).filter_map(|rest| {
        let count = rest.split([',', ']']).next()?;
        // Counts from 1,000 on are shortened.
        match count.strip_suffix(" K") {
            Some(thousands) => Some((thousands.parse::<f64>().ok()? * 1000.0) as usize),
            None => count.parse().ok(),
        }
    });
    counts.sum()
}

/// `orders(id, city, amount)`, partitioned by city.
pub(super) async fn create_orders(lake: &Lake) {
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
    let sql = "SELECT count(*), count(DISTINCT t) FROM (SELECT id, NOW() t FROM lake.db.orders) x WHERE t > '2020-01-01'";
    assert_eq!(query(service, sql).await, rows(&[(5, 1)]));
    assert_eq!(
        query(service, "SELECT count(*), count(*) FILTER (WHERE city = 'Oslo'), sum(amount) FILTER (WHERE id < 3), max(id) FILTER (WHERE id > 9) FROM lake.db.orders").await,
        vec![vec![TableValue::Int(5), TableValue::Int(2), TableValue::Int(30), TableValue::Null]]
    );
    let int = TableValue::Int;
    let float = |n: f64| TableValue::Float(n.into());
    let counts = |from: &str| {
        let n = "SELECT *, amount averaged_0, CASE WHEN id IN (1, 2, 5) THEN 20 END n FROM lake.db.orders";
        format!("SELECT count(*), count(n), avg(n), sum(n), count(DISTINCT n), avg(id) FROM ({n}) t {from}")
    };
    assert_eq!(
        query(service, &counts("GROUP BY city ORDER BY city DESC")).await,
        [
            [
                int(1),
                int(0),
                TableValue::Null,
                TableValue::Null,
                int(0),
                float(4.0)
            ],
            [int(2), int(2), float(20.0), int(40), int(1), float(1.5)],
            [int(2), int(1), float(20.0), int(20), int(1), float(4.0)],
        ]
    );
    assert_eq!(
        query(service, &counts("WHERE id > 100")).await,
        [[
            int(0),
            int(0),
            TableValue::Null,
            TableValue::Null,
            int(0),
            TableValue::Null
        ]]
    );
    let message = query_error(service, "SELECT id FROM lake.db.orders LIMIT 1 more text").await;
    assert!(message.contains("end of statement"), "{}", message);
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

fn texts(values: std::ops::Range<i64>, text: fn(i64) -> String) -> ArrayRef {
    Arc::new(StringArray::from_iter_values(values.map(text)))
}

/// Sales of 1000 products to 5000 customers in 10 countries.
pub(super) async fn create_sales(lake: &Lake) {
    let tables = [
        (
            "sales",
            vec![("product", long()), ("customer", long()), ("price", long())],
        ),
        (
            "customers",
            vec![
                ("customer", long()),
                ("name", string()),
                ("country", long()),
            ],
        ),
        ("products", vec![("product", long()), ("kind", string())]),
        ("countries", vec![("country", long()), ("name", string())]),
    ];
    for (name, columns) in tables {
        lake.create_table(name, columns, None).await;
    }
    let sales = vec![
        longs((0..20_000).map(|n| n % 1000)),
        longs((0..20_000).map(|n| n % 4999)),
        longs(0..20_000),
    ];
    lake.append("sales", sales).await;
    let customers = vec![
        longs(0..5000),
        texts(0..5000, |n| format!("{:0>60}", n)),
        longs((0..5000).map(|n| n % 10)),
    ];
    lake.append("customers", customers).await;
    let products = vec![
        longs(0..1000),
        texts(0..1000, |n| format!("kind {}", n % 200)),
    ];
    lake.append("products", products).await;
    lake.set_distinct_count("products", 2, 200).await;
    let countries = vec![longs(0..10), texts(0..10, |n| format!("country {}", n))];
    lake.append("countries", countries).await;
}

/// Few products are of this kind, so joining them first leaves the fewest rows.
pub(super) const SALES_OF_A_KIND: &str =
    "SELECT n.name, count(*), sum(s.price), min(c.name) FROM lake.db.sales s \
    JOIN lake.db.customers c ON s.customer = c.customer \
    JOIN lake.db.countries n ON c.country = n.country \
    JOIN lake.db.products p ON s.product = p.product AND s.price > p.product \
    WHERE p.kind = 'kind 7' GROUP BY 1 ORDER BY 1";

/// The step of the join that has no other joins below it, of three.
pub(super) fn first_join(plan: &str) -> &str {
    let joins = plan.lines().filter(|line| line.contains("HashJoinExec:"));
    assert_eq!(joins.clone().count(), 3, "{}", plan);
    let deepest = joins.max_by_key(|line| line.find("HashJoinExec:"));
    deepest.unwrap()
}

pub async fn iceberg_join_order(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    create_sales(&lake).await;
    let sql = SALES_OF_A_KIND;
    let steps = plan(service, sql).await;
    assert!(first_join(&steps).contains("(product@"), "{}", steps);

    let mut expected = std::collections::BTreeMap::<i64, (i64, i64, i64)>::new();
    for price in 0..20_000 {
        let (product, customer) = (price % 1000, price % 4999);
        if product % 200 == 7 && price > product {
            let country = expected.entry(customer % 10).or_insert((0, 0, i64::MAX));
            *country = (country.0 + 1, country.1 + price, country.2.min(customer));
        }
    }
    let expected = expected
        .into_iter()
        .map(|(country, (count, sum, customer))| {
            vec![
                TableValue::String(format!("country {}", country)),
                TableValue::Int(count),
                TableValue::Int(sum),
                TableValue::String(format!("{:0>60}", customer)),
            ]
        });
    assert_eq!(query(service, sql).await, expected.collect::<Vec<_>>());

    // Filters by other tables drop rows before the joins that don't need them.
    let cases: [(&str, &str, fn(i64) -> bool); 4] = [
        (
            "s.product IN (SELECT product FROM lake.db.products WHERE kind = 'kind 7')",
            "Semi",
            |product| product % 200 == 7,
        ),
        (
            "EXISTS (SELECT 1 FROM lake.db.products p \
                WHERE p.product = s.product AND p.kind = 'kind 7' AND p.product <= s.price)",
            "Semi",
            |product| product % 200 == 7,
        ),
        (
            "NOT EXISTS (SELECT 1 FROM lake.db.products p \
                WHERE p.product = s.product AND p.product > 10)",
            "Anti",
            |product| product <= 10,
        ),
        (
            "s.product IN (SELECT product FROM lake.db.sales \
                GROUP BY product HAVING min(price) = 7)",
            "Semi",
            |product| product == 7,
        ),
    ];
    for (filter, kind, is_sold) in cases {
        let prices = (0..20_000)
            .filter(|price| is_sold(price % 1000))
            .collect::<Vec<i64>>();
        let expected = rows(&[(prices.len() as i64, prices.iter().sum::<i64>())]);
        let sql = format!(
            "SELECT count(*), sum(s.price) FROM lake.db.sales s \
            JOIN lake.db.customers c ON s.customer = c.customer \
            JOIN lake.db.countries n ON c.country = n.country \
            WHERE {}",
            filter
        );
        let steps = plan(service, &sql).await;
        assert!(first_join(&steps).contains(kind), "{}", steps);
        assert_eq!(query(service, &sql).await, expected, "{}", filter);
    }

    // `NOT IN` returns nothing if there is a NULL, so it isn't the same as `NOT EXISTS`.
    lake.create_table("withdrawn", vec![("product", long())], None)
        .await;
    for (values, expected) in [
        (longs(11..1000), {
            let prices = (0..20_000).filter(|price| price % 1000 <= 10);
            let prices = prices.collect::<Vec<i64>>();
            vec![
                TableValue::Int(prices.len() as i64),
                TableValue::Int(prices.iter().sum()),
            ]
        }),
        (
            Arc::new(Int64Array::from(vec![None])) as ArrayRef,
            vec![TableValue::Int(0), TableValue::Null],
        ),
    ] {
        lake.append("withdrawn", vec![values]).await;
        let sql = "SELECT count(*), sum(s.price) FROM lake.db.sales s \
            JOIN lake.db.customers c ON s.customer = c.customer \
            JOIN lake.db.countries n ON c.country = n.country \
            WHERE s.product NOT IN (SELECT product FROM lake.db.withdrawn)";
        let steps = plan(service, sql).await;
        assert!(!first_join(&steps).contains("Anti"), "{}", steps);
        assert_eq!(query(service, sql).await, vec![expected]);
    }

    // Text that isn't a number is only in rows that the first join drops.
    lake.create_table("notes", vec![("country", long()), ("note", string())], None)
        .await;
    let notes = vec![
        longs((0..5000).map(|n| n % 50)),
        texts(0..5000, |n| match n % 50 {
            3 => n.to_string(),
            _ => format!("note {}", n),
        }),
    ];
    lake.append("notes", notes).await;
    let sql = "SELECT count(*), sum(p.product) FROM lake.db.notes t \
        JOIN lake.db.countries n ON t.country = n.country \
        JOIN lake.db.products p ON CAST(t.note AS bigint) = p.product \
        WHERE n.name = 'country 3'";
    let products = (0..1000).filter(|n| n % 50 == 3).collect::<Vec<i64>>();
    let expected = rows(&[(products.len() as i64, products.iter().sum::<i64>())]);
    assert_eq!(query(service, sql).await, expected);
    Ok(())
}

pub async fn iceberg_statistics(service: Box<dyn SqlClient>) -> TestResult {
    const ROWS: i64 = 50_000;
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    for name in ["visits", "users"] {
        lake.create_table(name, vec![("id", long()), ("name", string())], None)
            .await;
    }
    let names = |ids: std::ops::Range<i64>| {
        Arc::new(StringArray::from_iter_values(
            ids.map(|n| format!("{:0>80}", n % 1000)),
        ))
    };
    for from in [0, ROWS] {
        let ids = from..from + ROWS;
        lake.append("visits", vec![longs(ids.clone()), names(ids)])
            .await;
    }
    lake.append("users", vec![longs(0..10), names(0..10)]).await;

    // The planner knows the values of all files, and how many different ones there are if another
    // engine counted them.
    let scan = "SELECT v.id, v.name FROM lake.db.visits v JOIN lake.db.users u ON v.id = u.id";
    let before = plan(service, scan).await;
    lake.set_distinct_count("visits", 2, 1000).await;
    lake.append("visits", vec![longs([-1]), names(0..1)]).await;
    let after = plan(service, scan).await;
    // Plans with workers show no statistics.
    if !after.contains("DistributedExec") {
        assert!(
            before.contains("Min=Inexact(Int64(0)) Max=Inexact(Int64(99999))"),
            "{}",
            before
        );
        assert!(!before.contains("Distinct=Inexact(1000)"), "{}", before);
        assert!(after.contains("Min=Inexact(Int64(-1))"), "{}", after);
        assert!(after.contains("Distinct=Inexact(1000)"), "{}", after);
        let table = lake.table("visits").await;
        let latest = table.metadata().current_snapshot().unwrap();
        let version = format!(
            "lake.db.visits FOR VERSION AS OF {}",
            latest.parent_snapshot_id().unwrap()
        );
        let earlier = plan(service, &scan.replace("lake.db.visits", &version)).await;
        assert!(earlier.contains("Min=Inexact(Int64(0))"), "{}", earlier);
        assert!(!earlier.contains("Min=Inexact(Int64(-1))"), "{}", earlier);
        // Only joins need them, so other queries don't wait for them.
        let plan = plan(service, "SELECT v.id, v.name FROM lake.db.visits v").await;
        assert!(!plan.contains("Min="), "{}", plan);
        let sql = "SELECT id FROM lake.db.users WHERE id > (SELECT max(v.id) - 5 FROM lake.db.visits v JOIN lake.db.users u ON v.id = u.id)";
        let plan = self::plan(service, sql).await;
        assert!(plan.contains("Min="), "{}", plan);
        assert_eq!(query(service, sql).await.len(), 5);
    }

    // The small table is copied and the large one stays where it is, wherever the query has them.
    // Different values, or the second query could use the kept results of the first.
    for (value, name, tables) in [
        ("min", "0", "lake.db.visits v JOIN lake.db.users u"),
        ("max", "9", "lake.db.users u JOIN lake.db.visits v"),
    ] {
        let sql = format!(
            "SELECT count(*), {}(u.name) FROM {} ON v.name = u.name",
            value, tables
        );
        let plan = plan(service, &sql).await;
        assert!(plan.contains("mode=CollectLeft"), "{}", plan);
        let name = format!("{:0>80}", name);
        let expected = rows(&[(1001, name.as_str())]);
        assert_eq!(query(service, &sql).await, expected);
    }
    // Two large tables are both divided.
    let sql = "SELECT count(*) FROM lake.db.visits a JOIN lake.db.visits b ON a.id = b.id AND a.name = b.name";
    let plan = plan(service, sql).await;
    assert!(plan.contains("mode=Partitioned"), "{}", plan);
    assert_eq!(query(service, sql).await, rows(&[2 * ROWS + 1]));
    Ok(())
}

pub async fn iceberg_analyze(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let warehouse = tempfile::tempdir()?;
    let source = format!(
        "CREATE SOURCE OR UPDATE own AS 'iceberg' VALUES (type = 'cubestore', warehouse = 'file://{}')",
        warehouse.path().display()
    );
    service.exec_query(&source).await?;
    service.exec_query("CREATE SCHEMA own.shop").await?;
    service
        .exec_query("CREATE TABLE own.shop.sales (id bigint, \"my city\" text, price decimal(10, 2), nothing text)")
        .await?;
    // There is no snapshot to add the numbers to.
    let analyze = "ANALYZE own.shop.sales";
    assert!(query(service, analyze).await.is_empty());

    // The rows are in several files.
    for from in [0, 40] {
        let values = (from..from + 60).map(|n| {
            let city = (n % 3 != 0).then(|| format!("'city {}'", n % 7));
            let city = city.unwrap_or("NULL".to_string());
            format!("({}, {}, {}.50, NULL)", n, city, n % 10)
        });
        let values = values.collect::<Vec<_>>().join(", ");
        let insert = format!("INSERT INTO own.shop.sales VALUES {}", values);
        query(service, &insert).await;
    }
    let expected = rows(&[("id", 100), ("my city", 7), ("price", 10), ("nothing", 0)]);
    assert_eq!(query(service, analyze).await, expected);
    assert_eq!(
        query(service, "ANALYZE TABLE own.shop.sales").await,
        expected
    );

    // The planner takes the numbers, also after the table has got more rows.
    query(
        service,
        "INSERT INTO own.shop.sales VALUES (100, 'Oslo', 1, NULL)",
    )
    .await;
    let join = |column: &str| {
        format!(
            "SELECT a.{0} FROM own.shop.sales a JOIN own.shop.sales b ON a.{0} = b.{0}",
            column
        )
    };
    let distinct = async |column: &str, count: &str| {
        let plan = plan(service, &join(column)).await;
        // Plans with workers show no statistics.
        let count = format!("Distinct=Inexact({})", count);
        assert!(
            plan.contains("DistributedExec") || plan.contains(&count),
            "{}",
            plan
        );
    };
    distinct("price", "10").await;
    distinct("\"my city\"", "7").await;
    let sql =
        "SELECT count(*) FROM own.shop.sales a JOIN own.shop.sales b ON a.nothing = b.nothing";
    assert_eq!(query(service, sql).await, rows(&[0]));

    // The numbers of other columns stay when some are counted again.
    let sql = "ANALYZE own.shop.sales (id, \"my city\")";
    assert_eq!(
        query(service, sql).await,
        rows(&[("id", 101), ("my city", 8)])
    );
    let sql = "ANALYZE own.shop.sales FOR COLUMNS price";
    assert_eq!(query(service, sql).await, rows(&[("price", 11)]));
    distinct("\"my city\"", "8").await;
    distinct("price", "11").await;
    assert_eq!(
        query(service, "SELECT count(*) FROM own.shop.sales").await,
        rows(&[121])
    );

    for (sql, expected) in [
        ("ANALYZE own.shop.sales (missing)", "no column 'missing'"),
        ("ANALYZE own.shop.sales NOSCAN", "NOSCAN"),
        ("ANALYZE own.shop.\"sales$snapshots\"", "metadata"),
        ("ANALYZE own.shop.missing", "missing"),
        (
            "ANALYZE other.shop.sales",
            "Iceberg source 'other' is not found",
        ),
    ] {
        let message = query_error(service, sql).await;
        assert!(message.contains(expected), "{}: {}", sql, message);
    }

    // Columns with nested values are left out, and catalogs of others take the numbers too.
    let lake = Lake::connect(service).await;
    let list = Type::List(ListType::new(
        NestedField::list_element(3, long(), false).into(),
    ));
    lake.create_table("visits", vec![("id", long()), ("pages", list)], None)
        .await;
    query(
        service,
        "INSERT INTO lake.db.visits (id) VALUES (1), (2), (2)",
    )
    .await;
    assert_eq!(
        query(service, "ANALYZE lake.db.visits").await,
        rows(&[("id", 2)])
    );
    let message = query_error(service, "ANALYZE lake.db.visits (pages)").await;
    assert!(message.contains("nested"), "{}", message);
    let table = lake.table("visits").await;
    let snapshot = table.metadata().current_snapshot().unwrap().snapshot_id();
    let saved = table.metadata().statistics_for_snapshot(snapshot).unwrap();
    let file = table.file_io().new_input(&saved.statistics_path).unwrap();
    let size = file.metadata().await.unwrap().size;
    assert_eq!(saved.file_size_in_bytes, size as i64);
    let reader = PuffinReader::new(file).await.unwrap();
    let blobs = reader.file_metadata().await.unwrap().blobs();
    assert_eq!(blobs.len(), 1);
    assert_eq!(blobs[0].blob_type(), APACHE_DATASKETCHES_THETA_V1);
    assert_eq!(blobs[0].fields(), [1]);
    assert_eq!(blobs[0].snapshot_id(), snapshot);
    assert_eq!(blobs[0].properties()["ndv"], "2");
    // The footer starts where the last sketch ends.
    let footer = blobs[0].offset() + blobs[0].length();
    assert_eq!(saved.file_footer_size_in_bytes, (size - footer) as i64);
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
    assert_eq!(scanned(&plan(service, sql).await, "files"), 3);
    // By partition value, by column statistics, and by a filter on both.
    for (filter, files) in [
        ("city = 'Oslo'", 1),
        ("amount > 25", 2),
        ("city = 'Paris' AND amount > 25", 0),
        ("city IN ('Oslo', 'Rome')", 2),
    ] {
        let plan = plan(service, &format!("{} WHERE {}", sql, filter)).await;
        assert_eq!(scanned(&plan, "files"), files, "{}: {}", filter, plan);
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
    let plan = plan(service, sql).await;
    assert_eq!(scanned(&plan, "splits"), 3, "{}", plan);
    let all = rows(&[(ROWS, ROWS * (ROWS - 1) / 2, 0, ROWS - 1)]);
    assert_eq!(query(service, sql).await, all);

    // Positions count from the start of the file, not of the range.
    let last = ROWS - 1;
    lake.delete_positions("numbers", &files[0], vec![0, 3_000_000, last])
        .await;
    assert_eq!(
        query(service, sql).await,
        rows(&[(ROWS - 3, ROWS * last / 2 - 3_000_000 - last, 1, last - 1)])
    );

    // So do those of changed rows, also if row groups are skipped.
    let mut gone = vec![0, 3_000_000, last];
    let delete = "DELETE FROM lake.db.numbers WHERE n IN (2400001, 5900000)";
    assert_eq!(query(service, delete).await, rows(&[2]));
    gone.extend([2_400_001, 5_900_000]);
    let delete = "DELETE FROM lake.db.numbers WHERE n % 1000000 = 7";
    assert_eq!(query(service, delete).await, rows(&[6]));
    gone.extend((0..6).map(|i| i * 1_000_000 + 7));
    let update = "UPDATE lake.db.numbers SET n = -n WHERE n BETWEEN 3499999 AND 3500000";
    assert_eq!(query(service, update).await, rows(&[2]));
    gone.extend([3_499_999, 3_500_000]);
    // Joins skip row groups too.
    query(service, "CREATE TABLE lake.db.picked (n bigint)").await;
    let insert = "INSERT INTO lake.db.picked VALUES (1200001), (4700002), (9999999)";
    query(service, insert).await;
    let select = "SELECT count(*) FROM lake.db.numbers WHERE n IN (SELECT n FROM lake.db.picked)";
    let filtered = self::plan(service, select).await;
    assert!(filtered.contains("join_filters=[n]"), "{}", filtered);
    let delete = "DELETE FROM lake.db.numbers WHERE n IN (SELECT n FROM lake.db.picked)";
    assert_eq!(query(service, delete).await, rows(&[2]));
    let merge = "MERGE INTO lake.db.numbers t USING (SELECT n + 1 AS n FROM lake.db.picked) s ON t.n = s.n WHEN MATCHED THEN UPDATE SET n = -t.n WHEN NOT MATCHED THEN INSERT VALUES (-s.n)";
    assert_eq!(query(service, merge).await, rows(&[3]));
    gone.extend([1_200_001, 4_700_002, 1_200_002, 4_700_003]);
    let count = ROWS - gone.len() as i64;
    let sum = ROWS * last / 2 - gone.iter().sum::<i64>();
    assert_eq!(
        query(service, sql).await,
        rows(&[(count, sum, 1, last - 1)])
    );
    let list = gone.iter().map(|n| n.to_string()).collect::<Vec<_>>();
    let sql = format!(
        "SELECT n FROM lake.db.numbers WHERE n < 0 OR n IN ({}) ORDER BY n",
        list.join(", ")
    );
    let changed = [-10_000_000, -4_700_003, -3_500_000, -3_499_999, -1_200_002];
    assert_eq!(query(service, &sql).await, rows(&changed));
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

    let sql = "SELECT lower_bounds FROM lake.db.\"types$files\"";
    let bounds = r#"{"1":"1970-01-02","2":"1970-01-01T00:00:01Z","3":"12.34","4":"f79c3e09-677c-4bbd-a479-3f349cb785e7","5":"0.5","7":"01010101010101010101010101010101","8":"1970-01-02","9":"1"}"#;
    assert_eq!(query(service, sql).await, rows(&[bounds]));
    let sql = "SELECT data['price']['min'] = 12.34, CAST(data['valid_to']['max'] AS VARCHAR), data['ratio']['null_count'] FROM lake.db.\"types$partitions\"";
    assert_eq!(query(service, sql).await, rows(&[(true, "9999-12-31", 1)]));
    let sql = "SELECT * FROM lake.db.\"types$partitions\"";
    assert_eq!(query(service, sql).await.len(), 1);

    let copy = "CREATE TABLE lake.db.copy AS SELECT key, digest FROM lake.db.types WHERE ratio > 0";
    service.exec_query(copy).await?;
    assert_eq!(
        query(service, "SELECT * FROM lake.db.copy").await,
        vec![vec![
            TableValue::String(uuid.to_string()),
            TableValue::Bytes(vec![1; 16]),
        ]]
    );
    // Types that a column list doesn't accept.
    let copy = "CREATE TABLE lake.db.nested AS SELECT tags, named_struct('a', 1, 'b', 'x') s, map(make_array('k'), make_array(1)) m FROM lake.db.types WHERE ratio > 0";
    service.exec_query(copy).await?;
    assert_eq!(
        query(service, "SELECT * FROM lake.db.nested").await,
        rows(&[("[1,2]", r#"{"a":1,"b":"x"}"#, r#"{"k":1}"#)])
    );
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

    // Files from before a column became wider can't be compared with values of the new type.
    let floats = Arc::new(Float32Array::from_iter_values([0.1, 0.5]));
    let float = Type::Primitive(PrimitiveType::Float);
    let ratio = |of| vec![(1, "ratio", of), (2, "id", long())];
    lake.create_table("ratios", vec![("ratio", float), ("id", long())], None)
        .await;
    lake.append("ratios", vec![floats, longs([1, 2])]).await;
    let double = Type::Primitive(PrimitiveType::Double);
    lake.change_columns("ratios", ratio(double)).await;
    // A FLOAT of 0.1 is a little more than a DOUBLE of 0.1.
    for (condition, count) in [
        ("ratio > 0.1", 2),
        ("ratio <= 0.1", 0),
        ("ratio > 0.1 AND id = 1", 1),
    ] {
        let sql = format!("SELECT count(*) FROM lake.db.ratios WHERE {}", condition);
        assert_eq!(query(service, &sql).await, rows(&[count]), "{}", sql);
    }
    // One join needs a single id, one has a range, one a limit that the old type can't have, and
    // one such a value.
    let large = 3_000_000_000;
    let needed = [
        vec![7],
        (8..108).collect(),
        (large..large + 2000).collect(),
        vec![9, large],
    ];
    let kinds = needed.iter().zip(1..);
    let kinds = kinds.flat_map(|(ids, kind)| ids.iter().map(move |_| kind));
    let kinds = longs(kinds.chain([3]));
    let ids = longs(needed.iter().flatten().copied().chain([200]));
    lake.create_table("needed", vec![("id", long()), ("kind", long())], None)
        .await;
    lake.append("needed", vec![ids, kinds]).await;
    // Bounds of files are only read if there are several.
    for files in [1, 2] {
        let table = format!("wider{}", files);
        let int = Type::Primitive(PrimitiveType::Int);
        lake.create_table(&table, vec![("id", int)], None).await;
        for file in 0..files {
            let ids = Int32Array::from_iter_values(file * 5000..(file + 1) * 5000);
            lake.append(&table, vec![Arc::new(ids)]).await;
        }
        lake.change_columns(&table, vec![(1, "id", long())]).await;
        for (kind, count, last) in [(1, 1, 7), (2, 100, 107), (3, 1, 200), (4, 1, 9)] {
            let sql = format!(
                "SELECT count(*), max(w.id) FROM lake.db.{} w JOIN lake.db.needed n ON n.id = w.id WHERE n.kind = {}",
                table, kind
            );
            assert_eq!(
                query(service, &sql).await,
                rows(&[(count, last)]),
                "{}",
                sql
            );
            if !is_cluster(service) {
                let plan = plan(service, &sql).await;
                let skipped = if kind == 3 { 0 } else { files as usize - 1 };
                assert_eq!(scanned(&plan, "skipped_splits"), skipped, "{}", plan);
            }
        }
        let all = files as i64 * 5000;
        for (condition, count) in [
            ("id < 10", 10),
            ("id >= 4990 AND id < 5000", 10),
            ("id = 7", 1),
            ("id IN (1, 3000000000)", 1),
            ("id NOT IN (1, 3000000000)", all - 1),
            ("id < 3000000000", all),
            ("id > -3000000000", all),
            ("id <> 3000000000", all),
            ("id >= 3000000000", 0),
        ] {
            let sql = format!("SELECT count(*) FROM lake.db.{} WHERE {}", table, condition);
            assert_eq!(query(service, &sql).await, rows(&[count]), "{}", sql);
        }
        // Files without such ids are not read.
        let sql = format!("SELECT * FROM lake.db.{} WHERE id < 10", table);
        let plan = plan(service, &sql).await;
        assert_eq!(scanned(&plan, "files"), 1, "{}", plan);
    }
    // The metadata can lose the old type while files still have it.
    let int = Type::Primitive(PrimitiveType::Int);
    lake.create_table("cleaned", vec![("id", int)], None).await;
    let ids = Int32Array::from_iter_values(0..5000);
    lake.append("cleaned", vec![Arc::new(ids)]).await;
    lake.change_columns("cleaned", vec![(1, "id", long())])
        .await;
    lake.append("cleaned", vec![longs([20_000])]).await;
    lake.clean_metadata("cleaned").await;
    for (kind, count, last) in [(1, 1, 7), (2, 100, 107)] {
        let sql = format!(
            "SELECT count(*), max(c.id) FROM lake.db.cleaned c JOIN lake.db.needed n ON n.id = c.id WHERE n.kind = {}",
            kind
        );
        assert_eq!(query(service, &sql).await, rows(&[(count, last)]));
    }
    let sql = "SELECT count(*) FROM lake.db.cleaned WHERE id < 10";
    assert_eq!(query(service, sql).await, rows(&[10]));
    // An earlier version still has the column after the table lost it.
    lake.append("wider2", vec![longs([20_000])]).await;
    let table = lake.table("wider2").await;
    let version = table.metadata().current_snapshot().unwrap().snapshot_id();
    lake.change_columns("wider2", vec![(2, "other", long())])
        .await;
    for (kind, count, last) in [(1, 1, 7), (2, 100, 107)] {
        let sql = format!(
            "SELECT count(*), max(w.id) FROM lake.db.wider2 FOR VERSION AS OF {} w JOIN lake.db.needed n ON n.id = w.id WHERE n.kind = {}",
            version, kind
        );
        assert_eq!(query(service, &sql).await, rows(&[(count, last)]));
    }
    let sql = format!(
        "SELECT count(*) FROM lake.db.wider2 FOR VERSION AS OF {} WHERE id < 10",
        version
    );
    assert_eq!(query(service, &sql).await, rows(&[10]));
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

pub async fn iceberg_time_travel(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    let columns = vec![("id", long()), ("city", string()), ("amount", long())];
    lake.create_table("orders", columns, None).await;
    lake.append(
        "orders",
        vec![
            longs([1, 2, 3, 4]),
            strings(&["Paris", "Paris", "Oslo", "Rome"]),
            longs([10, 20, 30, 40]),
        ],
    )
    .await;
    let current = async || {
        let table = lake.table("orders").await;
        table.metadata().current_snapshot().unwrap().clone()
    };
    let first = current().await;
    // Snapshots of the same millisecond can't be told apart by time.
    tokio::time::sleep(Duration::from_millis(5)).await;
    lake.change_columns(
        "orders",
        vec![
            (1, "id", long()),
            (2, "town", string()),
            (4, "note", string()),
        ],
    )
    .await;
    lake.append(
        "orders",
        vec![
            longs([5, 6]),
            strings(&["Oslo", "Rome"]),
            strings(&["a", "b"]),
        ],
    )
    .await;
    let second = current().await;
    tokio::time::sleep(Duration::from_millis(5)).await;
    lake.delete_equal("orders", 1, longs([1, 5])).await;
    let tag = SnapshotRetention::Tag {
        max_ref_age_ms: None,
    };
    let tag = SnapshotReference::new(first.snapshot_id(), tag);
    lake.set_ref("orders", "before-notes", tag).await;
    let branch = SnapshotRetention::branch(None, None, None);
    let branch = SnapshotReference::new(second.snapshot_id(), branch);
    lake.set_ref("orders", "audit", branch).await;

    let (id, next_id) = (first.snapshot_id(), second.snapshot_id());
    let at_first = first.timestamp().unwrap().format("%Y-%m-%d %H:%M:%S%.3f");
    let at_second = second.timestamp().unwrap().format("%Y-%m-%d %H:%M:%S%.3f");
    let before_second = second.timestamp().unwrap() - Duration::from_millis(1);
    let before_second = before_second.format("%Y-%m-%d %H:%M:%S%.3f");

    let sql = "SELECT count(*), sum(id) FROM lake.db.orders";
    assert_eq!(query(service, sql).await, rows(&[(4, 2 + 3 + 4 + 6)]));
    for (version, expected) in [
        (format!("VERSION AS OF {id}"), (4, 10)),
        (format!("VERSION AS OF {next_id}"), (6, 21)),
        ("VERSION AS OF 'before-notes'".to_string(), (4, 10)),
        ("VERSION AS OF 'audit'".to_string(), (6, 21)),
        ("VERSION AS OF 'main'".to_string(), (4, 15)),
        (format!("TIMESTAMP AS OF TIMESTAMP '{at_first}'"), (4, 10)),
        (
            format!("TIMESTAMP AS OF TIMESTAMP '{before_second}Z'"),
            (4, 10),
        ),
        (format!("TIMESTAMP AS OF '{at_second}+00:00'"), (6, 21)),
        ("TIMESTAMP AS OF now()".to_string(), (4, 15)),
        (
            "timestamp as of now() + INTERVAL '1 day'".to_string(),
            (4, 15),
        ),
    ] {
        let sql = format!("SELECT count(*), sum(orders.id) FROM lake.db.orders FOR {version}");
        assert_eq!(query(service, &sql).await, rows(&[expected]), "{}", sql);
    }

    // A version has the columns of its time.
    let sql = format!(
        "SELECT o.city, o.amount FROM lake.db.orders FOR VERSION AS OF {id} AS o WHERE o.city = 'Paris' ORDER BY 2"
    );
    assert_eq!(
        query(service, &sql).await,
        rows(&[("Paris", 10), ("Paris", 20)])
    );
    let sql = format!("SELECT note FROM lake.db.orders FOR VERSION AS OF {id}");
    query_error(service, &sql).await;

    // Several versions in one statement.
    let loads = lake.server.loads("db", "orders");
    let sql = format!(
        "SELECT was.id, was.city, now.town FROM lake.db.orders FOR VERSION AS OF {id} was LEFT JOIN lake.db.orders now ON now.id = was.id WHERE was.id <= 2 ORDER BY 1"
    );
    assert_eq!(
        query(service, &sql).await,
        vec![
            rows(&[(1, "Paris", NULL)]).remove(0),
            rows(&[(2, "Paris", "Paris")]).remove(0),
        ]
    );
    assert_eq!(lake.server.loads("db", "orders") - loads, 1);
    // They aren't taken for the same one, wherever the query compares them.
    let first_ids = format!("(SELECT sum(id) FROM lake.db.orders FOR VERSION AS OF {id})");
    let second_ids = first_ids.replace(&id.to_string(), &next_id.to_string());
    let current_ids = "(SELECT sum(id) FROM lake.db.orders)";
    let sql = format!(
        "SELECT {first_ids} a, {second_ids} b, {current_ids} c, {first_ids} = {current_ids} d"
    );
    assert_eq!(query(service, &sql).await, rows(&[(10, 21, 15, false)]));
    let sql = format!("SELECT count(*) FROM lake.db.orders WHERE {second_ids} <> {first_ids} AND {second_ids} <> {current_ids}");
    assert_eq!(query(service, &sql).await, rows(&[4]));
    let exists = |version: i64, n: i64| {
        format!("EXISTS (SELECT 1 FROM lake.db.orders FOR VERSION AS OF {version} x WHERE x.id = {n} + o.id - o.id)")
    };
    let sql = format!(
        "SELECT count(*) FROM lake.db.orders o WHERE {} OR {}",
        exists(id, 5),
        exists(next_id, 5)
    );
    assert_eq!(query(service, &sql).await, rows(&[4]));
    let sql = format!("SELECT sum(n) FROM (SELECT count(*) n FROM lake.db.orders FOR VERSION AS OF {id} UNION ALL SELECT count(*) FROM lake.db.orders FOR VERSION AS OF {next_id}) x");
    assert_eq!(query(service, &sql).await, rows(&[10]));
    let sql = format!(
        "CREATE TABLE lake.db.lost AS SELECT id FROM lake.db.orders FOR VERSION AS OF {next_id} WHERE id NOT IN (SELECT id FROM lake.db.orders)"
    );
    service.exec_query(&sql).await?;
    let sql = "SELECT id FROM lake.db.lost ORDER BY id";
    assert_eq!(query(service, sql).await, rows(&[1, 5]));

    for (table, error) in [
        ("lake.db.orders FOR VERSION AS OF 1", "has no snapshot 1"),
        (
            "lake.db.orders FOR VERSION AS OF 'x'",
            "has no branch or tag 'x'",
        ),
        (
            "lake.db.orders FOR VERSION AS OF 1.5",
            "takes the id of a snapshot",
        ),
        (
            "lake.db.orders FOR TIMESTAMP AS OF DATE '2020-01-01'",
            "has no snapshot as of 2020-01-01",
        ),
        (
            "lake.db.orders FOR TIMESTAMP AS OF 1",
            "takes a date or a timestamp",
        ),
        ("lake.db.orders FOR TIMESTAMP AS OF 'x'", "timestamp"),
        (
            "lake.db.\"orders$refs\" FOR VERSION AS OF 'main'",
            "of the metadata tables",
        ),
        (
            "lake.db.\"orders$history\" FOR VERSION AS OF 'main'",
            "can't be read as of",
        ),
        (
            "system.tables FOR VERSION AS OF 1",
            "has to follow the name of an Iceberg table",
        ),
        (
            "lake.db.orders x FOR VERSION AS OF 1",
            "come before the alias",
        ),
    ] {
        let message = query_error(service, &format!("SELECT * FROM {}", table)).await;
        assert!(message.contains(error), "{}: {}", table, message);
    }
    Ok(())
}

pub async fn iceberg_metadata_tables(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    create_orders(&lake).await;
    let table = lake.table("orders").await;
    let first = table.metadata().current_snapshot().unwrap().snapshot_id();
    let files = lake
        .append("orders", vec![longs([5]), strings(&["Oslo"]), longs([-7])])
        .await;
    lake.delete_positions("orders", &files[0], vec![0]).await;

    let sql = "SELECT content, file_format, record_count, \"partition\"['city_part'], added_snapshot_id = {first} FROM lake.db.\"orders$files\" WHERE content = 0 ORDER BY 4, 5";
    let sql = sql.replace("{first}", &first.to_string());
    assert_eq!(
        query(service, &sql).await,
        rows(&[
            (0, "PARQUET", 1, "Oslo", false),
            (0, "PARQUET", 1, "Oslo", true),
            (0, "PARQUET", 2, "Paris", true),
            (0, "PARQUET", 1, "Rome", true),
        ])
    );
    let sql = format!("SELECT count(*) FROM lake.db.\"orders$files\" WHERE file_path = '{}' AND file_size_in_bytes = {}", files[0].file_path(), files[0].file_size_in_bytes());
    assert_eq!(query(service, &sql).await, rows(&[1]));
    let sql = "SELECT lower_bounds, readable_metrics FROM lake.db.\"orders$files\" WHERE record_count = 2";
    let found = query(service, sql).await;
    let [TableValue::String(bounds), TableValue::String(metrics)] = found[0].as_slice() else {
        panic!("Unexpected {:?}", found);
    };
    assert_eq!(bounds, r#"{"1":"1","2":"Paris","3":"10"}"#);
    let metrics: serde_json::Value = serde_json::from_str(metrics).unwrap();
    assert_eq!(metrics["amount"]["upper_bound"], 20);
    assert_eq!(metrics["city"]["value_count"], 2);
    assert_eq!(metrics["city"]["null_value_count"], 0);
    // A manifest has either data files or delete files.
    let sql = "SELECT content, count(*), sum(added_data_files_count) > 0, sum(added_data_files_count + existing_data_files_count + deleted_data_files_count) > 0, sum(added_delete_files_count), sum(existing_delete_files_count + deleted_delete_files_count) FROM lake.db.\"orders$manifests\" GROUP BY content ORDER BY content";
    assert_eq!(
        query(service, sql).await,
        rows(&[(0, 2, true, true, 0, 0), (1, 1, false, false, 1, 0)])
    );
    // Every column can be returned.
    for (table, columns) in [
        ("manifests", 12),
        ("files", 26),
        ("entries", 6),
        ("all_entries", 6),
        ("partitions", 9),
    ] {
        let sql = format!("SELECT * FROM lake.db.\"orders${}\"", table);
        let all = service.exec_query(&sql).await?;
        assert_eq!(all.get_columns().len(), columns, "{}", table);
        assert!(!all.get_rows().is_empty());
    }

    let sql = "SELECT content, count(*), sum(record_count) FROM lake.db.\"orders$files\" GROUP BY 1 ORDER BY 1";
    assert_eq!(query(service, sql).await, rows(&[(0, 4, 5), (1, 1, 1)]));
    let before = sql.replace("GROUP", &format!("FOR VERSION AS OF {first} GROUP"));
    assert_eq!(query(service, &before).await, rows(&[(0, 3, 4)]));

    let sql = "SELECT status, count(*), count(DISTINCT snapshot_id), max(data_file['record_count']) FROM lake.db.\"orders$entries\" GROUP BY 1";
    assert_eq!(query(service, sql).await, rows(&[(1, 5, 3, 2)]));
    // Snapshots share manifests, and each is there once.
    let sql = "SELECT count(*) FROM lake.db.\"orders$all_entries\"";
    assert_eq!(query(service, sql).await, rows(&[5]));

    let sql = "SELECT \"partition\"['city_part'] city, record_count, file_count, data['id']['min'], data['amount']['min'], data['amount']['max'], data['id']['null_count'], position_delete_record_count + equality_delete_record_count FROM lake.db.\"orders$partitions\" ORDER BY 1";
    assert_eq!(
        query(service, sql).await,
        rows(&[
            ("Oslo", 2, 2, 3, -7, 30, 0, 1),
            ("Paris", 2, 1, 1, 10, 20, 0, 0),
            ("Rome", 1, 1, 4, 40, 40, 0, 0),
        ])
    );
    let sql = "SELECT sum(total_size) = (SELECT sum(file_size_in_bytes) FROM lake.db.\"orders$files\" WHERE content = 0), sum(position_delete_record_count), sum(position_delete_file_count) FROM lake.db.\"orders$partitions\"";
    assert_eq!(query(service, sql).await, rows(&[(true, 1, 1)]));

    let tag = SnapshotRetention::Tag {
        max_ref_age_ms: Some(1000),
    };
    let tag = SnapshotReference::new(first, tag);
    lake.set_ref("orders", "start", tag).await;
    let sql = format!("SELECT name, type, snapshot_id = {first}, max_reference_age_in_ms, min_snapshots_to_keep FROM lake.db.\"orders$refs\" ORDER BY 1");
    assert_eq!(
        query(service, &sql).await,
        vec![
            rows(&[("main", "BRANCH", false, NULL, NULL)]).remove(0),
            rows(&[("start", "TAG", true, 1000, NULL)]).remove(0),
        ]
    );

    // One file for each change of the table, and the first has no snapshot.
    let sql = "SELECT count(*), count(DISTINCT file), count(latest_snapshot_id), max(latest_sequence_number), count(\"timestamp\") FROM lake.db.\"orders$metadata_log_entries\"";
    assert_eq!(query(service, sql).await, rows(&[(5, 5, 4, 3, 5)]));
    let sql = "SELECT file FROM lake.db.\"orders$metadata_log_entries\" ORDER BY \"timestamp\" DESC, file DESC LIMIT 1";
    let table = lake.table("orders").await;
    assert_eq!(
        query(service, sql).await,
        rows(&[table.metadata_location().unwrap()])
    );

    service
        .exec_query(
            "CREATE TABLE lake.db.plain (id bigint) WITH (\"commit.retry.num-retries\" = '7')",
        )
        .await?;
    let sql =
        "SELECT value FROM lake.db.\"plain$properties\" WHERE key = 'commit.retry.num-retries'";
    assert_eq!(query(service, sql).await, rows(&["7"]));
    // A table without snapshots and partitions.
    for (table, count) in [
        ("files", 0),
        ("entries", 0),
        ("all_entries", 0),
        ("partitions", 0),
        ("refs", 0),
        ("metadata_log_entries", 1),
    ] {
        let sql = format!("SELECT count(*) FROM lake.db.\"plain${}\"", table);
        assert_eq!(query(service, &sql).await, rows(&[count]), "{}", table);
    }
    query(service, "INSERT INTO lake.db.plain VALUES (3), (4)").await;
    let sql = "SELECT record_count, data FROM lake.db.\"plain$partitions\"";
    let data = r#"{"id":{"min":3,"max":4,"null_count":0,"nan_count":null}}"#;
    assert_eq!(query(service, sql).await, rows(&[(2, data)]));
    lake.delete_equal("plain", 1, longs([3])).await;
    let sql = "SELECT record_count, equality_delete_record_count, equality_delete_file_count, position_delete_file_count FROM lake.db.\"plain$partitions\"";
    assert_eq!(query(service, sql).await, rows(&[(2, 1, 1, 0)]));
    let sql = "SELECT equality_ids FROM lake.db.\"plain$files\" WHERE content = 2";
    assert_eq!(query(service, sql).await, rows(&["[1]"]));

    // Files from before the type of a column and the partitions changed.
    let int = Type::Primitive(PrimitiveType::Int);
    lake.create_table(
        "events",
        vec![("id", int.clone()), ("kind", string())],
        Some(("id", Transform::Identity)),
    )
    .await;
    lake.create_table("numbers", vec![("id", int)], None).await;
    lake.append("events", vec![longs([7]), strings(&["old"])])
        .await;
    lake.append("numbers", vec![longs([7])]).await;
    lake.change_columns("events", vec![(1, "id", long()), (2, "kind", string())])
        .await;
    lake.change_columns("numbers", vec![(1, "id", long())])
        .await;
    lake.change_partitions("events", 2, "kind_start", Transform::Truncate(2))
        .await;
    lake.append("events", vec![longs([5_000_000_000]), strings(&["new"])])
        .await;
    lake.append("numbers", vec![longs([5_000_000_000])]).await;
    let columns = "\"partition\"['id_part'], \"partition\"['kind_start']";
    let sql = format!("SELECT spec_id, {columns} FROM lake.db.\"events$files\" ORDER BY 1");
    let old = rows(&[(0, 7, NULL)]).remove(0);
    let new = rows(&[(1, NULL, "ne")]).remove(0);
    assert_eq!(query(service, &sql).await, vec![old, new]);
    let sql = format!(
        "SELECT data['id']['min'], {columns} FROM lake.db.\"events$partitions\" ORDER BY 1"
    );
    let old = rows(&[(7, 7, NULL)]).remove(0);
    let new = rows(&[(5_000_000_000, NULL, "ne")]).remove(0);
    assert_eq!(query(service, &sql).await, vec![old, new]);
    let sql = "SELECT data['id']['min'], data['id']['max'] FROM lake.db.\"numbers$partitions\"";
    assert_eq!(query(service, sql).await, rows(&[(7, 5_000_000_000)]));

    let date = Type::Primitive(PrimitiveType::Date);
    lake.create_table("days", vec![("day", date)], None).await;
    lake.append("days", vec![Arc::new(Date32Array::from(vec![19000]))])
        .await;
    let timestamp = Type::Primitive(PrimitiveType::Timestamp);
    lake.change_columns("days", vec![(1, "day", timestamp)])
        .await;
    let later = TimestampMicrosecondArray::from(vec![19001 * 86_400_000_000 + 1_000_000]);
    lake.append("days", vec![Arc::new(later)]).await;
    let sql = "SELECT CAST(data['day']['min'] AS VARCHAR), CAST(data['day']['max'] AS VARCHAR) FROM lake.db.\"days$partitions\"";
    assert_eq!(
        query(service, sql).await,
        rows(&[("2022-01-08T00:00:00", "2022-01-09T00:00:01")])
    );

    // A version keeps the partitions by a column that was dropped after it.
    let table = lake.table("events").await;
    let latest = table.metadata().current_snapshot().unwrap();
    let first = latest.parent_snapshot_id().unwrap();
    lake.change_columns("events", vec![(2, "kind", string())])
        .await;
    let sql = "SELECT \"partition\" FROM lake.db.\"events$partitions\" ORDER BY 1";
    let now = r#"{"kind_start":null}"#;
    assert_eq!(query(service, sql).await.len(), 2);
    assert!(query(service, sql).await.contains(&rows(&[now]).remove(0)));
    let sql = format!("SELECT \"partition\"['id_part'] FROM lake.db.\"events$partitions\" FOR VERSION AS OF {first}");
    assert_eq!(query(service, &sql).await, rows(&[7]));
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
    Ok(())
}

pub async fn iceberg_information_schema(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    let nested = NamespaceIdent::from_strs(["sales", "eu"]).unwrap();
    lake.create_namespace(&["sales"]).await;
    lake.create_namespace(&["sales", "eu"]).await;
    lake.create_table_in(&nested, "Orders", vec![("Id", long())], None)
        .await;
    lake.create_table_in(&nested, "refunds", vec![("id", long())], None)
        .await;

    assert_eq!(
        query(
            service,
            "SELECT schema_name FROM lake.information_schema.schemata ORDER BY 1"
        )
        .await,
        rows(&["db", "sales", "sales.eu"])
    );
    assert_eq!(
        query(
            service,
            "SELECT table_schema, table_name FROM lake.information_schema.tables ORDER BY 1, 2"
        )
        .await,
        rows(&[("sales.eu", "Orders"), ("sales.eu", "refunds")])
    );
    assert_eq!(
        query(
            service,
            "SELECT * FROM lake.information_schema.columns ORDER BY 2"
        )
        .await,
        rows(&[
            ("sales.eu", "Orders", "Id", "bigint"),
            ("sales.eu", "refunds", "id", "bigint"),
        ])
    );

    // Only the tables that a query asks for are loaded.
    create_orders(&lake).await;
    let loads = lake.server.loads("db", "orders");
    assert_eq!(
        query(
            service,
            "SELECT column_name FROM lake.information_schema.columns \
             WHERE (table_schema = 'sales.eu' AND table_name = 'refunds') \
             OR (table_schema = 'missing' AND table_name = 'orders')"
        )
        .await,
        rows(&["id"])
    );
    assert_eq!(lake.server.loads("db", "orders"), loads);

    // New tables are listed at once, and only next to the tables of their source.
    let count = "SELECT count(*) FROM lake.information_schema.tables";
    assert_eq!(query(service, count).await, rows(&[3]));
    lake.create_table_in(&nested, "returns", vec![("id", long())], None)
        .await;
    assert_eq!(query(service, count).await, rows(&[4]));
    assert_eq!(
        query(
            service,
            "SELECT count(*) FROM information_schema.tables WHERE table_name = 'refunds'"
        )
        .await,
        rows(&[0])
    );

    assert_eq!(
        query(service, "SELECT name, type FROM system.sources").await,
        rows(&[("lake", "iceberg")])
    );
    let message = query_error(service, "SELECT * FROM lake.information_schema.triggers").await;
    assert!(message.contains("not found"), "{}", message);
    Ok(())
}

pub async fn iceberg_information_schema_failures(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    create_orders(&lake).await;
    lake.create_table("broken", vec![("id", long())], None)
        .await;
    lake.create_namespace(&["db", "nested"]).await;
    let schemata = "SELECT schema_name FROM lake.information_schema.schemata ORDER BY 1";
    let tables = "SELECT table_name FROM lake.information_schema.tables ORDER BY 1";
    let failure = "Unable to list iceberg source 'lake'";

    // A table that can't be read doesn't hide the others.
    lake.server.refuse("/v1/namespaces/db/tables/broken", 500);
    assert_eq!(
        query(
            service,
            "SELECT DISTINCT table_name FROM lake.information_schema.columns"
        )
        .await,
        rows(&["orders"])
    );
    assert_eq!(query(service, tables).await, rows(&["broken", "orders"]));
    lake.server.refuse("/v1/namespaces/db/tables/broken", 429);
    let message = query_error(service, "SELECT * FROM lake.information_schema.columns").await;
    assert!(message.contains(failure), "{}", message);
    lake.server.accept_all();

    // Catalogs with a single level of namespaces refuse to list the next one.
    let nested = "/v1/namespaces?parent=db";
    assert_eq!(query(service, schemata).await, rows(&["db", "db.nested"]));
    lake.server.refuse(nested, 400);
    assert_eq!(query(service, schemata).await, rows(&["db"]));

    // Other failures must not pass for an empty list.
    for url in [nested, "/v1/namespaces", "/v1/namespaces/db/tables"] {
        lake.server.accept_all();
        lake.server.refuse(url, 503);
        let message = query_error(service, tables).await;
        assert!(message.contains(failure), "{}: {}", url, message);
    }
    lake.server.accept_all();

    // A namespace without access is left out, unless there is nothing else.
    let (first, second) = (
        "/v1/namespaces/db/tables",
        "/v1/namespaces/db%1Fnested/tables",
    );
    lake.server.refuse(second, 403);
    assert_eq!(query(service, tables).await, rows(&["broken", "orders"]));
    lake.server.refuse(first, 403);
    let message = query_error(service, tables).await;
    assert!(message.contains(failure), "{}", message);
    lake.server.accept_all();

    // Some catalogs can't tell whether a namespace exists.
    let filtered = "SELECT table_name FROM lake.information_schema.tables \
                    WHERE table_schema IN ('db', 'missing', 'information_schema') ORDER BY 1";
    lake.server.refuse("/v1/namespaces/db", 405);
    assert_eq!(query(service, filtered).await, rows(&["broken", "orders"]));
    lake.server.refuse("/v1/namespaces/db", 503);
    let message = query_error(service, filtered).await;
    assert!(message.contains(failure), "{}", message);
    lake.server.accept_all();

    // Other engines can create what queries here can't read.
    lake.create_namespace(&["information_schema"]).await;
    lake.create_namespace(&["with.dot"]).await;
    lake.create_namespace(&["with/slash"]).await;
    lake.create_table_in(
        &NamespaceIdent::new("information_schema".to_string()),
        "events",
        vec![("id", long())],
        None,
    )
    .await;
    // Its tables can't be asked for, which must not hide those of others.
    assert_eq!(
        query(service, schemata).await,
        rows(&["db", "db.nested", "with/slash"])
    );
    for tables in [tables, filtered] {
        assert_eq!(query(service, tables).await, rows(&["broken", "orders"]));
    }

    // The built-in catalog lists tables without the storage, but their columns are only there.
    let warehouse = tempfile::tempdir()?;
    let url = format!("file://{}", warehouse.path().display());
    for statement in [
        &format!("CREATE SOURCE OR UPDATE own AS 'iceberg' VALUES (type = 'cubestore', warehouse = '{url}')"),
        "CREATE SCHEMA own.sales",
        "CREATE TABLE own.sales.orders (id bigint)",
    ] {
        service.exec_query(statement).await?;
    }
    let columns = "SELECT column_name FROM own.information_schema.columns ORDER BY 1";
    assert_eq!(query(service, columns).await, rows(&["id"]));
    // A table without its files doesn't stop the listing of the others.
    query(service, "CREATE TABLE own.sales.broken (x int)").await;
    assert_eq!(query(service, columns).await, rows(&["id", "x"]));
    for entry in std::fs::read_dir(warehouse.path().join("sales"))? {
        let entry = entry?;
        if entry.file_name().to_string_lossy().starts_with("broken-") {
            std::fs::remove_dir_all(entry.path())?;
        }
    }
    assert_eq!(query(service, columns).await, rows(&["id"]));
    query(service, "DROP TABLE own.sales.broken").await;
    warehouse.close()?;
    assert_eq!(
        query(
            service,
            "SELECT table_name FROM own.information_schema.tables"
        )
        .await,
        rows(&["orders"])
    );
    let message = query_error(service, columns).await;
    assert!(
        message.contains("Unable to list iceberg source 'own'"),
        "{}",
        message
    );

    // A source whose catalog is gone can be replaced.
    lake.server.refuse("/v1/namespaces", 503);
    service
        .exec_query(
            "CREATE SOURCE OR UPDATE lake AS 'iceberg' VALUES (type = 'cubestore', warehouse = 'file:///tmp/unused')",
        )
        .await?;
    assert_eq!(
        query(
            service,
            "SELECT count(*) FROM lake.information_schema.tables"
        )
        .await,
        rows(&[0])
    );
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

    first.create_source(service, "other_lake").await;
    let both = "SELECT count(*) FROM other_lake.db.orders JOIN lake.db.orders ON other_lake.db.orders.id = lake.db.orders.id";
    assert_eq!(query(service, both).await, rows(&[4]));

    let created = service
        .exec_query(
            "CREATE SOURCE OR UPDATE secret AS 'iceberg' VALUES (type = 'rest', uri = 'http://127.0.0.1:1', token = 'hidden')",
        )
        .await?;
    assert!(!format!("{:?}", created).contains("hidden"));
    let message = query_error(
        service,
        "CREATE SOURCE OR UPDATE \"my.lake\" AS 'iceberg' VALUES (type = 'rest', uri = 'http://127.0.0.1:1')",
    )
    .await;
    assert!(message.contains("can't have a dot"), "{}", message);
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
    const ROWS: i64 = 100_000;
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
    let sql = "SELECT count(*), sum(rn) FROM (SELECT n, row_number() OVER (ORDER BY text, n) rn FROM lake.db.wide) t WHERE n + 1 = rn";
    let sorted = plan(service, sql).await;
    // Workers of a cluster have a limit each, and sort less than that.
    if !sorted.contains("DistributedExec") {
        assert!(spilled(&sorted), "{}", sorted);
    }
    assert_eq!(
        query(service, sql).await,
        rows(&[(total, total * (total + 1) / 2)])
    );

    // The first of these limits leaves few enough rows to keep them in memory.
    for limit in [2000, total * 3 / 4] {
        let sql = format!(
            "SELECT count(*), min(n), sum(length(text)) FROM \
             (SELECT n, text FROM lake.db.wide ORDER BY text DESC LIMIT {}) t",
            limit
        );
        let expected = rows(&[(limit, total - limit, limit * 200)]);
        assert_eq!(query(service, &sql).await, expected);
    }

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
pub(super) fn spilled(plan: &str) -> bool {
    plan.split("spill_count=")
        .skip(1)
        .any(|s| !s.starts_with('0'))
}

/// Rows of a partition can come at any time, in any number of batches.
pub async fn iceberg_insert_into_partitions(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    lake.create_table("visits", vec![("id", long()), ("city", string())], None)
        .await;
    for file in 0..20 {
        let ids = (0..10).map(|i| file * 10 + i).collect::<Vec<_>>();
        let cities = ids
            .iter()
            .map(|id| ["Oslo", "Rome", "Bern"][*id as usize % 3]);
        let cities = cities.collect::<Vec<_>>();
        lake.append("visits", vec![longs(ids), strings(&cities)])
            .await;
    }
    let read = |table: &str| format!("SELECT id, city FROM lake.db.{} ORDER BY id", table);
    let expected = query(service, &read("visits")).await;
    assert_eq!(expected.len(), 200);

    query(
        service,
        "CREATE TABLE lake.db.by_city PARTITION BY (city) AS SELECT * FROM lake.db.visits",
    )
    .await;
    assert_eq!(query(service, &read("by_city")).await, expected);
    query(
        service,
        "CREATE TABLE lake.db.by_id (id bigint, city text) PARTITION BY (truncate(25, id))",
    )
    .await;
    assert_eq!(
        query(
            service,
            "INSERT INTO lake.db.by_id SELECT * FROM lake.db.visits"
        )
        .await,
        rows(&[200])
    );
    assert_eq!(query(service, &read("by_id")).await, expected);

    // New versions of rows are written in the same way. Each partition of the table has one file.
    for (table, partitions) in [("by_city", 3), ("by_id", 8)] {
        assert_eq!(lake.files(table).await.len(), partitions, "{}", table);
        let sql = format!("UPDATE lake.db.{} SET city = city WHERE id >= 0", table);
        assert_eq!(query(service, &sql).await, rows(&[200]));
        assert_eq!(query(service, &read(table)).await, expected);
        assert_eq!(lake.files(table).await.len(), partitions, "{}", table);
    }

    // Partitions that begin and end in the middle of a batch.
    lake.create_table("many", vec![("id", long())], None).await;
    for file in 0..8 {
        let ids = (0..20_000).map(|n| n * 8 + file);
        lake.append("many", vec![longs(ids)]).await;
    }
    let sum = 160_000i64 * 159_999 / 2;
    for (name, partitions) in [("wide", "truncate(10000, id)"), ("hashed", "bucket(4, id)")] {
        let sql = format!(
            "CREATE TABLE lake.db.{} PARTITION BY ({}) AS SELECT id FROM lake.db.many",
            name, partitions
        );
        service.exec_query(&sql).await?;
        let sql = format!("UPDATE lake.db.{} SET id = id + 1", name);
        assert_eq!(query(service, &sql).await, rows(&[160_000]));
        let sql = format!("SELECT count(*), sum(id) FROM lake.db.{}", name);
        assert_eq!(
            query(service, &sql).await,
            rows(&[(160_000, sum + 160_000)])
        );
    }
    Ok(())
}

pub async fn iceberg_decimals(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    service
        .exec_query("CREATE TABLE lake.db.decimals (a decimal(9, 3), b decimal(18, 3), c decimal(19, 3), d decimal(27, 3), e decimal(28, 3), f decimal(38, 3), empty decimal(20, 3))")
        .await?;
    let large = "123456789012345678901234.567";
    query(
        service,
        &format!("INSERT INTO lake.db.decimals (a, b, c, d, e, f) VALUES (1.5, 1.5, 1.5, '{}', '{}', '{}'), (-2.25, -2.25, -2.25, '-{}', '-{}', '-{}')", large, large, large, large, large, large),
    )
    .await;
    let columns = "CAST(a AS VARCHAR), CAST(b AS VARCHAR), CAST(c AS VARCHAR), CAST(d AS VARCHAR), CAST(e AS VARCHAR), CAST(f AS VARCHAR), CAST(empty AS VARCHAR)";
    let negative = format!("-{}", large);
    assert_eq!(
        query(
            service,
            &format!(
                "SELECT {} FROM lake.db.decimals WHERE c > 0 AND d > 0",
                columns
            )
        )
        .await,
        rows(&[("1.500", "1.500", "1.500", large, large, large, NULL)])
    );
    assert_eq!(
        query(
            service,
            &format!(
                "SELECT {} FROM lake.db.decimals WHERE d = CAST('-{}' AS decimal(27, 3))",
                columns, large
            )
        )
        .await,
        rows(&[(
            "-2.250",
            "-2.250",
            "-2.250",
            negative.as_str(),
            negative.as_str(),
            negative.as_str(),
            NULL
        )])
    );
    let files = lake.files("decimals").await;
    for bounds in [files[0].lower_bounds(), files[0].upper_bounds()] {
        // All but the last column, which has no values.
        assert_eq!(bounds.len(), 6);
    }
    service
        .exec_query(
            "CREATE TABLE lake.db.lists AS SELECT make_array(c) AS items FROM lake.db.decimals",
        )
        .await?;
    assert_eq!(
        query(
            service,
            "SELECT CAST(sum(items[1]) AS VARCHAR) FROM lake.db.lists"
        )
        .await,
        rows(&["-0.750"])
    );

    // Other engines can't read the decimals of the files that pre-aggregations have, nor those in
    // the Arrow schema of such files.
    for name in ["decimals", "lists"] {
        for file in lake.files(name).await {
            let metadata = lake.parquet_metadata(&file);
            assert_eq!(metadata.key_value_metadata(), None);
            for column in metadata.schema_descr().columns() {
                assert_ne!(column.physical_type(), PhysicalType::INT96, "{:?}", column);
            }
        }
    }
    Ok(())
}

/// Arrow alone finds the difference of two timestamps, which has no days, less than any day.
pub async fn iceberg_compare_intervals(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let _lake = Lake::connect(service).await;
    query(
        service,
        "CREATE TABLE lake.db.shipments (id bigint, a timestamp, b timestamp)",
    )
    .await;
    // The differences are 60 days, 10 hours and 1 day.
    query(
        service,
        "INSERT INTO lake.db.shipments VALUES \
         (1, TIMESTAMP '2024-03-01 00:00:00', TIMESTAMP '2024-01-01 00:00:00'), \
         (2, TIMESTAMP '2024-01-01 10:00:00', TIMESTAMP '2024-01-01 00:00:00'), \
         (3, TIMESTAMP '2024-01-02 00:00:00', TIMESTAMP '2024-01-01 00:00:00')",
    )
    .await;
    for (filter, ids) in [
        ("a - b < INTERVAL '1 day'", vec![2]),
        ("a - b >= INTERVAL '1 day'", vec![1, 3]),
        ("a - b = INTERVAL '2 month'", vec![1]),
        (
            "a - b BETWEEN INTERVAL '0 days' AND INTERVAL '1 day'",
            vec![2, 3],
        ),
    ] {
        let found = format!("SELECT id FROM lake.db.shipments WHERE {filter} ORDER BY id");
        let ids: Vec<i64> = ids;
        assert_eq!(query(service, &found).await, rows(&ids), "{filter}");
    }
    let joined = "SELECT x.id, y.id FROM lake.db.shipments x JOIN lake.db.shipments y \
        ON x.a - y.a > INTERVAL '1 month' ORDER BY 1, 2";
    assert_eq!(query(service, joined).await, rows(&[(1i64, 2i64), (1, 3)]));
    Ok(())
}

pub async fn iceberg_decimal_numbers(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let _lake = Lake::connect(service).await;
    service
        .exec_query("CREATE TABLE lake.db.numbers (id bigint, a decimal(18, 2), b decimal(38, 20), c decimal(38, 2), d double)")
        .await?;
    // The numbers of the first three columns have more digits than a double, or fewer that a double
    // changes when it is multiplied by the scale.
    let values = [
        (
            "9007199254740993.25",
            "123456.789",
            "1234567890123456789012345678.25",
            "0.30000000000000004",
        ),
        (
            "-9007199254740993.25",
            "-0.12345678901234567891",
            "12345678901234567890123",
            "3.141592653589793",
        ),
        ("0.1", "1e3", "100", "1e300"),
    ];
    for (id, (a, b, c, d)) in values.iter().enumerate() {
        let insert = format!("INSERT INTO lake.db.numbers VALUES ({id}, {a}, {b}, {c}, {d})");
        query(service, &insert).await;
    }
    let selected =
        "SELECT CAST(a AS VARCHAR), CAST(b AS VARCHAR), CAST(c AS VARCHAR) FROM lake.db.numbers";
    let stored = rows(&[
        (
            "9007199254740993.25",
            "123456.78900000000000000000",
            "1234567890123456789012345678.25",
        ),
        (
            "-9007199254740993.25",
            "-0.12345678901234567891",
            "12345678901234567890123.00",
        ),
        ("0.10", "1000.00000000000000000000", "100.00"),
    ]);
    assert_eq!(
        query(service, &format!("{selected} ORDER BY id")).await,
        stored
    );
    let found = "SELECT id FROM lake.db.numbers WHERE";
    for (id, (a, b, c, d)) in values.iter().enumerate() {
        let id = id as i64;
        for filter in [
            format!("a = {a}"),
            format!("{b} = b"),
            format!("c = {c}"),
            format!("d = {d}"),
            format!("a IN ({a}, 5.5)"),
            format!("a BETWEEN {a} AND {a}"),
            format!("a = CAST({a} AS DECIMAL(18, 2)) AND c = CAST({c} AS DECIMAL(38, 2))"),
        ] {
            let sql = format!("{found} {filter}");
            assert_eq!(query(service, &sql).await, rows(&[id]), "{sql}");
        }
    }
    let above = format!("{found} a > 9007199254740993.24 AND a < 9007199254740993.26");
    assert_eq!(query(service, &above).await, rows(&[0_i64]));

    // Nor do they fail because of numbers with many digits after the point.
    for filter in [
        "a > 1e-25",
        "a > 0.3333333333333333333333333 AND c > 0.555",
        "a IN (1, 0.3333333333333333333333333, 9007199254740993.25)",
        "a BETWEEN 1e-25 AND 9007199254740993.2500000000000000000000001 AND c > 1",
        "c > 1234567890123456789012345678.2499999999999 AND c < 1234567890123456789012345678.2500000000001",
    ] {
        let sql = format!("{found} {filter} AND id = 0");
        assert_eq!(query(service, &sql).await, rows(&[0_i64]), "{sql}");
    }
    let negated =
        format!("{found} a = -(9007199254740993.25) AND b = -(+(0.12345678901234567891))");
    assert_eq!(query(service, &negated).await, rows(&[1_i64]));
    let negated_twice = "SELECT CAST(CAST(-(-123456.789) AS DECIMAL(38, 20)) AS VARCHAR) FROM lake.db.numbers LIMIT 1";
    assert_eq!(
        query(service, negated_twice).await,
        rows(&["123456.78900000000000000000"])
    );
    let rolled_up = "SELECT a > 0.5, count(*), count(CASE WHEN a > 0.5 THEN 1 END), count(DISTINCT id) FROM lake.db.numbers GROUP BY ROLLUP (a > 0.5) ORDER BY 2, 3";
    assert_eq!(
        query(service, rolled_up).await,
        rows(&[
            (Some(true), 1_i64, 1_i64, 1_i64),
            (Some(false), 2, 0, 2),
            (None, 3, 1, 3)
        ])
    );

    query(
        service,
        "UPDATE lake.db.numbers SET a = 9007199254740995.75 WHERE a = 9007199254740993.25",
    )
    .await;
    query(
        service,
        "DELETE FROM lake.db.numbers WHERE c = 12345678901234567890123",
    )
    .await;
    assert_eq!(
        query(
            service,
            "SELECT id, CAST(a AS VARCHAR) FROM lake.db.numbers ORDER BY id"
        )
        .await,
        rows(&[(0_i64, "9007199254740995.75"), (2, "0.10")])
    );
    query(service, "MERGE INTO lake.db.numbers AS t USING (SELECT 0 AS id UNION ALL SELECT 5) AS s ON t.id = s.id WHEN MATCHED THEN UPDATE SET a = -9007199254740993.25 WHEN NOT MATCHED THEN INSERT (id, a) VALUES (s.id, (+9007199254740997.75))").await;
    query(service, "INSERT INTO lake.db.numbers (id, a) SELECT DISTINCT id + 1, 9007199254740999.25 FROM lake.db.numbers WHERE id = 5").await;
    query(
        service,
        "INSERT INTO lake.db.numbers (a, id) VALUES (0.25, 7), (9007199254740993.25, 8)",
    )
    .await;
    assert_eq!(
        query(
            service,
            "SELECT id, CAST(a AS VARCHAR) FROM lake.db.numbers ORDER BY id"
        )
        .await,
        rows(&[
            (0_i64, "-9007199254740993.25"),
            (2, "0.10"),
            (5, "9007199254740997.75"),
            (6, "9007199254740999.25"),
            (7, "0.25"),
            (8, "9007199254740993.25"),
        ])
    );

    let product = "SELECT a * 1.0 FROM lake.db.numbers WHERE id = 8";
    assert_eq!(
        query(service, product).await,
        rows(&[9007199254740993.25_f64])
    );
    query(
        service,
        "INSERT INTO lake.db.numbers (id, a, b) VALUES (9, -(9007199254740993.25), -(123456.789))",
    )
    .await;
    let sql = "SELECT CAST(a AS VARCHAR), CAST(b AS VARCHAR) FROM lake.db.numbers WHERE id = 9";
    assert_eq!(
        query(service, sql).await,
        rows(&[("-9007199254740993.25", "-123456.78900000000000000000")])
    );

    // Fits into an unsigned integer only without the sign.
    query(service, "INSERT INTO lake.db.numbers (id, c) VALUES (10, -9999999999999999999), (11, -(9223372036854775809)), (12, 18446744073709551615)").await;
    let sql = "SELECT CAST(c AS VARCHAR) FROM lake.db.numbers WHERE id >= 10 AND c IN (-9999999999999999999, -(9223372036854775809), 18446744073709551615) ORDER BY id";
    assert_eq!(
        query(service, sql).await,
        rows(&[
            "-9999999999999999999.00",
            "-9223372036854775809.00",
            "18446744073709551615.00"
        ])
    );
    let sql =
        "SELECT CAST(a / CAST(0.3 AS DECIMAL(2, 1)) AS VARCHAR) FROM lake.db.numbers WHERE id = 2";
    assert_eq!(query(service, sql).await, rows(&["0.333333"]));

    // The doubles of numbers with an exponent can have other digits.
    query(service, "INSERT INTO lake.db.numbers (id, a, c) VALUES (13, 9.00719925474099325e15, 1e23), (14, -1.23456789012345e14, 1.23456789012345e18)").await;
    let sql = "SELECT CAST(a AS VARCHAR), CAST(c AS VARCHAR) FROM lake.db.numbers WHERE c IN (1e23, 1.23456789012345E+18) AND a IN (9.00719925474099325e15, -1.23456789012345e14) ORDER BY id";
    assert_eq!(
        query(service, sql).await,
        rows(&[
            ("9007199254740993.25", "100000000000000000000000.00"),
            ("-123456789012345.00", "1234567890123450000.00")
        ])
    );
    let mixed = "SELECT id FROM lake.db.numbers WHERE d < 1 AND a IN (d, 1e-25, 0.1)";
    assert!(query(service, mixed).await.is_empty());

    // Types stay: a number with a point is a double.
    assert_eq!(
        query(
            service,
            "SELECT 0.5, 1.0 / 3.0, d * 3.141592653589793 FROM lake.db.numbers WHERE id = 0"
        )
        .await,
        rows(&[(0.5, 1.0 / 3.0, 0.30000000000000004 * 3.141592653589793)])
    );
    Ok(())
}

pub async fn iceberg_insert(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    service
        .exec_query("CREATE TABLE lake.db.orders (id bigint NOT NULL, city text, day date, price decimal(10, 2)) PARTITION BY (city, month(day))")
        .await?;
    assert_eq!(
        query(service, "INSERT INTO lake.db.orders VALUES (1, 'Oslo', '2026-01-05', 1.5), (2, 'Rome', '2026-02-05', 2), (3, 'Oslo', '2026-01-20', 3.25)").await,
        rows(&[3])
    );
    // Columns that are left out are null.
    assert_eq!(
        query(
            service,
            "INSERT INTO lake.db.orders (city, id) VALUES ('Bern', 4)"
        )
        .await,
        rows(&[1])
    );
    let all = "SELECT id, city, CAST(day AS VARCHAR), CAST(price AS VARCHAR) FROM lake.db.orders ORDER BY id";
    let result = query(service, all).await;
    assert_eq!(
        result[..3].to_vec(),
        rows(&[
            (1, "Oslo", "2026-01-05", "1.50"),
            (2, "Rome", "2026-02-05", "2.00"),
            (3, "Oslo", "2026-01-20", "3.25"),
        ])
    );
    assert_eq!(result[3..].to_vec(), rows(&[(4, "Bern", NULL, NULL)]));

    let files = plan(
        service,
        "SELECT * FROM lake.db.orders WHERE city = 'Oslo' AND day < '2026-02-01'",
    )
    .await;
    assert!(files.contains("files=1,"), "{}", files);

    // An insert reads its own table as it was before.
    assert_eq!(
        query(
            service,
            "INSERT INTO lake.db.orders SELECT id + 10, city, day, price FROM lake.db.orders"
        )
        .await,
        rows(&[4])
    );
    assert_eq!(
        query(
            service,
            "INSERT INTO lake.db.orders SELECT * FROM lake.db.orders WHERE id < 0"
        )
        .await,
        rows(&[0])
    );
    assert_eq!(
        query(service, "SELECT count(*) FROM lake.db.orders").await,
        rows(&[8])
    );

    // Whether a value can be NULL depends on the rows, not on the types of the query.
    query(
        service,
        "INSERT INTO lake.db.orders (id, price) SELECT nullif(id, 0) + 90, count(*) FROM lake.db.orders WHERE id = 1 GROUP BY id",
    )
    .await;
    query(
        service,
        "INSERT INTO lake.db.orders SELECT * FROM lake.db.orders WHERE id = 91",
    )
    .await;
    assert_eq!(
        query(
            service,
            "SELECT id, city, CAST(price AS int) FROM lake.db.orders WHERE id > 90"
        )
        .await,
        rows(&[(91, NULL, 1), (91, NULL, 1)])
    );

    // Another writer that commits first is not an error.
    let location = lake.table("orders").await.metadata().location().to_string();
    let directory = Path::new(location.trim_start_matches("file://"));
    let stored = || cleanup_tests::files(directory).len();
    let before = stored();
    lake.server.fail_commits(2);
    query(service, "INSERT INTO lake.db.orders (id) VALUES (100)").await;
    // A data file, its manifest, the list of manifests and the metadata.
    assert_eq!(stored(), before + 4);
    assert_eq!(
        query(service, "SELECT count(*), max(id) FROM lake.db.orders").await,
        rows(&[(11, 100)])
    );
    let (before, snapshot) = (stored(), lake.snapshot("orders").await);
    lake.server.fail_commits(1000);
    let sql = "INSERT INTO lake.db.orders (id) VALUES (101)";
    let message = query_error(service, sql).await;
    assert!(message.contains("repeat the statement"), "{}", message);
    lake.server.fail_commits(0);
    assert_eq!(stored(), before);
    assert_eq!(lake.snapshot("orders").await, snapshot);

    for (sql, error) in [
        ("INSERT INTO lake.db.missing VALUES (1)", "not found"),
        ("INSERT INTO lake.db.orders (nope) VALUES (1)", "nope"),
        (
            "INSERT INTO lake.db.orders (city) VALUES ('Oslo')",
            "Column 'id' of the iceberg table can't be null",
        ),
        (
            "INSERT OVERWRITE lake.db.orders SELECT * FROM lake.db.orders",
            "supports only append inserts",
        ),
    ] {
        let message = query_error(service, sql).await;
        assert!(message.contains(error), "{}: {}", sql, message);
    }
    let nulls = "INSERT INTO lake.db.orders (city) VALUES ('Oslo')";
    let error = service.exec_query(nulls).await.unwrap_err();
    assert_eq!(error.cause, CubeErrorCauseType::User);
    assert_eq!(
        query(service, "SELECT count(*) FROM lake.db.orders").await,
        rows(&[11])
    );
    Ok(())
}

pub async fn iceberg_create_table_as(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    create_orders(&lake).await;

    assert_eq!(
        query(service, "CREATE TABLE lake.db.totals WITH (\"write.parquet.compression-codec\" = 'zstd') PARTITION BY (city) AS SELECT city, sum(amount) total, count(*) orders, CAST('2026-01-01' AS date) at FROM lake.db.orders GROUP BY city").await,
        rows(&[3])
    );
    assert_eq!(
        query(
            service,
            "SELECT city, total, orders FROM lake.db.totals ORDER BY city"
        )
        .await,
        rows(&[("Oslo", 30, 1), ("Paris", 30, 2), ("Rome", 40, 1)])
    );
    let table = lake.table("totals").await;
    assert_eq!(table.metadata().default_partition_spec().fields().len(), 1);
    assert_eq!(
        table.metadata().properties()["write.parquet.compression-codec"],
        "zstd"
    );

    query(service, "CREATE TABLE lake.db.kinds AS SELECT row_number() OVER (ORDER BY id) n, NULL nothing, arrow_cast('2026-01-01T01:00:00+01:00', 'Timestamp(Nanosecond, Some(\"+01:00\"))') at, arrow_cast(city, 'Dictionary(Int32, Utf8)') city FROM lake.db.orders").await;
    assert_eq!(
        query(
            service,
            "SELECT n, nothing, CAST(at AS VARCHAR), city FROM lake.db.kinds ORDER BY n LIMIT 1"
        )
        .await,
        rows(&[(1, NULL, "2026-01-01T00:00:00Z", "Paris")])
    );

    let sql = "INSERT INTO lake.db.totals (city, total) VALUES ('Bern', 5)";
    query(service, sql).await;
    let sql = "SELECT orders FROM lake.db.totals WHERE city = 'Bern'";
    assert_eq!(query(service, sql).await, rows(&[NULL]));

    // Leaves nothing behind when the query fails.
    let sql = "CREATE TABLE lake.db.broken AS SELECT CAST(city AS bigint) n FROM lake.db.orders";
    query_error(service, sql).await;
    let message = query_error(service, "SELECT * FROM lake.db.broken").await;
    assert!(message.contains("not found"), "{}", message);

    // Says so when it can't clean up.
    lake.server.keep_tables(true);
    let message = query_error(service, sql).await;
    assert!(message.contains("Drop it before"), "{}", message);
    lake.server.keep_tables(false);
    query(service, "SELECT * FROM lake.db.broken").await;

    let again = "TABLE IF NOT EXISTS lake.db.totals AS SELECT 1 a";
    query(service, &format!("CREATE {}", again)).await;
    let message = query_error(service, "CREATE TABLE lake.db.totals AS SELECT 1 a").await;
    assert!(message.contains("already exists"), "{}", message);
    assert_eq!(
        query(service, "SELECT count(*) FROM lake.db.totals").await,
        rows(&[4])
    );
    Ok(())
}

pub async fn iceberg_ddl(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;

    service.exec_query("CREATE SCHEMA lake.\"a.b\"").await?;
    service
        .exec_query("CREATE SCHEMA IF NOT EXISTS lake.\"a.b\"")
        .await?;
    service
        .exec_query("CREATE TABLE lake.\"a.b\".t (id int)")
        .await?;
    assert_eq!(
        query(service, "SELECT count(*) FROM lake.\"a.b\".t").await,
        rows(&[0])
    );
    service.exec_query("DROP TABLE lake.\"a.b\".t").await?;
    let message = query_error(service, "DROP TABLE lake.\"a.b\".t").await;
    assert!(message.contains("does not exist"), "{}", message);
    service
        .exec_query("DROP TABLE IF EXISTS lake.\"a.b\".t")
        .await?;
    service.exec_query("DROP SCHEMA lake.\"a.b\"").await?;
    service
        .exec_query("DROP SCHEMA IF EXISTS lake.\"a.b\"")
        .await?;
    query_error(service, "DROP SCHEMA lake.\"a.b\"").await;
    query_error(service, "CREATE TABLE lake.\"a.b\".t (id int)").await;
    for sql in ["CREATE SCHEMA lake.a.b", "DROP SCHEMA lake.a.b"] {
        let message = query_error(service, sql).await;
        assert!(message.contains("quote a namespace"), "{}", message);
    }
    query_error(service, "DROP SCHEMA lake.a, lake.b").await;
    let message = query_error(service, "CREATE SCHEMA lakee.a").await;
    assert!(message.contains("'lakee' is not found"), "{}", message);

    // A wrong name keeps the tables before it.
    create_orders(&lake).await;
    query_error(service, "DROP TABLE lake.db.orders, foo.orders").await;
    query_error(service, "DROP TABLE lake.db.orders, nowhere.db.orders").await;
    query_error(service, "DROP TABLE lake.db.orders, lake.db.missing").await;
    service.exec_query("DROP TABLE lake.db.orders").await?;

    // The catalog deletes the files of a table only when asked to.
    for (drop, purges) in [("", 0), (" PURGE", 1)] {
        create_orders(&lake).await;
        service
            .exec_query(&format!("DROP TABLE lake.db.orders{}", drop))
            .await?;
        assert_eq!(lake.server.purges(), purges, "DROP TABLE{}", drop);
    }

    for (sql, error) in [
        (
            "CREATE TABLE lake.db.t (id int) INDEX i (id)",
            "don't support INDEX",
        ),
        (
            "CREATE TABLE lake.db.t (id int) LOCATION 'http://localhost/a.csv'",
            "don't support LOCATION",
        ),
        (
            "CREATE TABLE foo.t (id int) PARTITION BY (id)",
            "iceberg tables only",
        ),
        (
            "CREATE TABLE lake.db.t (id bigint, city text) PARTITIONED BY (city)",
            "found: PARTITIONED",
        ),
        (
            "CREATE TABLE lake.db.t (id bigint, city text) PARTITION BY (city) WITH (location = 's3://bucket/t')",
            "found: WITH",
        ),
        (
            "CREATE TEMPORARY TABLE lake.db.t (id int)",
            "Unsupported SQL",
        ),
        (
            "CREATE OR REPLACE TABLE lake.db.t (id int)",
            "Unsupported SQL",
        ),
        (
            "CREATE EXTERNAL TABLE lake.db.t (id int) STORED AS PARQUET LOCATION 's3://bucket/t'",
            "found: STORED",
        ),
        (
            "CREATE TABLE lake.db.\"t$snapshots\" AS SELECT 1 a",
            "is reserved",
        ),
    ] {
        let message = query_error(service, sql).await;
        assert!(message.contains(error), "{}: {}", sql, message);
    }
    Ok(())
}

fn parquet_files(dir: &Path) -> usize {
    let entries = std::fs::read_dir(dir).unwrap().map(|e| e.unwrap().path());
    entries
        .map(|path| match path.is_dir() {
            true => parquet_files(&path),
            false => path.extension().is_some_and(|e| e == "parquet") as usize,
        })
        .sum()
}

pub async fn iceberg_built_in_catalog(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let warehouse = tempfile::tempdir()?;
    let create_source = |name: &str| {
        format!(
            "CREATE SOURCE OR UPDATE {} AS 'iceberg' VALUES (type = 'cubestore', warehouse = 'file://{}')",
            name,
            warehouse.path().display()
        )
    };
    service.exec_query(&create_source("own")).await?;
    service.exec_query("CREATE SCHEMA own.sales").await?;
    query_error(service, "CREATE SCHEMA own.sales").await;
    service
        .exec_query("CREATE SCHEMA IF NOT EXISTS own.sales")
        .await?;

    service
        .exec_query("CREATE TABLE own.sales.orders (id bigint, city text) PARTITION BY (city)")
        .await?;
    service
        .exec_query("CREATE TABLE IF NOT EXISTS own.sales.orders (id int)")
        .await?;
    let message = query_error(service, "CREATE TABLE own.sales.orders (id int)").await;
    assert!(message.contains("already exists"), "{}", message);
    query(
        service,
        "INSERT INTO own.sales.orders VALUES (1, 'Oslo'), (2, 'Rome')",
    )
    .await;
    service
        .exec_query("CREATE TABLE own.sales.\"by city/..\" AS SELECT city, count(*) AS n FROM own.sales.orders GROUP BY 1")
        .await?;
    assert_eq!(
        query(
            service,
            "SELECT city, n FROM own.sales.\"by city/..\" ORDER BY 1"
        )
        .await,
        rows(&[("Oslo", 1), ("Rome", 1)])
    );

    let sql = "UPDATE own.sales.orders SET city = 'Bergen' WHERE id = 1";
    assert_eq!(query(service, sql).await, rows(&[1]));
    let sql = "MERGE INTO own.sales.orders o USING (VALUES (1), (3)) s (id) ON o.id = s.id WHEN MATCHED THEN UPDATE SET city = 'Oslo' WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id)";
    assert_eq!(query(service, sql).await, rows(&[2]));
    let sql = "DELETE FROM own.sales.orders WHERE city IS NULL";
    assert_eq!(query(service, sql).await, rows(&[1]));

    // A namespace that exists only as the parent of others is listed, also if a query asks for it.
    service
        .exec_query("CREATE SCHEMA own.\"finance.eu\"")
        .await?;
    assert_eq!(
        query(
            service,
            "SELECT schema_name FROM own.information_schema.schemata WHERE schema_name = 'finance'"
        )
        .await,
        rows(&["finance"])
    );
    for statement in [
        "CREATE SCHEMA own.information_schema",
        "CREATE TABLE own.information_schema.tables (id int)",
    ] {
        let message = query_error(service, statement).await;
        assert!(message.contains("reserved"), "{}", message);
    }

    // Commits that race for the same table all get in.
    tokio::try_join!(
        service.exec_query("INSERT INTO own.sales.orders VALUES (10, 'Bern')"),
        service.exec_query("INSERT INTO own.sales.orders VALUES (11, 'Bern')"),
        service.exec_query("INSERT INTO own.sales.orders VALUES (12, 'Bern')"),
        service.exec_query("INSERT INTO own.sales.orders VALUES (13, 'Bern')"),
    )?;
    assert_eq!(
        query(service, "SELECT count(*), max(id) FROM own.sales.orders").await,
        rows(&[(6, 13)])
    );
    assert_eq!(
        query(
            service,
            "SELECT count(*) FROM own.sales.\"orders$snapshots\""
        )
        .await,
        rows(&[8])
    );
    let sql = "SELECT count(*) FROM own.sales.\"orders$snapshots\" WHERE manifest_list LIKE '%/sales/orders-%'";
    assert_eq!(query(service, sql).await, rows(&[8]));

    let sql = "CREATE TABLE own.sales.newer WITH (\"format-version\" = 3) AS SELECT id FROM own.sales.orders";
    service.exec_query(sql).await?;
    let sql = "INSERT INTO own.sales.newer VALUES (20), (21)";
    assert_eq!(query(service, sql).await, rows(&[2]));
    assert_eq!(count_files(warehouse.path(), ".puffin"), 0);
    let sql = "DELETE FROM own.sales.newer WHERE id = 21";
    assert_eq!(query(service, sql).await, rows(&[1]));
    // Only this version has deletion vectors.
    assert_eq!(count_files(warehouse.path(), ".puffin"), 1);
    let sql = "SELECT count(*), max(id) FROM own.sales.newer";
    assert_eq!(query(service, sql).await, rows(&[(7, 20)]));
    service.exec_query("DROP TABLE own.sales.newer").await?;

    // A table that is written by others can be added by its metadata file.
    let lake = Lake::start().await;
    create_orders(&lake).await;
    let table = lake.table("orders").await;
    let metadata_location = table.metadata_location().unwrap();
    // The catalog of the test doesn't write its metadata files.
    let file = MetadataLocation::from_str(metadata_location).unwrap();
    let written = table.metadata().write_to(table.file_io(), &file).await;
    written.unwrap();
    let add = format!(
        "CREATE TABLE own.sales.added WITH (metadata_location = '{}')",
        metadata_location
    );
    service.exec_query(&add).await?;
    lake.create_source(service, "theirs").await;
    let expected = query(service, "SELECT * FROM theirs.db.orders ORDER BY id").await;
    assert_eq!(
        query(service, "SELECT * FROM own.sales.added ORDER BY id").await,
        expected
    );
    let message = query_error(service, &add).await;
    assert!(message.contains("already exists"), "{}", message);
    // Rows added here go into this table alone.
    let sql = "INSERT INTO own.sales.added SELECT * FROM theirs.db.orders ORDER BY id LIMIT 1";
    query(service, sql).await;
    let mut more = expected.clone();
    more.insert(0, expected[0].clone());
    assert_eq!(
        query(service, "SELECT * FROM own.sales.added ORDER BY id").await,
        more
    );

    // Metadata can go to another place, and back.
    query(service, "CREATE TABLE own.sales.moved (id bigint)").await;
    let elsewhere = format!("'file://{}/elsewhere'", warehouse.path().display());
    for (value, id) in [(elsewhere.as_str(), 30), ("DEFAULT", 31)] {
        let sql = format!(
            "ALTER TABLE own.sales.moved SET PROPERTIES \"write.metadata.path\" = {}",
            value
        );
        query(service, &sql).await;
        let sql = format!("INSERT INTO own.sales.moved VALUES ({})", id);
        assert_eq!(query(service, &sql).await, rows(&[1]));
        let sql = "SELECT max(id) FROM own.sales.moved";
        assert_eq!(query(service, sql).await, rows(&[id]));
    }
    assert_eq!(metadata_files(&warehouse.path().join("elsewhere")), 2);
    query(service, "DROP TABLE own.sales.moved PURGE").await;

    // Tables without a catalog have other names for these files.
    let path = metadata_location.trim_start_matches("file://");
    let without_catalog = Path::new(path).with_file_name("v3.metadata.json");
    std::fs::copy(path, &without_catalog).unwrap();
    let add_v3 = format!(
        "CREATE TABLE own.sales.v3 WITH (metadata_location = 'file://{}')",
        without_catalog.display()
    );
    service.exec_query(&add_v3).await?;
    for _ in 0..2 {
        query(service, &sql.replace("own.sales.added", "own.sales.v3")).await;
    }
    more.insert(0, expected[0].clone());
    assert_eq!(
        query(service, "SELECT * FROM own.sales.v3 ORDER BY id").await,
        more
    );
    service.exec_query("DROP TABLE own.sales.v3").await?;

    let add_there = add.replace("own.sales.added", "theirs.db.added");
    service.exec_query(&add_there).await?;
    assert_eq!(
        query(service, "SELECT * FROM theirs.db.added ORDER BY id").await,
        expected
    );
    let message = query_error(service, &add_there).await;
    assert!(message.contains("already exists"), "{}", message);
    let again = add_there.replace("CREATE TABLE", "CREATE TABLE IF NOT EXISTS");
    service.exec_query(&again).await?;
    let shouted = add.replace("metadata_location", "METADATA_LOCATION");
    let message = query_error(service, &shouted.replace("added", "added (id int)")).await;
    assert!(message.contains("metadata_location"), "{}", message);

    let message = query_error(service, "DROP SCHEMA own.sales").await;
    assert!(message.contains("not empty"), "{}", message);
    service.exec_query("DROP TABLE own.sales.added").await?;
    assert_eq!(
        query(service, "SELECT * FROM theirs.db.orders ORDER BY id").await,
        expected
    );
    service
        .exec_query("DROP TABLE own.sales.\"by city/..\"")
        .await?;
    // Without PURGE, files stay.
    let before = parquet_files(warehouse.path());
    service
        .exec_query("DROP TABLE own.sales.orders PURGE")
        .await?;
    // Two files of the first insert, three of the changes and one of each other insert.
    assert_eq!(parquet_files(warehouse.path()), before - 9);
    service.exec_query("DROP SCHEMA own.sales").await?;

    let message = query_error(
        service,
        "CREATE SOURCE OR UPDATE own AS 'iceberg' VALUES (type = 'cubestore')",
    )
    .await;
    assert!(message.contains("warehouse is required"), "{}", message);
    Ok(())
}

pub async fn iceberg_s3_tables(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    create_orders(&lake).await;
    let source = format!(
        "CREATE SOURCE OR UPDATE buckets AS 'iceberg' VALUES (type = 's3tables', warehouse = 'arn:aws:s3tables:us-east-1:111122223333:bucket/test', uri = '{}', aws_access_key_id = 'id', aws_secret_access_key = 'secret')",
        lake.url
    );
    service.exec_query(&source).await?;
    let create = "CREATE TABLE buckets.db.copy AS SELECT id FROM buckets.db.orders";
    service.exec_query(create).await?;
    let count = "SELECT count(*) FROM buckets.db.copy";
    assert_eq!(query(service, count).await, rows(&[4]));

    // The catalog confirms that a table is still the same, and sends a changed one.
    let before = lake.server.unchanged_loads();
    assert_eq!(query(service, count).await, rows(&[4]));
    assert!(lake.server.unchanged_loads() > before);
    query(service, "INSERT INTO buckets.db.copy VALUES (9)").await;
    assert_eq!(query(service, count).await, rows(&[5]));
    rows_can_be_changed(service, "buckets.db.changed").await?;

    // The service has no views, though its catalog is a REST catalog.
    for sql in [
        "CREATE VIEW buckets.db.v AS SELECT id FROM buckets.db.orders",
        "DROP VIEW buckets.db.v",
    ] {
        let message = query_error(service, sql).await;
        assert!(message.contains("can't keep Iceberg views"), "{}", message);
    }

    // Names don't lead to other tables.
    for name in ["copy?x", "copy#x", "x/../copy", "%63opy", ".."] {
        for (statement, purge) in [("SELECT * FROM", ""), ("DROP TABLE", " PURGE")] {
            let sql = format!("{statement} buckets.db.\"{name}\"{purge}");
            let message = query_error(service, &sql).await;
            assert!(message.contains("meaning in URLs"), "{}", message);
        }
    }

    let message = query_error(service, "DROP TABLE buckets.db.copy").await;
    assert!(message.contains("Add PURGE"), "{}", message);
    assert_eq!(query(service, count).await, rows(&[5]));
    service
        .exec_query("DROP TABLE buckets.db.copy PURGE")
        .await?;
    assert_eq!(lake.server.purges(), 1);

    let create = "CREATE TABLE buckets.db.placed (id bigint) WITH (location = 's3://b/t')";
    let message = query_error(service, create).await;
    assert!(
        message.contains("Remove the option 'location'"),
        "{}",
        message
    );
    let create = "CREATE TABLE buckets.db.parts (id bigint, city text) PARTITION BY (city)";
    service.exec_query(create).await?;
    query(service, "INSERT INTO buckets.db.parts VALUES (1, 'Oslo')").await;
    for alter in ["ADD COLUMN n int", "SET PARTITION BY (bucket(4, id))"] {
        query(service, &format!("ALTER TABLE buckets.db.parts {alter}")).await;
    }
    query(
        service,
        "INSERT INTO buckets.db.parts VALUES (2, 'Oslo', 3)",
    )
    .await;
    let sum = "SELECT sum(id), sum(n) FROM buckets.db.parts";
    assert_eq!(query(service, sum).await, rows(&[(3, 3)]));

    query(service, "ALTER TABLE buckets.db.parts RENAME TO halves").await;
    query(service, "TRUNCATE TABLE buckets.db.halves").await;
    let count = "SELECT count(*) FROM buckets.db.halves";
    assert_eq!(query(service, count).await, rows(&[0]));

    // A failed statement leaves no table, though it can't be dropped without its files.
    let failing =
        "CREATE TABLE buckets.db.failed AS SELECT CAST(city AS bigint) AS n FROM buckets.db.orders";
    query_error(service, failing).await;
    assert_eq!(lake.server.purges(), 2);
    let message = query_error(service, "SELECT * FROM buckets.db.failed").await;
    assert!(message.contains("failed"), "{}", message);
    Ok(())
}

/// Leaves the rows 2 and 5 in a new table.
async fn rows_can_be_changed(service: &dyn SqlClient, table: &str) -> TestResult {
    let create = format!("CREATE TABLE {table} AS SELECT * FROM (VALUES (1), (2), (3)) AS v (id)");
    service.exec_query(&create).await?;
    let delete = format!("DELETE FROM {table} WHERE id = 1");
    assert_eq!(query(service, &delete).await, rows(&[1]));
    let update = format!("UPDATE {table} SET id = 4 WHERE id = 3");
    assert_eq!(query(service, &update).await, rows(&[1]));
    let merge = format!(
        "MERGE INTO {table} AS t USING (VALUES (4), (5)) AS s (id) ON t.id = s.id WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id)"
    );
    assert_eq!(query(service, &merge).await, rows(&[2]));
    let select = format!("SELECT id FROM {table} ORDER BY id");
    assert_eq!(query(service, &select).await, rows(&[2, 5]));
    Ok(())
}

pub fn metadata_files(directory: &Path) -> usize {
    count_files(directory, ".metadata.json")
}

fn files_of_rows(directory: &Path) -> usize {
    count_files(directory, ".parquet")
}

fn count_files(directory: &Path, ending: &str) -> usize {
    let entries = std::fs::read_dir(directory).unwrap();
    let paths = entries.map(|entry| entry.unwrap().path());
    let count = |path: PathBuf| match path.is_dir() {
        true => count_files(&path, ending),
        false => path.to_string_lossy().ends_with(ending) as usize,
    };
    paths.map(count).sum()
}

/// Writes the metadata file of a commit that is based on `current` and changes nothing.
fn following_metadata(current: &str) -> String {
    let path = Path::new(current.trim_start_matches("file://"));
    let mut metadata: serde_json::Value =
        serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let entry = serde_json::json!({
        "metadata-file": current,
        "timestamp-ms": metadata["last-updated-ms"],
    });
    metadata["metadata-log"].as_array_mut().unwrap().push(entry);
    let name = format!("00099-{}.metadata.json", uuid::Uuid::new_v4());
    std::fs::write(path.with_file_name(&name), metadata.to_string()).unwrap();
    format!("{}/{}", current.rsplit_once('/').unwrap().0, name)
}

pub async fn iceberg_hive_catalog(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    for version in [3, 4] {
        let warehouse = tempfile::tempdir()?;
        let (server, uri) = HiveServer::start(version).await;
        hive_catalog_works(service, &uri, warehouse.path()).await?;
        assert_eq!(server.unlocked_changes(), 0);
        assert_eq!(server.held_locks(), 0);

        query(service, "INSERT INTO hive.sales.kept VALUES (2)").await;
        let parameter = |name: &str| server.table_parameter("sales", "kept", name).unwrap();
        assert_eq!(parameter("table_type"), "ICEBERG");
        assert_eq!(parameter("EXTERNAL"), "TRUE");
        assert_ne!(
            parameter("metadata_location"),
            parameter("previous_metadata_location")
        );

        // Other engines find the columns in the metastore, which every change brings up to date.
        let create =
            "CREATE TABLE hive.sales.typed (at timestamp with time zone, price decimal(10, 2))";
        service.exec_query(create).await?;
        let expected = [
            ("at", "timestamp with local time zone"),
            ("price", "decimal(10,2)"),
        ];
        let expected = expected.map(|(name, kind)| (name.to_string(), kind.to_string()));
        assert_eq!(server.columns("sales", "typed"), expected);
        server.remove_columns("sales", "typed");
        query(service, "INSERT INTO hive.sales.typed (price) VALUES (1)").await;
        assert_eq!(server.columns("sales", "typed"), expected);

        let alter = "ALTER TABLE hive.sales.typed ADD COLUMN note varchar FIRST";
        query(service, alter).await;
        let note = ("note".to_string(), "string".to_string());
        assert_eq!(
            server.columns("sales", "typed"),
            [&[note][..], &expected[..]].concat()
        );

        // Another engine that changes the table is waited for.
        let before = server.waits();
        let lock = server.lock("sales", "kept");
        let release = async {
            while server.waits() == before {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(
                query(service, "SELECT count(*) FROM hive.sales.kept").await,
                rows(&[2])
            );
            server.unlock(lock);
        };
        tokio::join!(
            query(service, "INSERT INTO hive.sales.kept VALUES (3)"),
            release
        );
        assert_eq!(
            query(service, "SELECT count(*) FROM hive.sales.kept").await,
            rows(&[3])
        );

        // A lock is found and released if the answer with it got lost.
        server.lose_next("lock", true);
        query(service, "INSERT INTO hive.sales.kept VALUES (4)").await;
        assert_eq!(server.held_locks(), 0);

        // Changes are looked up if the answer to them got lost.
        let alter = match version >= 4 {
            true => "alter_table_req",
            false => "alter_table",
        };
        let count = "SELECT count(*) FROM hive.sales.kept";
        server.lose_next(alter, true);
        query(service, "INSERT INTO hive.sales.kept VALUES (5)").await;
        assert_eq!(query(service, count).await, rows(&[5]));
        server.lose_next("create_table", true);
        query(service, "CREATE TABLE hive.sales.found (id bigint)").await;
        let found = "SELECT count(*) FROM hive.sales.found";
        assert_eq!(query(service, found).await, rows(&[0]));

        server.lose_next(alter, true);
        query(service, "ALTER TABLE hive.sales.found RENAME TO new_name").await;
        let found = "SELECT count(*) FROM hive.sales.new_name";
        assert_eq!(query(service, found).await, rows(&[0]));
        assert_eq!(server.held_locks(), 0);
        // A rename goes on after the commit that it had to wait for.
        query(service, "INSERT INTO hive.sales.new_name VALUES (1)").await;
        let before = server.waits();
        let lock = server.lock("sales", "new_name");
        let commit = async {
            while server.waits() == before {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            server.follow("sales", "new_name", following_metadata);
            server.unlock(lock);
        };
        let rename = "ALTER TABLE hive.sales.new_name RENAME TO waited";
        tokio::join!(query(service, rename), commit);
        let waited = "SELECT count(*) FROM hive.sales.waited";
        assert_eq!(query(service, waited).await, rows(&[1]));
        assert_eq!(server.held_locks(), 0);
        query(service, "TRUNCATE TABLE hive.sales.waited").await;
        let rename = "ALTER TABLE hive.sales.waited RENAME TO new_name";
        query(service, rename).await;
        // One that can still come keeps the lock.
        server.lose_next(alter, false);
        let rename = "ALTER TABLE hive.sales.new_name RENAME TO newer_name";
        let message = query_error(service, rename).await;
        assert!(message.contains("Check which of the names"), "{}", message);
        assert_eq!(query(service, found).await, rows(&[0]));
        assert_eq!(server.held_locks(), 1);
        server.expire_locks();

        server.repeat_next("create_table");
        query(service, "CREATE TABLE hive.sales.repeated (id bigint)").await;
        query(service, "SELECT * FROM hive.sales.repeated").await;

        // If they are not there, they can still come, so their metadata has to stay.
        let files = metadata_files(warehouse.path());
        server.lose_next(alter, false);
        query_error(service, "INSERT INTO hive.sales.kept VALUES (6)").await;
        assert_eq!(query(service, count).await, rows(&[5]));
        assert_eq!(metadata_files(warehouse.path()), files + 1);
        // The next change has to wait until the lost one can't come any more.
        assert_eq!(server.held_locks(), 1);
        server.expire_locks();
        server.lose_next("create_table", false);
        query_error(service, "CREATE TABLE hive.sales.lost (id bigint)").await;
        assert_eq!(metadata_files(warehouse.path()), files + 2);
        assert_eq!(server.held_locks(), 0);

        // A change is also found if another engine has already made the next one.
        let create = "CREATE TABLE hive.sales.followed AS SELECT 1 AS id";
        service.exec_query(create).await?;
        server.follow_next(following_metadata);
        server.lose_next(alter, true);
        query(service, "INSERT INTO hive.sales.followed VALUES (2)").await;
        let followed = "SELECT count(*) FROM hive.sales.followed";
        assert_eq!(query(service, followed).await, rows(&[2]));
        let location = |name| server.table_parameter("sales", "followed", name).unwrap();
        assert!(location("metadata_location").contains("/00099-"));
        let own = location("previous_metadata_location");
        assert!(Path::new(own.trim_start_matches("file://")).exists());
        assert_eq!(server.held_locks(), 0);

        rows_can_be_changed(service, "hive.sales.changed").await?;
        assert_eq!(server.held_locks(), 0);
        let update = "UPDATE hive.sales.changed SET id = id + 10";
        let sum = "SELECT sum(id) FROM hive.sales.changed";
        server.lose_next(alter, true);
        assert_eq!(query(service, update).await, rows(&[2]));
        assert_eq!(query(service, sum).await, rows(&[27]));
        // The files of a change that can still come have to stay.
        let files = files_of_rows(warehouse.path());
        server.lose_next(alter, false);
        query_error(service, update).await;
        assert_eq!(query(service, sum).await, rows(&[27]));
        assert!(files_of_rows(warehouse.path()) > files);
        server.expire_locks();

        // Hive 4 can tell on its own if another commit was faster.
        let without_locks = "WITH (\"engine.hive.lock-enabled\" = 'false')";
        let create = format!("CREATE TABLE hive.sales.free (id bigint) {without_locks}");
        service.exec_query(&create).await?;
        let insert = "INSERT INTO hive.sales.free VALUES (1)";
        if version >= 4 {
            server.overtake_next();
            query(service, insert).await;
            assert_eq!(server.unlocked_changes(), 2);
            let inserts = [insert; 4].map(|sql| service.exec_query(sql));
            futures::future::try_join_all(inserts).await?;
            let count = "SELECT count(*) FROM hive.sales.free";
            assert_eq!(query(service, count).await, rows(&[5]));
            // It can also refuse a change that it has already made.
            server.repeat_next("alter_table_req");
            query(service, insert).await;
            assert_eq!(query(service, count).await, rows(&[6]));

            // A source can turn the locks off, and a table can turn them on again.
            let source = format!(
                "CREATE SOURCE OR UPDATE hive_free AS 'iceberg' VALUES (type = 'hive', uri = '{}', warehouse = 'file://{}', \"iceberg.engine.hive.lock-enabled\" = 'false')",
                uri,
                warehouse.path().display()
            );
            service.exec_query(&source).await?;
            let before = server.unlocked_changes();
            query(service, "INSERT INTO hive_free.sales.kept VALUES (6)").await;
            assert_eq!(server.unlocked_changes(), before + 1);
            let with_locks = "WITH (\"engine.hive.lock-enabled\" = 'true')";
            let create = format!("CREATE TABLE hive_free.sales.locked (id bigint) {with_locks}");
            service.exec_query(&create).await?;
            query(service, "INSERT INTO hive_free.sales.locked VALUES (1)").await;
            assert_eq!(server.unlocked_changes(), before + 1);
        } else {
            let message = query_error(service, insert).await;
            assert!(message.contains("without a lock"), "{}", message);
            assert_eq!(server.unlocked_changes(), 0);
        }

        // The user of the source owns its tables.
        assert_eq!(server.owner("sales", "kept"), "cubestore");
        let source = format!(
            "CREATE SOURCE OR UPDATE hive_etl AS 'iceberg' VALUES (type = 'hive', uri = '{}', warehouse = 'file://{}', \"hive.metastore.username\" = 'etl')",
            uri,
            warehouse.path().display()
        );
        service.exec_query(&source).await?;
        query(service, "CREATE TABLE hive_etl.sales.owned (id bigint)").await;
        assert_eq!(server.owner("sales", "owned"), "etl");

        // Old files go, and new tables stay away from those of others.
        let kept = query(service, "SELECT * FROM hive.sales.kept ORDER BY id").await;
        for procedure in ["expire_snapshots", "remove_orphan_files"] {
            let sql = format!(
                "ALTER TABLE hive.sales.kept EXECUTE {procedure}(retention_threshold => '0s')"
            );
            service.exec_query(&sql).await?;
            let rows = query(service, "SELECT * FROM hive.sales.kept ORDER BY id").await;
            assert_eq!(rows, kept);
        }
        let snapshots = "SELECT count(*) FROM hive.sales.\"kept$snapshots\"";
        assert_eq!(query(service, snapshots).await, rows(&[1]));
        let create = format!(
            "CREATE TABLE hive.sales.taken (id bigint) WITH (location = 'file://{}/sales.db')",
            warehouse.path().display()
        );
        let message = query_error(service, &create).await;
        assert!(message.contains("has files already"), "{}", message);

        // The metastore can name a file that has the location of others.
        let create = "CREATE TABLE hive.sales.moved (id bigint)";
        service.exec_query(create).await?;
        let file = server.table_parameter("sales", "moved", "metadata_location");
        let file = file.unwrap().trim_start_matches("file://").to_string();
        let mut metadata: serde_json::Value = serde_json::from_slice(&std::fs::read(&file)?)?;
        let others = warehouse.path().join("others");
        metadata["location"] = format!("file://{}", others.display()).into();
        std::fs::write(&file, metadata.to_string())?;
        let message = query_error(service, "INSERT INTO hive.sales.moved VALUES (1)").await;
        assert!(message.contains("where its table has its"), "{}", message);
        assert_eq!(metadata_files(&others), 0);
        assert_eq!(server.held_locks(), 0);

        // Tables in other formats are left alone.
        server.add_other_table("sales", "logs");
        for (sql, expected) in [
            (
                "SELECT * FROM hive.sales.logs",
                "only tables of Parquet files",
            ),
            ("DROP TABLE hive.sales.logs", "not an Iceberg table"),
        ] {
            let message = query_error(service, sql).await;
            assert!(message.contains(expected), "{}", message);
        }
        let tables = "SELECT table_name FROM hive.information_schema.tables WHERE table_name IN ('kept', 'logs')";
        assert_eq!(query(service, tables).await, rows(&["kept"]));
        let columns = "SELECT column_name, data_type FROM hive.information_schema.columns WHERE table_schema = 'sales' AND table_name = 'typed'";
        assert_eq!(
            query(service, columns).await,
            rows(&[
                ("note", "text"),
                ("at", "timestamp"),
                ("price", "decimal(10, 2)")
            ])
        );
    }

    // Runs with real ones too: `thrift://localhost:9083 /warehouse` for each, with commas between
    // them. The directory has to be the same for the metastore and the test.
    let metastores = std::env::var("CUBESTORE_TEST_HIVE_METASTORES").unwrap_or_default();
    for metastore in metastores.split(',').filter(|m| !m.is_empty()) {
        let (uri, warehouse) = metastore.trim().split_once(' ').unwrap();
        hive_catalog_works(service, uri, Path::new(warehouse)).await?;
        service
            .exec_query("DROP TABLE hive.sales.kept PURGE")
            .await?;
        service.exec_query("DROP SCHEMA hive.sales").await?;
    }
    Ok(())
}

/// Leaves the table `hive.sales.kept` with one row.
async fn hive_catalog_works(service: &dyn SqlClient, uri: &str, warehouse: &Path) -> TestResult {
    let source = format!(
        "CREATE SOURCE OR UPDATE hive AS 'iceberg' VALUES (type = 'hive', uri = '{}', warehouse = 'file://{}')",
        uri,
        warehouse.display()
    );
    service.exec_query(&source).await?;
    service.exec_query("CREATE SCHEMA hive.sales").await?;
    let message = query_error(service, "CREATE SCHEMA hive.sales").await;
    assert!(message.contains("already exists"), "{}", message);
    let message = query_error(service, "CREATE SCHEMA hive.\"sales.eu\"").await;
    assert!(message.contains("no namespaces inside"), "{}", message);
    let message = query_error(service, "SELECT * FROM hive.sales.orders").await;
    assert!(message.contains("orders"), "{}", message);

    service
        .exec_query("CREATE TABLE hive.sales.orders (id bigint, city text, at timestamp with time zone, price decimal(10, 2)) PARTITION BY (city)")
        .await?;
    let message = query_error(service, "CREATE TABLE hive.sales.orders (id int)").await;
    assert!(message.contains("already exists"), "{}", message);
    let insert = "INSERT INTO hive.sales.orders (id, city) VALUES";
    query(service, &format!("{insert} (1, 'Oslo'), (2, 'Rome')")).await;
    // Commits that race for the same table all get in.
    let inserts = [10, 11, 12, 13].map(|id| format!("{insert} ({id}, 'Bern')"));
    futures::future::try_join_all(inserts.iter().map(|sql| service.exec_query(sql))).await?;
    assert_eq!(
        query(service, "SELECT count(*), max(id) FROM hive.sales.orders").await,
        rows(&[(6, 13)])
    );
    let sql = "SELECT count(*) FROM hive.sales.\"orders$snapshots\" WHERE manifest_list LIKE '%/sales.db/orders-%'";
    assert_eq!(query(service, sql).await, rows(&[5]));

    service
        .exec_query("CREATE TABLE hive.sales.kept AS SELECT max(id) AS id FROM hive.sales.orders")
        .await?;
    let failing =
        "CREATE TABLE hive.sales.failed AS SELECT CAST(city AS bigint) AS n FROM hive.sales.orders";
    query_error(service, failing).await;
    let message = query_error(service, "DROP TABLE hive.sales.failed").await;
    assert!(message.contains("failed"), "{}", message);

    // The files of a table stay where they are when it gets another name.
    service.exec_query("CREATE SCHEMA hive.archive").await?;
    query(service, "CREATE TABLE hive.sales.old AS SELECT 1 AS id").await;
    let before = parquet_files(warehouse);
    query(service, "ALTER TABLE hive.sales.old RENAME TO older").await;
    let rename = "ALTER TABLE hive.sales.older RENAME TO archive.oldest";
    service.exec_query(rename).await?;
    query_error(service, "SELECT * FROM hive.sales.older").await;
    query(service, "INSERT INTO hive.archive.oldest VALUES (2)").await;
    let sql = "SELECT id FROM hive.archive.oldest ORDER BY id";
    assert_eq!(query(service, sql).await, rows(&[1, 2]));
    let rename = "ALTER TABLE hive.archive.oldest RENAME TO sales.kept";
    let message = query_error(service, rename).await;
    assert!(message.contains("already exists"), "{}", message);
    query(service, "TRUNCATE TABLE hive.archive.oldest").await;
    assert_eq!(query(service, sql).await.len(), 0);
    assert_eq!(parquet_files(warehouse), before + 1);
    query(service, "DROP TABLE hive.archive.oldest PURGE").await;
    assert_eq!(parquet_files(warehouse), before - 1);
    service.exec_query("DROP SCHEMA hive.archive").await?;

    // A table that others wrote can be added by its metadata file.
    let lake = Lake::start().await;
    create_orders(&lake).await;
    let table = lake.table("orders").await;
    let metadata_location = table.metadata_location().unwrap();
    let file = MetadataLocation::from_str(metadata_location).unwrap();
    let written = table.metadata().write_to(table.file_io(), &file).await;
    written.unwrap();
    // The metastore looks for the directory too.
    let add =
        format!("CREATE TABLE hive.sales.added WITH (metadata_location = '{metadata_location}')");
    service.exec_query(&add).await?;
    lake.create_source(service, "theirs").await;
    let expected = query(service, "SELECT * FROM theirs.db.orders ORDER BY id").await;
    let sql = "SELECT * FROM hive.sales.added ORDER BY id";
    assert_eq!(query(service, sql).await, expected);
    service.exec_query("DROP TABLE hive.sales.added").await?;

    let message = query_error(service, "DROP SCHEMA hive.sales").await;
    assert!(message.contains("not empty"), "{}", message);
    let before = parquet_files(warehouse);
    service
        .exec_query("DROP TABLE hive.sales.orders PURGE")
        .await?;
    assert_eq!(parquet_files(warehouse), before - 6);
    let message = query_error(service, "DROP TABLE hive.sales.orders").await;
    assert!(message.contains("orders"), "{}", message);
    Ok(())
}

/// How many tasks of a query ran and how many of them used a kept result.
pub(super) async fn stage_tasks(service: &dyn SqlClient, sql: &str) -> (usize, usize) {
    let plan = plan(service, sql).await;
    (
        scanned(&plan, "materialized_tasks"),
        scanned(&plan, "reused_tasks"),
    )
}

/// How many splits of files a query aggregated apart, and how many such results it reused.
pub(super) async fn stage_splits(service: &dyn SqlClient, sql: &str) -> (usize, usize) {
    let plan = plan(service, sql).await;
    (
        scanned(&plan, "materialized_splits"),
        scanned(&plan, "reused_splits"),
    )
}

/// Runs a query until all it can use is kept. Files are uploaded after the query returns.
pub(super) async fn keep_stages(service: &dyn SqlClient, sql: &str) {
    for _ in 0..100 {
        let (new, reused) = stage_tasks(service, sql).await;
        if new == 0 && reused > 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("Stages are not kept: {}", plan(service, sql).await);
}

/// Whether queries run on several nodes.
pub(super) fn is_cluster(service: &dyn SqlClient) -> bool {
    matches!(service.prefix(), "cluster" | "cloud")
}

/// Nodes keep what they read from object storage on their disks.
pub async fn iceberg_file_cache(service: Box<dyn SqlClient>) -> TestResult {
    const FILES: i64 = 4;
    const ROWS: i64 = 10_000;

    let service = service.as_ref();
    let storage = S3Server::start();
    let create_source = |name: &str| {
        format!(
            "CREATE SOURCE OR UPDATE {} AS 'iceberg' VALUES (type = 'cubestore', warehouse = 's3://bucket/lake', {})",
            name, storage.options()
        )
    };
    service.exec_query(&create_source("remote")).await?;
    service.exec_query("CREATE SCHEMA remote.db").await?;
    let create = "CREATE TABLE remote.db.visits (id bigint, page bigint)";
    service.exec_query(create).await?;
    let insert = async |file: i64| {
        let (first, last) = (file * ROWS, (file + 1) * ROWS - 1);
        let sql = format!(
            "INSERT INTO remote.db.visits SELECT n, n % 10 FROM generate_series({}, {}) AS t(n)",
            first, last
        );
        query(service, &sql).await;
    };
    for file in 0..FILES {
        insert(file).await;
    }

    // Results of stages can't be reused, because each query computes something else.
    let sum =
        |source: &str, plus: i64| format!("SELECT sum(id + {}) FROM {}.db.visits", plus, source);
    let expected = |files: i64, plus: i64| {
        let count = files * ROWS;
        rows(&[count * (count - 1) / 2 + plus * count])
    };
    storage.take_data_reads();
    assert_eq!(query(service, &sum("remote", 1)).await, expected(FILES, 1));
    let old = storage.take_data_reads();
    assert!(old.len() >= FILES as usize, "{:?}", old);
    // Files get to the disk in the background.
    let mut read = old.clone();
    for plus in 100..120 {
        tokio::time::sleep(Duration::from_millis(500)).await;
        let sql = sum("remote", plus);
        assert_eq!(query(service, &sql).await, expected(FILES, plus));
        read = storage.take_data_reads();
        if read.is_empty() {
            break;
        }
    }
    assert_eq!(read, HashSet::new());
    let kept = plan(service, &sum("remote", 3)).await;
    assert!(kept.contains("disk_cache_bytes="), "{}", kept);
    assert!(!kept.contains("storage_bytes="), "{}", kept);

    // Only new files are read. With them, a node can take over a few from another one.
    insert(FILES).await;
    storage.take_data_reads();
    let all = expected(FILES + 1, 4);
    assert_eq!(query(service, &sum("remote", 4)).await, all);
    let new = storage.take_data_reads();
    assert!(!new.is_empty());
    let again = new.intersection(&old).count();
    let allowed = if is_cluster(service) {
        old.len() / 2
    } else {
        0
    };
    assert!(again <= allowed, "{:?} {:?}", new, old);

    // The same files with other credentials. They could be of someone who may not read them.
    let sql = create_source("other").replace("'secret'", "'other'");
    service.exec_query(&sql).await?;
    service.exec_query("CREATE SCHEMA other.db").await?;
    let metadata = "SELECT file FROM remote.db.\"visits$metadata_log_entries\" ORDER BY timestamp DESC LIMIT 1";
    let metadata = query(service, metadata).await;
    let TableValue::String(location) = &metadata[0][0] else {
        panic!("Unexpected {:?}", metadata)
    };
    let add = format!(
        "CREATE TABLE other.db.visits WITH (metadata_location = '{}')",
        location
    );
    service.exec_query(&add).await?;
    storage.take_data_reads();
    let all = expected(FILES + 1, 5);
    assert_eq!(query(service, &sum("other", 5)).await, all);
    assert_eq!(storage.take_data_reads(), &old | &new);
    Ok(())
}

/// A query that reads the same several times computes it once.
pub async fn iceberg_shared_stages(service: Box<dyn SqlClient>) -> TestResult {
    const FILES: i64 = 4;
    const ROWS: i64 = 10_000;
    const PAGES: i64 = 1_000;

    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    lake.create_table("visits", vec![("id", long()), ("page", long())], None)
        .await;
    for file in 0..FILES {
        let ids = file * ROWS..(file + 1) * ROWS;
        let pages = ids.clone().map(|n| n % PAGES);
        lake.append("visits", vec![longs(ids), longs(pages)]).await;
    }
    let of_page = FILES * ROWS / PAGES;
    let last = FILES * ROWS - 1;
    // With the files that are read.
    let queries = [
        // Both sides of a join.
        (
            "SELECT count(*), sum(a.c + b.c) FROM p a JOIN p b ON a.page = b.page",
            rows(&[(PAGES, 2 * FILES * ROWS)]),
            FILES,
        ),
        (
            "SELECT count(*), max(last) FROM p WHERE last = (SELECT max(last) FROM p)",
            rows(&[(1, last)]),
            FILES,
        ),
        (
            "SELECT count(*), sum(c) FROM (SELECT c FROM p UNION ALL SELECT c FROM p UNION ALL SELECT last - last FROM p) t",
            rows(&[(3 * PAGES, 2 * FILES * ROWS)]),
            2 * FILES,
        ),
        // One side stops early.
        (
            "SELECT count(*), max(a.c + b.c) FROM (SELECT page, c FROM p LIMIT 3) a JOIN p b ON a.page = b.page",
            rows(&[(3, 2 * of_page)]),
            FILES,
        ),
        // Another condition gives another result.
        (
            "SELECT count(*), sum(b.c) FROM p a JOIN (SELECT page, count(*) c FROM lake.db.visits WHERE id >= 20000 GROUP BY page) b ON a.page = b.page",
            rows(&[(PAGES, FILES * ROWS - 20_000)]),
            FILES + 2,
        ),
    ];
    for (n, (sql, expected, files)) in queries.into_iter().enumerate() {
        // No other query has kept the same.
        let sql = format!("WITH p AS (SELECT page, count(*) c, max(id) last FROM lake.db.visits WHERE id >= -{} GROUP BY page) {}", n, sql);
        let plan = plan(service, &sql).await;
        if is_cluster(service) {
            let has_shared = scanned(&plan, "shared_tasks") > 0;
            assert_eq!(has_shared, !sql.contains(">= 20000"), "{}", plan);
            assert_eq!(scanned(&plan, "files") as i64, files, "{}", plan);
        }
        assert_eq!(query(service, &sql).await, expected, "{}", sql);
        if is_cluster(service) {
            keep_stages(service, &sql).await;
            assert_eq!(query(service, &sql).await, expected, "{}", sql);
        }
    }
    Ok(())
}

/// On a cluster, results of stages are kept for later queries that read the same files.
pub async fn iceberg_stage_cache(service: Box<dyn SqlClient>) -> TestResult {
    const FILES: i64 = 4;
    const ROWS: i64 = 10_000;

    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    lake.create_table("visits", vec![("id", long()), ("page", long())], None)
        .await;
    let append = async |file: i64| {
        let ids = file * ROWS..(file + 1) * ROWS;
        let pages = ids.clone().map(|n| n % 10);
        lake.append("visits", vec![longs(ids), longs(pages)]).await
    };
    let mut files = Vec::new();
    for file in 0..FILES {
        files.extend(append(file).await);
    }

    let sql = "SELECT page, count(*), sum(id) FROM lake.db.visits WHERE id >= 5 GROUP BY page ORDER BY page LIMIT 1";
    let page_0 = |rows: i64| (0, rows, 10 * rows * (rows + 1) / 2);
    let visits = FILES * ROWS / 10;
    let all = rows(&[page_0(visits - 1)]);
    assert_eq!(query(service, sql).await, all);
    if !is_cluster(service) {
        // A query on one node has no stages.
        assert_eq!(stage_tasks(service, sql).await, (0, 0));
        return Ok(());
    }
    keep_stages(service, sql).await;
    assert_eq!(query(service, sql).await, all);
    // The stages below the last one don't run.
    let kept = plan(service, sql).await;
    assert_eq!(scanned(&kept, "files"), 0, "{}", kept);

    // Other steps on top of a stage use its result too.
    let other = "SELECT count(*) FROM (SELECT page, count(*), sum(id) FROM lake.db.visits WHERE id >= 5 GROUP BY page) t";
    assert_eq!(query(service, other).await, rows(&[10]));

    // Aggregates of other rows don't.
    let below = |id: i64| {
        format!("SELECT count(*), sum(c) FROM (SELECT page, count(*) FILTER (WHERE id < {}) c FROM lake.db.visits GROUP BY page) t", id)
    };
    keep_stages(service, &below(20)).await;
    assert_eq!(query(service, &below(20)).await, rows(&[(10, 20)]));
    assert_eq!(query(service, &below(30)).await, rows(&[(10, 30)]));

    // New files and deleted rows.
    append(FILES).await;
    let rows_now = visits + ROWS / 10 - 1;
    let all = rows(&[page_0(rows_now)]);
    // Only the new file is read.
    let (read, reused) = stage_splits(service, sql).await;
    assert!(read == 1 && reused > 0, "{} {}", read, reused);
    assert_eq!(query(service, sql).await, all);
    keep_stages(service, sql).await;
    assert_eq!(query(service, sql).await, all);
    lake.delete_positions("visits", &files[0], vec![10]).await;
    let (page, count, sum) = page_0(rows_now);
    let all = rows(&[(page, count - 1, sum - 10)]);
    // Only the file that lost a row is read again.
    let (read, reused) = stage_splits(service, sql).await;
    assert!(read == 1 && reused > 0, "{} {}", read, reused);
    assert_eq!(query(service, sql).await, all);
    keep_stages(service, sql).await;
    assert_eq!(query(service, sql).await, all);

    // Whatever changes the result isn't shared.
    let other = sql.replace("id >= 5", "id >= 15");
    assert_eq!(stage_tasks(service, &other).await.1, 0);
    assert_eq!(query(service, &other).await, all);
    let other = sql.replace("sum(id)", "max(id)");
    assert_eq!(stage_tasks(service, &other).await.1, 0);
    lake.create_source(service, "copy").await;
    let other = sql.replace("lake.db", "copy.db");
    assert_eq!(stage_tasks(service, &other).await.1, 0);
    // Neither is it when the source gets other credentials, which may not read the same files.
    let change_token = async |token: &str| {
        let source = format!("CREATE SOURCE OR UPDATE copy AS 'iceberg' VALUES (type = 'rest', uri = '{}', token = '{}')", lake.url, token);
        service.exec_query(&source).await.unwrap();
    };
    change_token("a").await;
    keep_stages(service, &other).await;
    change_token("b").await;
    assert_eq!(stage_tasks(service, &other).await.1, 0);
    let other = sql.replace("id >= 5", "id >= 5 AND random() >= 0");
    for _ in 0..3 {
        assert_eq!(stage_tasks(service, &other).await, (0, 0));
    }

    // The start of the year is the same in both queries, the time isn't.
    let other = sql.replace("sum(id)", "max(date_trunc('year', now()))");
    keep_stages(service, &other).await;
    let other = sql.replace("sum(id)", "max(now())");
    for _ in 0..2 {
        assert!(stage_tasks(service, &other).await.0 > 0);
    }

    // The value of a subquery isn't known when the query is planned.
    let all_rows = (FILES + 1) * ROWS - 1;
    let sql = "SELECT count(*) + sum(id * 0) FROM lake.db.visits WHERE id < (SELECT max(n) FROM lake.db.bounds)";
    lake.create_table("bounds", vec![("n", long())], None).await;
    for bound in [5, all_rows + 10] {
        lake.append("bounds", vec![longs([bound])]).await;
        for _ in 0..2 {
            let expected = bound.min(all_rows);
            assert_eq!(query(service, sql).await, rows(&[expected]));
        }
    }

    // Results with as many groups as rows are too large to keep them for each file.
    const MANY: i64 = 250_000;
    lake.create_table("many", vec![("id", long())], None).await;
    let sql = "SELECT count(*), sum(n) FROM (SELECT id % 1000000000 AS k, count(*) AS n FROM lake.db.many GROUP BY 1) t";
    let mut files = 0;
    // Some partitions still have files to read once the first results turn out to be too large.
    for new_files in [12, 1] {
        for _ in 0..new_files {
            let ids = (0..MANY).map(|n| n * 7919);
            lake.append("many", vec![longs(ids)]).await;
        }
        files += new_files;
        let (_, reused) = stage_splits(service, sql).await;
        assert_eq!(reused, 0);
        let expected = rows(&[(MANY, files * MANY)]);
        assert_eq!(query(service, sql).await, expected);
        keep_stages(service, sql).await;
        assert_eq!(query(service, sql).await, expected);
    }

    // Stages that read other stages.
    let sql = "SELECT a.page, count(*) FROM lake.db.visits a JOIN lake.db.visits b ON a.id = b.id + 10 GROUP BY a.page ORDER BY a.page";
    let joined = query(service, sql).await;
    assert_eq!(joined.len(), 10);
    keep_stages(service, sql).await;
    assert_eq!(query(service, sql).await, joined);
    // Steps that set filters for the ones below them.
    for sql in [
        "SELECT min(id), max(id) FROM lake.db.visits",
        "SELECT page, id FROM lake.db.visits ORDER BY id DESC LIMIT 3",
    ] {
        let expected = query(service, sql).await;
        keep_stages(service, sql).await;
        assert_eq!(query(service, sql).await, expected);
    }
    // Each text prefers other workers, which doesn't change the join.
    for count in 0..4 {
        let having = format!("HAVING count(*) > {} ORDER BY a.page", count);
        let by_count = sql.replace("ORDER BY a.page", &having);
        let (_, reused) = stage_tasks(service, &by_count).await;
        assert!(reused > 0, "{}", by_count);
        assert_eq!(query(service, &by_count).await, joined);
    }
    Ok(())
}

/// On a cluster, workers run the scans, joins, aggregates and writes of these queries.
pub async fn iceberg_distributed(service: Box<dyn SqlClient>) -> TestResult {
    const ROWS: i64 = 100_000;
    const FILES: i64 = 6;

    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    for (table, files) in [("sales", FILES), ("clients", 2)] {
        lake.create_table(table, vec![("id", long()), ("client", long())], None)
            .await;
        for file in 0..files {
            let ids = (0..ROWS).map(|n| n * files + file);
            let clients = ids.clone().map(|n| n % 1000);
            lake.append(table, vec![longs(ids), longs(clients)]).await;
        }
    }

    let per_client = "SELECT client, count(*) c, sum(id) s FROM lake.db.sales GROUP BY client";
    let sql = format!("{} ORDER BY client LIMIT 2", per_client);
    let total = ROWS * FILES;
    let count = total / 1000;
    let sum = |client| 1000 * (count * (count - 1) / 2) + client * count;
    let is_cluster = is_cluster(service);
    let distributed = plan(service, &sql).await;
    assert_eq!(distributed.contains("NetworkShuffleExec"), is_cluster);
    assert_eq!(scanned(&distributed, "files"), FILES as usize);
    let first = rows(&[(0, count, sum(0)), (1, count, sum(1))]);
    assert_eq!(query(service, &sql).await, first);

    // Groups by the ids too, instead of holding all of them for each group.
    let sql = "SELECT client % 2, count(*), sum(id), count(DISTINCT id) FROM lake.db.sales GROUP BY 1 ORDER BY 1";
    let distinct = plan(service, sql).await;
    let mut steps = distinct.lines().filter(|l| l.contains("AggregateExec"));
    assert!(
        steps.any(|l| l.contains("aggr=[sum(alias2), sum(alias3), count(alias1)]")),
        "{}",
        distinct
    );
    let half = total / 2;
    let row = |odd| (odd, half, half * (half - 1) + odd * half, half);
    assert_eq!(query(service, sql).await, rows(&[row(0), row(1)]));

    let table = lake.table("sales").await;
    let latest = table.metadata().current_snapshot().unwrap();
    let version = format!(
        "SELECT count(*), sum(id) FROM lake.db.sales FOR VERSION AS OF {}",
        latest.parent_snapshot_id().unwrap()
    );
    let older = plan(service, &version).await;
    assert_eq!(older.contains("DistributedExec"), is_cluster);
    assert_eq!(scanned(&older, "files"), FILES as usize - 1);
    // Without the ids that leave FILES - 1 when divided by FILES.
    let last = ROWS * (ROWS - 1) / 2 * FILES + ROWS * (FILES - 1);
    assert_eq!(
        query(service, &version).await,
        rows(&[(total - ROWS, total * (total - 1) / 2 - last)])
    );

    // A scan of one small file is not worth a trip, whatever the size of a task.
    let small = plan(service, "SELECT count(*) FROM lake.db.clients WHERE id = 0").await;
    assert!(!small.contains("NetworkShuffleExec"), "{}", small);

    // Every sale finds its row in the other table, and half of those rows have no sale.
    let sql = "SELECT count(*), count(s.id), sum(c.id) FROM lake.db.clients c LEFT JOIN (SELECT id * 2 id FROM lake.db.sales) s ON s.id = c.id";
    let joined = plan(service, sql).await;
    assert_eq!(joined.contains("NetworkShuffleExec"), is_cluster);
    let clients = 2 * ROWS;
    assert_eq!(
        query(service, sql).await,
        rows(&[(clients, ROWS, clients * (clients - 1) / 2)])
    );
    // The parts of a union are shared by different numbers of tasks.
    let sql = "SELECT client, sum(c) FROM (SELECT client, count(*) c FROM lake.db.sales GROUP BY client UNION ALL SELECT client, count(*) c FROM lake.db.clients GROUP BY client) t GROUP BY client ORDER BY client LIMIT 1";
    let of_both = count + clients / 1000;
    assert_eq!(query(service, sql).await, rows(&[(0, of_both)]));
    let sql = "SELECT client, count(*) FILTER (WHERE id >= 300000), count(DISTINCT id % 7) FILTER (WHERE id % 7 < 3) FROM lake.db.sales GROUP BY client ORDER BY client LIMIT 1";
    let filtered = plan(service, sql).await;
    assert_eq!(filtered.contains("NetworkShuffleExec"), is_cluster);
    let later = (total - 300_000) / 1000;
    assert_eq!(query(service, sql).await, rows(&[(0, later, 3)]));
    // A function of Cube Store itself, a filter with a subquery and a union.
    let sql = "SELECT sum(n) FROM (SELECT count(*) n FROM lake.db.sales WHERE client = (SELECT min(client) + 1 FROM lake.db.clients) UNION ALL SELECT count(DISTINCT client) FROM lake.db.clients WHERE DATE_ADD(TIMESTAMP '2026-01-01T00:00:00Z', INTERVAL '1 day') > TIMESTAMP '2026-01-01T00:00:00Z' AND id < 500) t";
    assert_eq!(query(service, sql).await, rows(&[count + 500]));

    let sql = format!(
        "CREATE TABLE lake.db.totals PARTITION BY (bucket(4, client)) AS {}",
        per_client
    );
    service.exec_query(&sql).await?;
    let sql = "SELECT count(*), sum(c), min(s) FROM lake.db.totals";
    assert_eq!(query(service, sql).await, rows(&[(1000, total, sum(0))]));
    let sql = "INSERT INTO lake.db.clients SELECT id + 1000000, client FROM lake.db.clients";
    assert_eq!(query(service, sql).await, rows(&[clients]));
    let sql = "SELECT count(*), count(DISTINCT id) FROM lake.db.clients";
    assert_eq!(
        query(service, sql).await,
        rows(&[(2 * clients, 2 * clients)])
    );

    // Every node writes files of its own, one for each of its four threads.
    service
        .exec_query("CREATE TABLE lake.db.copy (id bigint)")
        .await?;
    let sql = "INSERT INTO lake.db.copy SELECT id FROM lake.db.sales";
    assert_eq!(query(service, sql).await, rows(&[total]));
    let copy = plan(service, "SELECT sum(id) FROM lake.db.copy").await;
    let files = scanned(&copy, "files");
    assert_eq!(files > 4, is_cluster, "{} files", files);

    // The time is the same for all rows, wherever they are read.
    let sql =
        "SELECT count(DISTINCT t) FROM (SELECT id, NOW() t FROM lake.db.sales) x WHERE id >= 0";
    assert_eq!(query(service, sql).await, rows(&[1]));

    // Errors of workers reach the client.
    service
        .exec_query("CREATE TABLE lake.db.strict (id bigint NOT NULL)")
        .await?;
    let sql = "INSERT INTO lake.db.strict SELECT nullif(id, 7) FROM lake.db.sales";
    let error = service.exec_query(sql).await.unwrap_err();
    assert!(error.message.contains("can't be null"), "{}", error);
    assert_eq!(error.cause, CubeErrorCauseType::User);
    let message = query_error(service, "SELECT sum(1 / (client - 5)) FROM lake.db.sales").await;
    assert!(message.contains("Divide by zero"), "{}", message);
    Ok(())
}

/// Joins tell the scans of their other side which rows they need.
pub async fn iceberg_join_filters(service: Box<dyn SqlClient>) -> TestResult {
    const ROWS: i64 = 20_000;
    const FILES: i64 = 8;

    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    let names = |ids: &[Option<i64>]| {
        let names = ids.iter().map(|id| Some(format!("name {}", (*id)?)));
        Arc::new(StringArray::from_iter(names)) as ArrayRef
    };
    let append = async |table: &str, ids: Vec<Option<i64>>| {
        let names = names(&ids);
        let ids = Arc::new(Int64Array::from(ids)) as ArrayRef;
        lake.append(table, vec![ids, names]).await
    };
    for table in ["visits", "few", "many", "none", "all", "scattered"] {
        lake.create_table(table, vec![("id", long()), ("name", string())], None)
            .await;
    }
    // Each file has a range of the ids, and a row without one.
    for file in 0..FILES {
        let ids = (file * ROWS..(file + 1) * ROWS).map(Some);
        append("visits", ids.chain([None]).collect()).await;
    }
    let few = [70_001, 70_005, 79_999, 1_000_000];
    append("few", few.into_iter().map(Some).chain([None]).collect()).await;
    // Too many to copy them to all nodes, so both sides move.
    let (from, to) = (3 * ROWS + 100, 5 * ROWS - 100);
    append("many", (from..to).map(Some).chain([None]).collect()).await;

    let joins = [
        // One of the files has them all.
        ("few", 3, FILES - 1),
        ("many", to - from, FILES - 2),
    ];
    for (table, matches, skipped) in joins {
        for on in ["v.id = t.id", "v.id = t.id AND v.name = t.name"] {
            let sql = format!(
                "SELECT count(*), count(v.name) FROM lake.db.visits v JOIN lake.db.{} t ON {}",
                table, on
            );
            let plan = plan(service, &sql).await;
            assert!(plan.contains("join_filters=[id"), "{}", plan);
            let found = scanned(&plan, "skipped_splits") as i64;
            // For two keys, a file has to be out of the range of one of them.
            let is_enough = found == skipped || (on.contains("AND") && found > 0);
            assert!(is_enough, "{}", plan);
            assert_eq!(query(service, &sql).await, rows(&[(matches, matches)]));
        }
        // Names have another order.
        let sql = format!(
            "SELECT count(*), min(v.id) FROM lake.db.visits v JOIN lake.db.{} t ON v.name = t.name",
            table
        );
        let first = if table == "few" { few[0] } else { from };
        let plan = self::plan(service, &sql).await;
        let dropped = ["skipped_splits", "filtered_rows"].map(|name| scanned(&plan, name));
        assert!(dropped.iter().any(|count| *count > 0), "{}", plan);
        assert_eq!(query(service, &sql).await, rows(&[(matches, first)]));

        // NULLs that match each other.
        let sql = format!("SELECT count(*), count(v.id) FROM lake.db.visits v JOIN lake.db.{} t ON v.id IS NOT DISTINCT FROM t.id", table);
        let expected = rows(&[(matches + FILES, matches)]);
        assert_eq!(query(service, &sql).await, expected);

        // Joins that need rows without a match.
        let all = FILES * (ROWS + 1);
        let sql = format!("SELECT count(*), count(t.id) FROM lake.db.visits v LEFT JOIN lake.db.{} t ON v.id = t.id", table);
        assert_eq!(query(service, &sql).await, rows(&[(all, matches)]));
        let sql = format!("SELECT count(*), count(v.id) FROM lake.db.visits v RIGHT JOIN lake.db.{} t ON v.id = t.id", table);
        let of_table = if table == "few" { 5 } else { matches + 1 };
        assert_eq!(query(service, &sql).await, rows(&[(of_table, matches)]));
        let sql = format!("SELECT count(*) FROM lake.db.visits v WHERE NOT EXISTS (SELECT 1 FROM lake.db.{} t WHERE v.id = t.id)", table);
        assert_eq!(query(service, &sql).await, rows(&[all - matches]));
        let sql = format!("SELECT count(*) FROM lake.db.visits v WHERE id IN (SELECT id FROM lake.db.{} t WHERE id > 70001)", table);
        let later = if table == "few" { 2 } else { to - 70_002 };
        assert_eq!(query(service, &sql).await, rows(&[later]));
    }
    let sql = "SELECT count(*) FROM lake.db.visits v JOIN lake.db.none t ON v.id = t.id";
    assert_eq!(query(service, sql).await, rows(&[0]));
    // The other side has all ids, so it's not worth to collect them.
    let sql = "SELECT count(*) FROM lake.db.visits v JOIN lake.db.visits t ON v.id = t.id";
    let plan = plan(service, sql).await;
    assert!(!plan.contains("join_filters"), "{}", plan);
    // The same goes for fewer rows from the whole range, unless a condition drops some of them.
    append("all", (0..=FILES * ROWS).step_by(50).map(Some).collect()).await;
    let sql = "SELECT count(*) FROM lake.db.visits v JOIN lake.db.all t ON v.id = t.id";
    for (condition, matches) in [("", 3200), (" WHERE t.name <> 'name 50'", 3199)] {
        let sql = format!("{}{}", sql, condition);
        let plan = self::plan(service, &sql).await;
        let is_filtered = !condition.is_empty();
        assert_eq!(plan.contains("join_filters"), is_filtered, "{}", plan);
        assert_eq!(query(service, &sql).await, rows(&[matches]));
    }
    // A scan has a condition of its own and a filter.
    let sql = "SELECT count(*), max(v.id) FROM lake.db.visits v JOIN lake.db.few t ON v.id = t.id WHERE v.name <> 'name 70005'";
    let plan = self::plan(service, sql).await;
    let mut scans = plan.lines().filter(|l| l.contains("join_filters=[id]"));
    assert!(scans.any(|l| l.contains("predicate=name")), "{}", plan);
    assert_eq!(query(service, sql).await, rows(&[(2, few[2])]));
    // The key of a join can fail for rows that the condition drops.
    lake.create_table("notes", vec![("id", long()), ("name", string())], None)
        .await;
    let ids = (0..ROWS).map(Some).collect::<Vec<_>>();
    let notes = (0..ROWS).map(|id| match id % 2 {
        0 => format!("{}", 70_000 + id),
        _ => format!("name {}", id),
    });
    let notes = Arc::new(StringArray::from_iter_values(notes)) as ArrayRef;
    lake.append("notes", vec![Arc::new(Int64Array::from(ids)) as _, notes])
        .await;
    for (key, matches) in [
        ("CAST(v.name AS bigint)", 0),
        ("70005 + v.id * 10 / (v.id % 2 - 1)", 1),
        ("CAST(v.name AS bigint) + 1", 3),
    ] {
        let sql = format!("SELECT count(*) FROM lake.db.notes v JOIN lake.db.few t ON {} = t.id WHERE v.id % 2 = 0", key);
        let plan = self::plan(service, &sql).await;
        assert!(!plan.contains("join_filters"), "{}", plan);
        assert_eq!(query(service, &sql).await, rows(&[matches]), "{}", sql);
    }
    // It can't for a wider integer.
    query(
        service,
        "CREATE TABLE lake.db.numbers AS SELECT CAST(id AS int) id FROM lake.db.visits",
    )
    .await;
    let sql = "SELECT count(*) FROM lake.db.numbers v JOIN lake.db.few t ON v.id = t.id";
    let plan = self::plan(service, sql).await;
    assert!(plan.contains("join_filters=[id]"), "{}", plan);
    assert_eq!(query(service, sql).await, rows(&[3]));
    // Workers get the bounds of decimals, also of a precision that needs less than 16 bytes.
    for (table, from) in [("prices", "visits"), ("few_prices", "few")] {
        let sql = format!(
            "CREATE TABLE lake.db.{} AS SELECT CAST(id AS decimal(15, 2)) price, name FROM lake.db.{}",
            table, from
        );
        query(service, &sql).await;
    }
    let sql = "SELECT count(*), max(v.name) FROM lake.db.prices v JOIN lake.db.few_prices t ON v.price = t.price WHERE v.name <> 'name 70005'";
    let plan = self::plan(service, sql).await;
    let mut scans = plan.lines().filter(|l| l.contains("join_filters=[price]"));
    assert!(scans.any(|l| l.contains("predicate=name")), "{}", plan);
    assert_eq!(query(service, sql).await, rows(&[(2, "name 79999")]));
    // Files of other formats, which lack bounds here.
    lake.create_table("mixed", vec![("id", long()), ("name", string())], None)
        .await;
    for (format, from) in [
        (DataFileFormat::Parquet, 69_000),
        (DataFileFormat::Orc, 70_000),
        (DataFileFormat::Avro, 79_900),
    ] {
        let ids = (from..from + 400).map(Some).collect::<Vec<_>>();
        let columns = vec![Arc::new(Int64Array::from(ids.clone())) as _, names(&ids)];
        lake.append_as("mixed", format, columns).await;
    }
    let sql = "SELECT count(*), min(v.name), max(v.id) FROM lake.db.mixed v JOIN lake.db.few t ON v.id = t.id";
    let plan = self::plan(service, sql).await;
    assert_eq!(scanned(&plan, "skipped_splits"), 1, "{}", plan);
    assert_eq!(scanned(&plan, "filtered_rows"), 797, "{}", plan);
    let expected = rows(&[(3, "name 70001", few[2])]);
    assert_eq!(query(service, sql).await, expected);
    // One NULL in the subquery makes NOT IN drop all rows, so a filter has to keep it.
    query(service, "CREATE TABLE lake.db.known (id bigint NOT NULL)").await;
    query(
        service,
        "INSERT INTO lake.db.known VALUES (70001), (1000000)",
    )
    .await;
    for (table, condition, left) in [
        ("known", "", 0),
        ("known", "WHERE name IS NOT NULL", 1),
        ("few", "", 0),
        ("few", "WHERE name IS NOT NULL", 1),
    ] {
        let sql = format!(
            "SELECT count(*) FROM lake.db.{} WHERE id NOT IN (SELECT id FROM lake.db.visits {})",
            table, condition
        );
        let plan = self::plan(service, &sql).await;
        let is_filtered = table == "known";
        assert_eq!(plan.contains("join_filters"), is_filtered, "{}", plan);
        assert_eq!(query(service, &sql).await, rows(&[left]), "{}", sql);
    }
    let sql = "SELECT count(*) FROM lake.db.visits WHERE id NOT IN (SELECT id FROM lake.db.few)";
    assert_eq!(query(service, sql).await, rows(&[0]));
    // A filter goes through the join below.
    let sql = "SELECT count(*), max(v.id) FROM lake.db.visits v JOIN lake.db.many m ON v.id = m.id JOIN lake.db.few f ON m.id = f.id";
    assert_eq!(query(service, sql).await, rows(&[(3, few[2])]));

    // Each node reads this table whole. Its keys, which are too many for a list, get to scans that
    // run on other nodes than the join.
    let ids = (0..FILES * ROWS).step_by(40).map(Some).collect();
    append("scattered", ids).await;
    let sql = "SELECT count(*), sum(v.c) FROM (SELECT id, count(*) c FROM lake.db.visits GROUP BY id) v JOIN lake.db.scattered t ON v.id = t.id WHERE t.name <> 'name 40'";
    let plan = self::plan(service, sql).await;
    assert!(plan.contains("mode=CollectLeft"), "{}", plan);
    let dropped = scanned(&plan, "filtered_rows") as i64;
    assert!(dropped > FILES * ROWS * 9 / 10, "{}", plan);
    assert_eq!(query(service, sql).await, rows(&[(3999, 3999)]));

    // Results of stages depend on the filters that their scans got from other stages.
    let sql = "SELECT count(*), sum(v.c), max(v.id) FROM lake.db.many m JOIN (SELECT id, count(*) c FROM lake.db.visits GROUP BY id) v ON v.id = m.id";
    let mut matches = to - from;
    let mut last = to - 1;
    let mut visits = matches;
    for change in 0..4 {
        match change {
            // Other ids are needed.
            1 => {
                append("many", vec![Some(7 * ROWS)]).await;
                matches += 1;
                visits += 1;
                last = 7 * ROWS;
            }
            // More rows of ids that were needed before, and some that nobody needs.
            2 => {
                append("visits", vec![Some(from), Some(last), Some(5)]).await;
                visits += 2;
            }
            3 => {
                append("few", vec![Some(5)]).await;
            }
            _ => {}
        }
        let expected = rows(&[(matches, visits, last)]);
        assert_eq!(query(service, sql).await, expected);
        if is_cluster(service) {
            keep_stages(service, sql).await;
            assert_eq!(query(service, sql).await, expected);
            // The same steps with other ids.
            let few = sql.replace("db.many", "db.few");
            let of_few = if change == 3 { (4, 5) } else { (3, 3) };
            let expected = rows(&[(of_few.0, of_few.1, 79_999)]);
            assert_eq!(query(service, &few).await, expected);
        }
    }
    if is_cluster(service) {
        // The next run may find other rows at the limit, so what was read for them isn't kept.
        for (limit, is_kept) in [("", true), (" LIMIT 1000", false)] {
            let sql = format!("SELECT count(*), sum(v.c) FROM (SELECT id FROM lake.db.many WHERE id > 0{}) m JOIN (SELECT id, count(*) c FROM lake.db.visits GROUP BY id) v ON v.id = m.id", limit);
            keep_reusable_stages(service, &sql).await;
            let plan = self::plan(service, &sql).await;
            assert_eq!(!plan.contains("join_filters"), is_kept, "{}", plan);
        }
        // Drops the NULLs of the same ids that NOT IN needs.
        let ids = "SELECT id FROM lake.db.visits GROUP BY id";
        let exists = format!("SELECT count(*) FROM lake.db.known k WHERE NOT EXISTS (SELECT 1 FROM ({}) v WHERE v.id = k.id)", ids);
        keep_stages(service, &exists).await;
        assert_eq!(query(service, &exists).await, rows(&[1]));
        let sql = format!(
            "SELECT count(*) FROM lake.db.known WHERE id NOT IN ({})",
            ids
        );
        assert_eq!(query(service, &sql).await, rows(&[0]));
        // The main node runs this join, and the workers would never get its filter.
        let plan = self::plan(service, &sql).await;
        assert!(plan.contains("null_aware"), "{}", plan);
        assert!(!plan.contains("join_filters"), "{}", plan);
    }

    // What is known of the files is that of the version that is read. The current one lacks most of
    // these files, and has another column of this name.
    let table = lake.table("visits").await;
    let metadata = table.metadata();
    let latest = metadata.current_snapshot().unwrap().snapshot_id();
    let first = metadata.snapshots().find(|s| s.sequence_number() == 1);
    let branch = SnapshotRetention::branch(None, None, None);
    let first = SnapshotReference::new(first.unwrap().snapshot_id(), branch);
    lake.set_ref("visits", "main", first).await;
    lake.change_columns("visits", vec![(1, "key", long()), (2, "id", string())])
        .await;
    let sql = format!("SELECT count(*), max(v.id), min(v.id) FROM lake.db.visits FOR VERSION AS OF {} v JOIN lake.db.few t ON v.id = t.id", latest);
    let plan = self::plan(service, &sql).await;
    // All but the file with most ids, that with the 5, and the one that was added later.
    let skipped = FILES as usize - 2;
    assert_eq!(scanned(&plan, "skipped_splits"), skipped, "{}", plan);
    assert_eq!(query(service, &sql).await, rows(&[(5, few[2], 5)]));
    Ok(())
}

/// Runs a query until all that others can use is kept, also if that's nothing.
pub(super) async fn keep_reusable_stages(service: &dyn SqlClient, sql: &str) {
    for _ in 0..20 {
        query(service, sql).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}
