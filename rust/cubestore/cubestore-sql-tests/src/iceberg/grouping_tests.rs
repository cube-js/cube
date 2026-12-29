//! `GROUP BY` with `ROLLUP`, `CUBE` and `GROUPING SETS` of Iceberg tables.

use super::lake::Lake;
use super::tests::{
    is_cluster, keep_stages, long, longs, plan, query, query_error, stage_splits, string,
    TestResult,
};
use crate::rows::{rows, NULL};
use crate::SqlClient;
use cubestore::table::TableValue;
use datafusion::arrow::array::StringArray;
use pretty_assertions::assert_eq;
use std::sync::Arc;

pub async fn iceberg_grouping_sets(service: Box<dyn SqlClient>) -> TestResult {
    const ROWS: i64 = 10_000;

    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    let columns = vec![("year", long()), ("city", string()), ("amount", long())];
    lake.create_table("sales", columns, None).await;
    let append = async |cities: &[Option<&str>]| {
        let years = (0..ROWS).map(|n| 2024 + n % 3);
        let cities = (0..ROWS as usize).map(|n| cities[n / 3 % cities.len()]);
        let cities = Arc::new(StringArray::from_iter(cities));
        lake.append("sales", vec![longs(years), cities, longs(0..ROWS)])
            .await
    };

    // A total is there even if there are no rows.
    let totals = "SELECT year, city, count(*), sum(amount) FROM lake.db.sales WHERE amount >= 0";
    let total = rows(&[(NULL, NULL, 0, NULL)]);
    let with_total = [
        "ROLLUP (year, city)",
        "CUBE (year, city)",
        "GROUPING SETS ((year, city), ())",
    ];
    for grouping in with_total {
        let sql = format!("{totals} GROUP BY {grouping}");
        assert_eq!(query(service, &sql).await, total, "{}", sql);
    }
    let sql = format!("{totals} GROUP BY GROUPING SETS ((year), (city))");
    assert_eq!(query(service, &sql).await.len(), 0);

    // The total of all cities is apart from the rows whose city is not known.
    append(&[Some("Oslo"), None]).await;
    for _ in 0..3 {
        append(&[Some("Paris")]).await;
    }
    let sql = "SELECT coalesce(city, '?') AS name, grouping(city), count(*) FROM lake.db.sales GROUP BY ROLLUP (city) ORDER BY 2, 1";
    let expected = [
        ("?", 0, 4999),
        ("Oslo", 0, 5001),
        ("Paris", 0, 30_000),
        ("?", 1, 40_000),
    ];
    assert_eq!(query(service, sql).await, rows(&expected));

    // Queries that return the same with a `GROUP BY` for each set.
    let both = ("year, city", "GROUP BY year, city");
    let year = ("year, NULL AS city", "GROUP BY year");
    let city = ("NULL AS year, city", "GROUP BY city");
    let all = ("NULL AS year, NULL AS city", "");
    let union = |aggregates: &str, sets: &[(&str, &str)]| {
        let sets = sets.iter().map(|(keys, group_by)| {
            format!("SELECT {keys}, {aggregates} FROM lake.db.sales {group_by}")
        });
        sets.collect::<Vec<_>>().join(" UNION ALL ")
    };
    let sums =
        "count(*) AS n, sum(amount) AS s, avg(amount) AS a, count(DISTINCT amount % 100) AS d";
    let sales = format!("SELECT year, city, {sums} FROM lake.db.sales GROUP BY");
    let of_oslo = "WHERE city = 'Oslo' OR year IS NULL";
    let of_2024 = "WHERE year = 2024";
    let max = "max(amount) AS m";
    let filtered = "count(*) FILTER (WHERE amount % 7 = 0) AS n";
    let queries = [
        (
            format!("{sales} ROLLUP (year, city)"),
            union(sums, &[both, year, all]),
        ),
        (
            format!("{sales} CUBE (year, city)"),
            union(sums, &[both, year, city, all]),
        ),
        (
            format!("{sales} GROUPING SETS ((city), (year), (year))"),
            union(sums, &[city, year, year]),
        ),
        (
            format!("{sales} year, ROLLUP (city, city)"),
            union(sums, &[both, both, year]),
        ),
        (
            format!("{sales} CUBE ((year, city), city)"),
            union(sums, &[both, both, city, all]),
        ),
        (
            format!("SELECT year % 2, city, {max} FROM lake.db.sales GROUP BY ROLLUP (1, 2)"),
            union(max, &[("year % 2, city", "GROUP BY 1, 2"), ("year % 2, NULL", "GROUP BY 1"), all]),
        ),
        // The first 64 sets and the numbers of their two columns fill a byte. The next one is the
        // same in another order.
        (
            format!("{sales} GROUPING SETS ({}(city, year), (city))", "(year, city), ".repeat(64)),
            union(sums, &[[both; 65].as_slice(), &[city]].concat()),
        ),
        (
            format!("SELECT year, city, count(*), grouping(year), CAST(rank() OVER (PARTITION BY grouping(year) ORDER BY count(*)) AS BIGINT) FROM lake.db.sales GROUP BY GROUPING SETS ({}(city, year), (city))", "(year, city), ".repeat(64)),
            format!(
                "SELECT t.* FROM ({}) t CROSS JOIN (SELECT DISTINCT amount % 65 FROM lake.db.sales) copies UNION ALL {}",
                union("count(*), 0, CAST(65 * rank() OVER (ORDER BY count(*)) - 64 AS BIGINT)", &[both]),
                union("count(*), 1, CAST(rank() OVER (ORDER BY count(*)) AS BIGINT)", &[city]),
            ),
        ),
        // One column by two names.
        (
            format!("SELECT s.year AS y, city, {sums} FROM lake.db.sales s GROUP BY city, ROLLUP (s.year, y, 1)"),
            union(sums, &[both, both, both, city]),
        ),
        // `year` is the same in all rows, but it isn't in every set.
        (
            format!("SELECT year, city, amount, count(*) FROM lake.db.sales {of_2024} GROUP BY GROUPING SETS ((year, city, amount), (year, city, amount), (city, amount), (city, amount))"),
            format!("SELECT y.year, t.* FROM (SELECT city, amount, count(*) FROM lake.db.sales {of_2024} GROUP BY city, amount) t CROSS JOIN (SELECT 2024 AS year UNION ALL SELECT 2024 UNION ALL SELECT NULL UNION ALL SELECT NULL) y"),
        ),
        (
            format!("SELECT year, city, {filtered} FROM lake.db.sales GROUP BY ROLLUP (year, city)"),
            union(filtered, &[both, year, all]),
        ),
        // Filters on the groups can't drop rows before they are counted in the totals.
        (
            format!("SELECT * FROM ({sales} ROLLUP (year, city)) t {of_oslo}"),
            format!("SELECT * FROM ({}) t {of_oslo}", union(sums, &[both, year, all])),
        ),
        (
            format!("{sales} ROLLUP (year, city) HAVING grouping(city) = 1 AND count(*) > 10"),
            union(sums, &[year, all]),
        ),
        // The way in which queries usually rank the groups of each level.
        (
            "SELECT year, city, sum(amount), rank() OVER (PARTITION BY grouping(city) + grouping(year) ORDER BY sum(amount)) FROM lake.db.sales GROUP BY ROLLUP (year, city)".to_string(),
            [both, year, all]
                .map(|set| union("sum(amount), rank() OVER (ORDER BY sum(amount))", &[set]))
                .join(" UNION ALL "),
        ),
        // Two of them in one query.
        (
            format!("SELECT a.year, a.city, a.n, b.m FROM ({sales} ROLLUP (year, city)) a JOIN (SELECT city, year, {max} FROM lake.db.sales GROUP BY CUBE (city, year)) b ON a.year = b.year AND a.city = b.city"),
            format!("SELECT year, city, count(*), {max} FROM lake.db.sales WHERE city IS NOT NULL GROUP BY year, city"),
        ),
    ];
    let check = async || {
        for (sql, expected) in &queries {
            let sorted = |sql: &str| format!("SELECT * FROM ({sql}) q ORDER BY 1, 2, 3");
            let expected = query(service, &sorted(expected)).await;
            assert!(!expected.is_empty());
            assert_eq!(query(service, &sorted(sql)).await, expected, "{}", sql);
        }
    };
    check().await;

    let sql = format!("CREATE TABLE lake.db.totals AS {sales} ROLLUP (year, city)");
    service.exec_query(&sql).await?;
    let sql = "SELECT count(*), sum(n) FROM lake.db.totals";
    assert_eq!(query(service, sql).await, rows(&[(13, 120_000)]));
    let sql = "MERGE INTO lake.db.totals t USING (SELECT year, city, count(*) AS n FROM lake.db.sales GROUP BY ROLLUP (1, city)) s ON t.year = s.year AND t.city = s.city WHEN MATCHED THEN UPDATE SET n = 2 * s.n WHEN NOT MATCHED BY SOURCE THEN DELETE";
    assert_eq!(query(service, sql).await, rows(&[13]));
    let sql = "SELECT year, city, n FROM lake.db.totals ORDER BY 1, 2";
    let expected = "SELECT year, city, 2 * count(*) FROM lake.db.sales WHERE city IS NOT NULL GROUP BY year, city ORDER BY 1, 2";
    assert_eq!(query(service, sql).await, query(service, expected).await);
    let sql = "SELECT year, city FROM lake.db.sales GROUP BY year, city GROUPING SETS ((year, city), (year))";
    let message = query_error(service, sql).await;
    assert!(
        message.contains("Columns before GROUPING SETS"),
        "{}",
        message
    );
    let sql = "SELECT year, city FROM lake.db.sales GROUP BY ROLLUP (year, city) LIMIT 5";
    assert_eq!(query(service, sql).await.len(), 5);

    if !is_cluster(service) {
        return Ok(());
    }
    let shuffled = plan(service, &queries[0].0).await;
    assert!(shuffled.contains("NetworkShuffleExec"), "{}", shuffled);
    for (sql, _) in &queries {
        keep_stages(service, sql).await;
    }
    check().await;
    // Only the new file is read, and its rows are in the totals.
    let sums = format!("{totals} GROUP BY ROLLUP (year, city)");
    keep_stages(service, &sums).await;
    append(&[Some("Rome"), Some("Oslo")]).await;
    let (read, reused) = stage_splits(service, &sums).await;
    assert!(read == 1 && reused > 0, "{} {}", read, reused);
    let sum = |rows: Vec<Vec<TableValue>>| rows.into_iter().find(|row| row[0] == TableValue::Null);
    let expected = rows(&[(NULL, NULL, 5 * ROWS, 5 * ROWS * (ROWS - 1) / 2)]);
    assert_eq!(sum(query(service, &sums).await).as_ref(), expected.first());
    check().await;
    // No file has such rows.
    for grouping in with_total {
        let sql = format!("{totals} AND amount < 0 GROUP BY {grouping}");
        for _ in 0..3 {
            assert_eq!(query(service, &sql).await, total, "{}", sql);
        }
    }
    Ok(())
}
