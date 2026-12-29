//! Tables whose data and delete files are not Parquet.

use super::cleanup_tests::{count_files, execute, optimized};
use super::lake::Lake;
use super::tests::{long, longs, plan, query, string, strings, TestResult};
use crate::rows::rows;
use crate::SqlClient;
use cubestore::table::TableValue;
use iceberg::spec::{
    DataContentType, DataFileFormat, FormatVersion, Literal, NestedField, PrimitiveType, Schema,
    Transform, Type,
};
use itertools::Itertools;
use pretty_assertions::assert_eq;

/// Files that Iceberg for Java wrote.
macro_rules! testdata {
    ($name:literal) => {
        include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/testdata/iceberg/",
            $name
        ))
        .as_slice()
    };
}

fn schema(name: &str) -> Schema {
    let schemas = serde_json::from_slice::<serde_json::Value>(testdata!("schemas.json")).unwrap();
    serde_json::from_value(schemas[name].clone()).unwrap()
}

async fn text(service: &dyn SqlClient, sql: &str) -> Vec<String> {
    let rows = query(service, sql).await;
    let rows = rows.iter().map(|row| {
        let values = row.iter().map(|value| match value {
            TableValue::String(s) => s.clone(),
            TableValue::Int(i) => i.to_string(),
            TableValue::Null => "-".to_string(),
            other => format!("{:?}", other),
        });
        values.collect::<Vec<_>>().join("|")
    });
    rows.collect()
}

pub async fn iceberg_file_formats(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    let data = DataContentType::Data;
    for (format, types, evolved, generic) in [
        (
            DataFileFormat::Orc,
            testdata!("types.orc"),
            testdata!("evolved.orc"),
            testdata!("generic.orc"),
        ),
        (
            DataFileFormat::Avro,
            testdata!("types.avro"),
            testdata!("evolved.avro"),
            testdata!("generic.avro"),
        ),
    ] {
        let table = format!("types_{}", format);
        lake.create_table_of(&table, schema("types")).await;
        lake.add_file(&table, data, format, types, 4, None).await;
        let table = format!("lake.db.{}", table);
        let columns = ["r", "d", "dec", "big", "dt", "ts", "tn"];
        let columns = columns
            .map(|c| format!("CAST({} AS VARCHAR)", c))
            .join(", ");
        assert_eq!(
            text(service, &format!("SELECT id, CAST(b AS VARCHAR), i, {}, s, CAST(encode(bin, 'hex') AS VARCHAR) FROM {} ORDER BY id", columns, table)).await,
            [
                "1|true|1|1.5|2.5|12.34|1234567890123456789012345678.0123456789|2026-01-02|2026-01-02T03:04:05.123456Z|2026-07-02T03:04:05.123456|one|01ff",
                "2|false|-1|-1.5|-2.5|-12.34|-1.5000000000|1960-02-29|1960-01-02T03:04:05.123456Z|1960-07-02T03:04:05.999999||",
                "3|-|-|-|-|-|-|-|-|-|-|-",
                "4|true|2147483647|NaN|inf|9999999.99|0.0000000000|0001-01-01|1500-01-01T00:00:00Z|9999-12-31T23:59:59.999999|Žluťoučký 🐎|00",
            ]
        );
        assert_eq!(
            text(
                service,
                &format!(
                    "SELECT id, l, ls, m, mi[arrow_cast(1, 'Int32')], mi[arrow_cast(-7, 'Int32')], st FROM {} ORDER BY id",
                    table
                )
            )
            .await,
            [
                r#"1|[1,null,3]|[{"x":1,"y":"a"},null,{"x":null,"y":"b"}]|{"k":1,"n":null}|x|-|{"a":1,"b":"z","c":{"d":5}}"#,
                r#"2|[]|[]|{}|-|-|{"a":null,"b":null,"c":null}"#,
                "3|-|-|-|-|-|-",
                r#"4|[7]|[{"x":7,"y":null}]|{"":7}|-||{"a":7,"b":"","c":{"d":null}}"#,
            ]
        );
        for (filter, expected) in [
            ("ts < '1970-01-01T00:00:00Z'", "2,4"),
            ("tn > '2026-07-02T03:04:05'", "1,4"),
            ("dt = '1960-02-29'", "2"),
            ("s LIKE 'o%' OR s IS NULL", "1,3"),
            ("i IN (1, -1) AND bin IS NOT NULL", "1,2"),
            ("dec > 13", "4"),
        ] {
            let sql = format!("SELECT id FROM {} WHERE {} ORDER BY id", table, filter);
            assert_eq!(text(service, &sql).await.join(","), expected, "{}", sql);
        }
        assert_eq!(
            query(service, &format!("SELECT count(*) FROM {}", table)).await,
            rows(&[4])
        );

        // Columns got other names and types, and `gone` is a new one with the name of an old one.
        let table = format!("evolved_{}", format);
        lake.create_table_of(&table, schema("evolved")).await;
        lake.add_file(&table, data, format, evolved, 1, None).await;
        assert_eq!(
            text(service, &format!("SELECT first, id, b, CAST(f AS VARCHAR), CAST(dec AS VARCHAR), st, gone FROM lake.db.{} WHERE id < 3000000000 AND f > 1 AND gone IS NULL", table)).await,
            [r#"-|1|10|1.5|1.25|{"w":1,"z":null}|-"#]
        );

        let table = format!("generic_{}", format);
        lake.create_table_of(&table, schema("generic")).await;
        lake.add_file(&table, data, format, generic, 1000, None)
            .await;
        assert_eq!(
            text(service, &format!("SELECT u, CAST(encode(fx, 'hex') AS VARCHAR), CAST(tm AS VARCHAR), name, CAST(dec AS VARCHAR), CAST(at AS VARCHAR) FROM lake.db.{} WHERE id IN (6, 10) ORDER BY id", table)).await,
            [
                "00000000-0000-0006-0000-00000000002a|060102|00:00:06.000006|n6|-494.125|1956-03-04T05:06:07.000006",
                "-|-|-|-|-|-"
            ]
        );
        let count = format!(
            "SELECT count(*), count(name), sum(id) FROM lake.db.{}",
            table
        );
        assert_eq!(query(service, &count).await, rows(&[(1000, 800, 499500)]));
        if format == DataFileFormat::Orc {
            for filter in [
                "id > 999",
                "id IN (-1, 1000) OR name < 'n'",
                "name LIKE 'm%'",
                "at >= '2060-01-01T00:00:00Z'",
            ] {
                let sql = format!("SELECT count(*) FROM lake.db.{} WHERE {}", table, filter);
                let plan = plan(service, &sql).await;
                let mut scans = plan.lines().filter(|l| l.contains("format=iceberg"));
                assert!(scans.all(|l| l.contains("output_rows=0,")), "{}", plan);
            }
        }
        let deletes = DataContentType::EqualityDeletes;
        let names = testdata!("deleted_names.orc");
        lake.add_file(&table, deletes, DataFileFormat::Orc, names, 2, Some(5))
            .await;
        assert_eq!(query(service, &count).await, rows(&[(780, 780, 390360)]));
        let ids = testdata!("deleted_ids.avro");
        lake.add_file(&table, deletes, DataFileFormat::Avro, ids, 20, Some(1))
            .await;
        assert_eq!(query(service, &count).await, rows(&[(765, 765, 388707)]));
    }
    Ok(())
}

/// Rows have the same values in the files that `optimize` writes, whatever the types of columns.
pub async fn iceberg_optimize_formats(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    let formats = [
        (
            DataFileFormat::Orc,
            testdata!("types.orc"),
            testdata!("evolved.orc"),
            testdata!("generic.orc"),
        ),
        (
            DataFileFormat::Avro,
            testdata!("types.avro"),
            testdata!("evolved.avro"),
            testdata!("generic.avro"),
        ),
    ];
    for (format, types, evolved, generic) in formats {
        for (name, file, count, columns) in [
            (
                "types",
                types,
                4,
                "id, CAST(b AS VARCHAR), i, CAST(r AS VARCHAR), CAST(d AS VARCHAR), CAST(dec AS VARCHAR), CAST(big AS VARCHAR), CAST(dt AS VARCHAR), CAST(ts AS VARCHAR), CAST(tn AS VARCHAR), s, CAST(encode(bin, 'hex') AS VARCHAR), l, ls, m, mi[arrow_cast(1, 'Int32')], mi[arrow_cast(-7, 'Int32')], st",
            ),
            (
                "evolved",
                evolved,
                1,
                "id, first, b, CAST(f AS VARCHAR), CAST(dec AS VARCHAR), st, gone",
            ),
            (
                "generic",
                generic,
                1000,
                "id, u, CAST(encode(fx, 'hex') AS VARCHAR), CAST(tm AS VARCHAR), name, CAST(dec AS VARCHAR), CAST(at AS VARCHAR)",
            ),
        ] {
            let name = format!("{}_{}", name, format);
            let table = format!("lake.db.{}", name);
            let columns_of_file = schema(name.split('_').next().unwrap());
            lake.create_table_of(&name, columns_of_file).await;
            for _ in 0..2 {
                let data = DataContentType::Data;
                lake.add_file(&name, data, format, file, count, None).await;
            }
            let sql = format!("SELECT {} FROM {} ORDER BY id", columns, table);
            let before = text(service, &sql).await;
            assert_eq!(before.len() as u64, 2 * count);
            assert_eq!(
                execute(service, &table, "optimize").await,
                optimized(2, 1, 0)
            );
            assert_eq!(count_files(&lake, &name).await, (1, 0));
            assert_eq!(text(service, &sql).await, before);

            // Now with the ids of rows, first from files without them, then from Parquet files.
            lake.upgrade(&name, FormatVersion::V3).await;
            let data = DataContentType::Data;
            lake.add_file(&name, data, format, file, count, None).await;
            let before = text(service, &sql).await;
            execute(service, &table, "optimize").await;
            assert_eq!(count_files(&lake, &name).await, (1, 0));
            assert_eq!(text(service, &sql).await, before);
            let insert = format!("INSERT INTO {} SELECT * FROM {}", table, table);
            query(service, &insert).await;
            let before = text(service, &sql).await;
            let lineage = lake.row_lineage(&name).await;
            assert_eq!(lineage.len() as u64, 6 * count);
            assert_eq!(
                execute(service, &table, "optimize").await,
                optimized(2, 1, 0)
            );
            assert_eq!(text(service, &sql).await, before);
            assert_eq!(lake.row_lineage(&name).await, lineage);
        }
    }

    let table = "lake.db.required";
    service
        .exec_query("CREATE TABLE lake.db.required (id bigint NOT NULL, price decimal(10, 2) NOT NULL, day date) PARTITION BY (month(day), bucket(2, id))")
        .await?;
    for price in ["1.25", "2.50"] {
        let sql = format!("INSERT INTO {} VALUES (1, {}, '2026-01-02')", table, price);
        service.exec_query(&sql).await?;
    }
    let sql =
        "SELECT id, CAST(price AS VARCHAR), CAST(day AS VARCHAR) FROM lake.db.required ORDER BY 2";
    let expected = ["1|1.25|2026-01-02", "1|2.50|2026-01-02"];
    assert_eq!(text(service, sql).await, expected);
    assert_eq!(
        execute(service, table, "optimize").await,
        optimized(2, 1, 0)
    );
    assert_eq!(text(service, sql).await, expected);
    Ok(())
}

pub async fn iceberg_file_format_deletes(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    let formats = [
        DataFileFormat::Orc,
        DataFileFormat::Avro,
        DataFileFormat::Parquet,
    ];
    for (data, deletes) in formats.into_iter().cartesian_product(formats) {
        let name = format!("t_{}_{}", data, deletes);
        lake.create_table(&name, vec![("id", long()), ("city", string())], None)
            .await;
        let cities = ["Oslo", "Rome", "Oslo", "Paris", "Rome", "Bern"];
        let first = lake
            .append_as(&name, data, vec![longs(0..6), strings(&cities)])
            .await;
        let cities = ["Bern", "Oslo"];
        lake.append_as(&name, data, vec![longs(6..8), strings(&cities)])
            .await;

        lake.delete_positions_as(&name, deletes, &first, vec![0, 3])
            .await;
        let ids = format!("SELECT id FROM lake.db.{} ORDER BY id", name);
        assert_eq!(query(service, &ids).await, rows(&[1, 2, 4, 5, 6, 7]));
        // The column with the deleted values is not in the result.
        lake.delete_equal_as(&name, deletes, "city", strings(&["Bern", "Lima"]))
            .await;
        assert_eq!(query(service, &ids).await, rows(&[1, 2, 4, 7]));
        // Only deletes rows that were there before.
        lake.append_as(&name, data, vec![longs([8]), strings(&["Bern"])])
            .await;
        let grouped = format!(
            "SELECT city, count(*) FROM lake.db.{} WHERE id > 1 GROUP BY city ORDER BY city",
            name
        );
        assert_eq!(
            query(service, &grouped).await,
            rows(&[("Bern", 1), ("Oslo", 2), ("Rome", 1)])
        );
        assert_eq!(
            query(service, &format!("SELECT count(*) FROM lake.db.{}", name)).await,
            rows(&[5])
        );
        let before = lake.table(&name).await.metadata().current_snapshot_id();

        // Rows stay deleted by a column that is dropped, also if another one gets its name. Files
        // without field ids are matched by names, so only those of Parquet can tell the two apart.
        let added = match (data, deletes) {
            (DataFileFormat::Parquet, DataFileFormat::Parquet) => "city",
            _ => "town",
        };
        let columns = vec![(1, "id", long()), (3, added, long())];
        lake.change_columns(&name, columns).await;
        lake.append_as(&name, data, vec![longs([9]), longs([90])])
            .await;
        assert_eq!(query(service, &ids).await, rows(&[1, 2, 4, 7, 8, 9]));
        let sum = format!("SELECT sum({}) FROM lake.db.{} WHERE id > 2", added, name);
        assert_eq!(query(service, &sum).await, rows(&[90]));

        // An earlier version has the columns of its time.
        let before = format!("lake.db.{} FOR VERSION AS OF {}", name, before.unwrap());
        for (filter, expected) in [
            ("city <> 'Rome'", rows(&[2, 7, 8])),
            ("id > 1 AND city IN ('Rome', 'Bern')", rows(&[4, 8])),
        ] {
            let sql = format!("SELECT id FROM {} WHERE {} ORDER BY id", before, filter);
            assert_eq!(query(service, &sql).await, expected, "{}", sql);
        }
    }
    Ok(())
}

/// Filters on a column that got a wider type find rows in files from before.
pub async fn iceberg_widened_columns(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    let int = Type::Primitive(PrimitiveType::Int);
    for format in [
        DataFileFormat::Orc,
        DataFileFormat::Avro,
        DataFileFormat::Parquet,
    ] {
        let name = format!("widened_{}", format);
        lake.create_table(&name, vec![("id", int.clone()), ("n", int.clone())], None)
            .await;
        lake.append_as(&name, format, vec![longs([1, 2]), longs([10, 20])])
            .await;
        let columns = vec![(1, "id", long()), (2, "n", int.clone()), (3, "c", string())];
        lake.change_columns(&name, columns).await;
        lake.append_as(
            &name,
            format,
            vec![longs([3 << 32]), longs([30]), strings(&["x"])],
        )
        .await;
        for has_old_schemas in [true, false] {
            if !has_old_schemas {
                lake.remove_old_schemas(&name).await;
            }
            for (filter, expected) in [
                ("id > 1", rows(&[(2, "-"), (30, "x")])),
                ("id >= 2 AND n < 30 AND c IS NULL", rows(&[(2, "-")])),
            ] {
                let sql = format!(
                    "SELECT least(id, 30), coalesce(c, '-') FROM lake.db.{} WHERE {} ORDER BY id",
                    name, filter
                );
                assert_eq!(query(service, &sql).await, expected, "{}", sql);
            }
        }
        let ids = format!("SELECT least(id, 30) FROM lake.db.{} ORDER BY id", name);
        for (deletes, deleted, expected) in [
            (DataFileFormat::Parquet, longs([0, 9]), rows(&[1, 2, 30])),
            (DataFileFormat::Parquet, longs([1, 9]), rows(&[2, 30])),
            (format, longs([2, 9]), rows(&[30])),
        ] {
            lake.delete_equal_as(&name, deletes, "id", deleted).await;
            assert_eq!(query(service, &ids).await, expected, "{}", name);
        }
    }
    Ok(())
}

/// Files from before a column was added have its default value.
pub async fn iceberg_default_values(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    for format in [
        DataFileFormat::Orc,
        DataFileFormat::Avro,
        DataFileFormat::Parquet,
    ] {
        let name = format!("defaults_{}", format);
        lake.create_table(&name, vec![("id", long())], None).await;
        lake.append_as(&name, format, vec![longs([1, 2])]).await;
        lake.upgrade(&name, FormatVersion::V3).await;
        let default = |id, name: &str, to, value| {
            NestedField::optional(id, name, Type::Primitive(to)).with_initial_default(value)
        };
        let fields = [
            NestedField::optional(1, "id", long()),
            default(2, "n", PrimitiveType::Long, Literal::long(7)),
            default(3, "s", PrimitiveType::String, Literal::string("old")),
        ];
        let schema = Schema::builder().with_fields(fields.map(Into::into));
        lake.change_schema(&name, schema.build().unwrap()).await;
        lake.append_as(
            &name,
            format,
            vec![longs([3]), longs([8]), strings(&["new"])],
        )
        .await;
        for (filter, expected) in [
            ("id > 0", vec!["1|7|old", "2|7|old", "3|8|new"]),
            ("n = 7", vec!["1|7|old", "2|7|old"]),
            ("s = 'old' AND id > 1", vec!["2|7|old"]),
            ("n IS NOT NULL AND n <> 7", vec!["3|8|new"]),
            ("s IS NULL", vec![]),
        ] {
            let sql = format!(
                "SELECT id, n, s FROM lake.db.{} WHERE {} ORDER BY id",
                name, filter
            );
            assert_eq!(text(service, &sql).await, expected, "{}", sql);
        }
        let ids = format!("SELECT id FROM lake.db.{} ORDER BY id", name);
        for deletes in [DataFileFormat::Avro, DataFileFormat::Parquet] {
            lake.append_as(&name, format, vec![longs([4]), longs([9]), strings(&["x"])])
                .await;
            lake.delete_equal_as(&name, deletes, "n", longs([9])).await;
            assert_eq!(query(service, &ids).await, rows(&[1, 2, 3]));
        }
        lake.delete_equal_as(&name, format, "n", longs([7])).await;
        assert_eq!(query(service, &ids).await, rows(&[3]));
    }
    Ok(())
}

pub async fn iceberg_partitioned_formats(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    for format in [
        DataFileFormat::Orc,
        DataFileFormat::Avro,
        DataFileFormat::Parquet,
    ] {
        // Files that were added without writing them again can lack the partition column.
        for (kind, to, values, first) in [
            (
                "s",
                PrimitiveType::String,
                [Literal::string("Oslo"), Literal::string("Rome")],
                "Oslo",
            ),
            (
                "d",
                PrimitiveType::Date,
                [Literal::date(20_000), Literal::date(20_001)],
                "2024-10-04",
            ),
            (
                "n",
                PrimitiveType::Decimal {
                    precision: 9,
                    scale: 2,
                },
                [Literal::decimal(150), Literal::decimal(-5)],
                "1.50",
            ),
        ] {
            let name = format!("identity_{}_{}", kind, format);
            let columns = vec![("p", Type::Primitive(to)), ("id", long())];
            lake.create_table(&name, columns, Some(("p", Transform::Identity)))
                .await;
            let [a, b] = values;
            for (partition, ids) in [(Some(a), 1..3), (Some(b), 3..5), (None, 5..7)] {
                lake.append_to_partition(&name, format, partition, vec![("id", longs(ids))])
                    .await;
            }
            let sql = |filter: &str| {
                format!(
                    "SELECT id, CAST(p AS VARCHAR) FROM lake.db.{} WHERE {} ORDER BY id",
                    name, filter
                )
            };
            let all = text(service, &sql("id > 0")).await;
            assert_eq!(all.len(), 6, "{}", name);
            assert_eq!(all[0], format!("1|{}", first), "{}", name);
            assert_eq!(all[4..], ["5|-", "6|-"], "{}", name);
            assert_ne!(all[2].split_once('|').unwrap().1, first, "{}", name);
            let equal = sql(&format!("p = '{}' AND id > 1", first));
            assert_eq!(text(service, &equal).await, all[1..2], "{}", equal);
            assert_eq!(
                text(service, &sql("p IS NOT NULL")).await,
                all[..4],
                "{}",
                name
            );
            assert_eq!(text(service, &sql("p IS NULL")).await, all[4..], "{}", name);
        }
        let name = format!("identity_s_{}", format);
        lake.delete_from_partition(&name, Literal::string("Rome"), "p", strings(&["Rome"]))
            .await;
        let ids = format!("SELECT id FROM lake.db.{} ORDER BY id", name);
        assert_eq!(query(service, &ids).await, rows(&[1, 2, 5, 6]));

        // The column still comes from the file here.
        let name = format!("truncated_{}", format);
        let columns = vec![("p", long()), ("id", long())];
        lake.create_table(&name, columns, Some(("p", Transform::Truncate(10))))
            .await;
        for (partition, ids) in [(10, 11..14), (20, 21..23)] {
            let columns = vec![("p", longs(ids.clone())), ("id", longs(ids))];
            let partition = Some(Literal::long(partition));
            lake.append_to_partition(&name, format, partition, columns)
                .await;
        }
        let sql = format!("SELECT p, id FROM lake.db.{} WHERE p > 12 ORDER BY p", name);
        assert_eq!(text(service, &sql).await, ["13|13", "21|21", "22|22"]);
    }
    Ok(())
}

/// The files stay as they are. New rows and deletes go to files of their own.
pub async fn iceberg_file_format_changes(service: Box<dyn SqlClient>) -> TestResult {
    let service = service.as_ref();
    let lake = Lake::connect(service).await;
    for (format, version) in [DataFileFormat::Orc, DataFileFormat::Avro]
        .into_iter()
        .cartesian_product([FormatVersion::V2, FormatVersion::V3])
    {
        let name = format!("changed_{}_{:?}", format, version).to_lowercase();
        let columns = vec![("id", long()), ("city", string())];
        lake.create_table(&name, columns, None).await;
        lake.upgrade(&name, version).await;
        let cities = ["Oslo", "Rome", "Oslo", "Paris", "Rome", "Bern"];
        lake.append_as(&name, format, vec![longs(0..6), strings(&cities)])
            .await;
        lake.append_as(&name, format, vec![longs(6..8), strings(&["Bern", "Oslo"])])
            .await;
        lake.delete_equal_as(&name, format, "city", strings(&["Paris"]))
            .await;
        for (sql, changed) in [
            (format!("DELETE FROM lake.db.{} WHERE id IN (1, 3, 6)", name), 2),
            // Again rows of the first file, which has deletes now.
            (format!("DELETE FROM lake.db.{} WHERE city = 'Rome'", name), 1),
            (
                format!("UPDATE lake.db.{} SET city = 'Lima' WHERE id > 4", name),
                2,
            ),
            (
                format!(
                    "MERGE INTO lake.db.{} t USING (SELECT id + 2 AS id FROM lake.db.{}) s ON t.id = s.id \
                     WHEN MATCHED THEN UPDATE SET city = 'Kyiv' \
                     WHEN NOT MATCHED THEN INSERT (id, city) VALUES (s.id, 'new')",
                    name, name
                ),
                4,
            ),
        ] {
            assert_eq!(query(service, &sql).await, rows(&[changed]), "{}", sql);
        }
        let sql = format!("SELECT id, city FROM lake.db.{} ORDER BY id", name);
        assert_eq!(
            text(service, &sql).await,
            ["0|Oslo", "2|Kyiv", "4|new", "5|Lima", "7|Kyiv", "9|new"],
            "{}",
            name
        );
    }
    Ok(())
}
