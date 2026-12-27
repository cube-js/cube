# Plans of unions from DataFusion 46

Each `<name>.plan` is the `SerializedPlan` that a Cube Store router on DataFusion 46.0.1 sends for
the query `<name>` in `queries.tsv`. The tables are inline, so the plans carry their data. The tests
in `src/queryplanner/serialized_plan.rs` run them, as a new worker does while a cluster is being
upgraded.

They were made on b09c1e2, the commit before the upgrade to DataFusion 55 (#14492). To make them
again, or to add a query, check that commit out, append the module below to
`cubestore/src/queryplanner/serialized_plan.rs` and run:

```bash
FIXTURES_DIR=<this directory> cargo test -p cubestore --lib write_union_fixtures
```

```rust
#[cfg(test)]
mod union_fixtures {
    use super::*;
    use crate::config::Config;
    use crate::metastore::{Column, ColumnType};
    use crate::queryplanner::{QueryPlan, QueryPlanner};
    use crate::sql::parser::{CubeStoreParser, Statement as CubeStoreStatement};
    use crate::sql::InlineTable;
    use crate::store::DataFrame;
    use crate::table::TableValue;
    use datafusion::sql::parser::Statement as DFStatement;

    fn table(id: u64, name: &str, first: i64) -> InlineTable {
        let columns = vec![
            Column::new("orders__event".to_string(), ColumnType::String, 0),
            Column::new("orders__amount".to_string(), ColumnType::Int, 1),
        ];
        let rows = ["view", "click", "view", "buy"].iter().enumerate();
        let rows = rows.map(|(i, event)| {
            Row::new(vec![TableValue::String(event.to_string()), TableValue::Int(first + i as i64)])
        });
        InlineTable::new(id, name.to_string(), Arc::new(DataFrame::new(columns, rows.collect())))
    }

    #[tokio::test]
    async fn write_union_fixtures() {
        let dir = std::env::var("FIXTURES_DIR").unwrap();
        let queries = std::fs::read_to_string(format!("{dir}/queries.tsv")).unwrap();
        Config::test("write_union_fixtures")
            .start_test(|services| async move {
                let planner = services.injector.get_service_typed::<dyn QueryPlanner>().await;
                let tables = vec![table(1, "orders_1", 1), table(2, "orders_2", 11), table(3, "orders_3", 21)];
                for line in queries.lines() {
                    let (name, sql) = line.split_once('\t').unwrap();
                    let CubeStoreStatement::Statement(statement) =
                        CubeStoreParser::new(sql, None)?.parse_statement()?
                    else {
                        panic!("not a query: {sql}")
                    };
                    let statement = DFStatement::Statement(Box::new(statement));
                    match planner.logical_plan(statement, &tables, None).await? {
                        QueryPlan::Select(plan, _) => {
                            let mut ser = flexbuffers::FlexbufferSerializer::new();
                            serde::Serialize::serialize(&plan.to_serialized_plan()?, &mut ser).unwrap();
                            std::fs::write(format!("{dir}/{name}.plan"), ser.take_buffer())?;
                        }
                        QueryPlan::Meta(_) => panic!("not a select: {sql}"),
                    }
                }
                Ok(())
            })
            .await;
    }
}
```
