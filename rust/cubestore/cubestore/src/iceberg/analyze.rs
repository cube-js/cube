//! `ANALYZE` counts the distinct values of columns and keeps the numbers with the table, where
//! the planner of this and other engines finds them.

use crate::iceberg::distinct_sketch::{can_sketch, distinct_sketch};
use crate::iceberg::table::IcebergTable;
use crate::sql::MySqlDialectWithBackTicks;
use crate::CubeError;
use cubedatasketches::ThetaDataSketch;
use datafusion::arrow::array::{AsArray, RecordBatch};
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::Column;
use datafusion::datasource::source_as_provider;
use datafusion::logical_expr::{Expr, LogicalPlan, LogicalPlanBuilder};
use iceberg::io::FileIO;
use iceberg::puffin::{
    Blob, CompressionCodec, PuffinReader, PuffinWriter, APACHE_DATASKETCHES_THETA_V1,
    CREATED_BY_PROPERTY,
};
use iceberg::spec::{BlobMetadata, SnapshotRef, StatisticsFile};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::Catalog;
use sqlparser::ast::{Analyze, Ident, ObjectName, Statement};
use sqlparser::parser::Parser;
use std::collections::HashMap;
use uuid::Uuid;

/// The property of a sketch with the number that it gives.
pub const DISTINCT_COUNT_PROPERTY: &str = "ndv";
/// Bytes before the first blob of a statistics file.
const HEADER_SIZE: usize = 4;

/// The table and the columns to analyze. No columns means all of them.
pub fn target(statement: Analyze) -> Result<(ObjectName, Vec<Ident>), CubeError> {
    let unsupported = [
        (statement.partitions.is_some(), "PARTITION"),
        (statement.noscan, "NOSCAN"),
        (statement.cache_metadata, "CACHE METADATA"),
    ];
    if let Some((_, clause)) = unsupported.iter().find(|(used, _)| *used) {
        return Err(CubeError::user(format!(
            "ANALYZE of iceberg tables doesn't support {}",
            clause
        )));
    }
    match statement.table_name {
        Some(name) => Ok((name, statement.columns)),
        None => Err(CubeError::user("ANALYZE needs a table name".to_string())),
    }
}

/// Reads all columns of a table.
pub fn scan(name: &ObjectName) -> Result<Statement, CubeError> {
    let sql = format!("SELECT * FROM {}", name);
    let mut statements = Parser::parse_sql(&MySqlDialectWithBackTicks {}, &sql)?;
    match (statements.pop(), statements.is_empty()) {
        (Some(statement), true) => Ok(statement),
        _ => Err(CubeError::internal(format!("Unexpected name '{}'", name))),
    }
}

/// Columns to count and the snapshot that they are read from.
pub struct Analysis {
    table: Table,
    snapshot: SnapshotRef,
    columns: Vec<AnalyzedColumn>,
    /// Whether these are all columns that can be counted.
    is_complete: bool,
}

struct AnalyzedColumn {
    id: i32,
    name: String,
}

impl Analysis {
    /// Puts the counting on top of `scan`. Returns `None` if there is nothing to count.
    pub fn plan(
        scan: LogicalPlan,
        only: &[Ident],
    ) -> Result<Option<(Self, LogicalPlan)>, CubeError> {
        let table = scanned_table(&scan)?;
        let fields = scan.schema().iter();
        let fields = fields.map(|(qualifier, field)| (Column::from((qualifier, field)), field));
        let fields = fields.collect::<Vec<_>>();
        for column in only {
            let field = fields.iter().find(|(_, f)| *f.name() == column.value);
            let Some((_, field)) = field else {
                return Err(CubeError::user(format!(
                    "Table '{}' has no column '{}'",
                    table.identifier(),
                    column.value
                )));
            };
            if !can_sketch(field.data_type()) {
                return Err(CubeError::user(format!(
                    "Distinct values of column '{}' can't be counted, because it has nested values",
                    column.value
                )));
            }
        }
        let schema = table.metadata().current_schema();
        let mut columns = Vec::new();
        let mut counts = Vec::new();
        for (column, field) in fields {
            let is_asked = only.is_empty() || only.iter().any(|c| c.value == *field.name());
            if !is_asked || !can_sketch(field.data_type()) {
                continue;
            }
            let id = schema.field_id_by_name(field.name()).ok_or_else(|| {
                CubeError::internal(format!("Iceberg table lacks column {}", field.name()))
            })?;
            columns.push(AnalyzedColumn {
                id,
                name: field.name().clone(),
            });
            counts.push(distinct_sketch().call(vec![Expr::Column(column)]));
        }
        let Some(snapshot) = table.metadata().current_snapshot().cloned() else {
            return Ok(None);
        };
        if columns.is_empty() {
            return Ok(None);
        }
        let plan = LogicalPlanBuilder::from(scan)
            .aggregate(Vec::<Expr>::new(), counts)?
            .build()?;
        let analysis = Self {
            table,
            snapshot,
            columns,
            is_complete: only.is_empty(),
        };
        Ok(Some((analysis, plan)))
    }

    /// Adds the counted values to the table. Returns the numbers by column.
    pub async fn save(
        mut self,
        catalog: &dyn Catalog,
        counted: &[RecordBatch],
    ) -> Result<Vec<(String, u64)>, CubeError> {
        let row = counted.iter().find(|batch| batch.num_rows() > 0);
        let row = row.filter(|row| row.num_columns() == self.columns.len());
        let row =
            row.ok_or_else(|| CubeError::internal("Unexpected result of ANALYZE".to_string()))?;

        // Another statement can have added numbers of other columns while these were counted.
        self.table = catalog
            .load_table(self.table.identifier())
            .await
            .map_err(save_error)?;
        let id = self.snapshot.snapshot_id();
        if self.table.metadata().snapshot_by_id(id).is_none() {
            return Err(CubeError::user(format!(
                "Unable to save the statistics: the version of '{}' that was read is gone, run ANALYZE again",
                self.table.identifier()
            )));
        }
        let mut blobs = self.blobs_to_keep().await?;
        let mut counts = Vec::with_capacity(self.columns.len());
        for (column, sketch) in self.columns.iter().zip(row.columns()) {
            let bytes = sketch.as_binary::<i32>().value(0);
            let mut sketch = ThetaDataSketch::new()?;
            sketch.merge(bytes)?;
            let count = sketch.cardinality();
            let properties = [(DISTINCT_COUNT_PROPERTY.to_string(), count.to_string())];
            blobs.push(
                Blob::builder()
                    .r#type(APACHE_DATASKETCHES_THETA_V1.to_string())
                    .fields(vec![column.id])
                    .snapshot_id(self.snapshot.snapshot_id())
                    .sequence_number(self.snapshot.sequence_number())
                    .data(bytes.to_vec())
                    .properties(properties.into())
                    .build(),
            );
            counts.push((column.name.clone(), count));
        }

        let file = self.write(blobs).await?;
        let transaction = Transaction::new(&self.table);
        let update = transaction.update_statistics().set_statistics(file);
        let transaction = update.apply(transaction).map_err(save_error)?;
        transaction.commit(catalog).await.map_err(save_error)?;
        Ok(counts)
    }

    /// A snapshot has one statistics file, so what the old one has on other columns goes into the
    /// new one too.
    async fn blobs_to_keep(&self) -> Result<Vec<Blob>, CubeError> {
        let metadata = self.table.metadata();
        let old = metadata.statistics_for_snapshot(self.snapshot.snapshot_id());
        let schema = metadata.current_schema();
        let is_kept = |kind: &str, fields: &[i32]| {
            let is_counted_again = match fields {
                [id] if kind == APACHE_DATASKETCHES_THETA_V1 => {
                    self.columns.iter().any(|column| column.id == *id)
                }
                _ => false,
            };
            !is_counted_again && fields.iter().all(|id| schema.field_by_id(*id).is_some())
        };
        let Some(old) = old.filter(|old| {
            let mut blobs = old.blob_metadata.iter();
            blobs.any(|blob| is_kept(&blob.r#type, &blob.fields))
        }) else {
            return Ok(Vec::new());
        };
        // A storage that doesn't answer is no reason to give up what the file has.
        let file = self.table.file_io().new_input(&old.statistics_path);
        let file = file.map_err(save_error)?;
        let bytes = match file.exists().await.map_err(save_error)? {
            true => Some(file.read().await.map_err(save_error)?),
            false => None,
        };
        let parse = async {
            let bytes = bytes.ok_or_else(|| {
                iceberg::Error::new(iceberg::ErrorKind::DataInvalid, "The file is missing")
            })?;
            let memory = FileIO::new_with_memory();
            let copy = "memory:/statistics";
            memory.new_output(copy)?.write(bytes).await?;
            let reader = PuffinReader::new(memory.new_input(copy)?).await?;
            let mut kept = Vec::new();
            for blob in reader.file_metadata().await?.blobs() {
                if is_kept(blob.blob_type(), blob.fields()) {
                    kept.push(reader.blob(blob).await?);
                }
            }
            Ok::<_, iceberg::Error>(kept)
        };
        match parse.await {
            Ok(kept) => Ok(kept),
            // All columns were counted, so a damaged file must not be in the way.
            Err(e) if self.is_complete => {
                log::warn!(
                    "Dropping the old statistics of iceberg table '{}', which are damaged: {}",
                    self.table.identifier(),
                    e
                );
                Ok(Vec::new())
            }
            Err(e) => Err(CubeError::user(format!(
                "Unable to keep the statistics that other columns of '{}' have, run ANALYZE without a list of columns: {}",
                self.table.identifier(),
                e
            ))),
        }
    }

    async fn write(&self, blobs: Vec<Blob>) -> Result<StatisticsFile, CubeError> {
        let snapshot_id = self.snapshot.snapshot_id();
        let path = format!(
            "{}/metadata/{}-{}.stats",
            self.table.metadata().location().trim_end_matches('/'),
            snapshot_id,
            Uuid::new_v4()
        );
        let output = self.table.file_io().new_output(&path).map_err(save_error)?;
        let created_by = format!("Cube Store {}", crate::VERSION);
        let properties = HashMap::from([(CREATED_BY_PROPERTY.to_string(), created_by)]);
        let writer = PuffinWriter::new(&output, properties, false).await;
        let mut writer = writer.map_err(save_error)?;
        let mut blob_metadata = Vec::with_capacity(blobs.len());
        let mut footer_start = HEADER_SIZE;
        for blob in blobs {
            footer_start += blob.data().len();
            blob_metadata.push(BlobMetadata {
                r#type: blob.blob_type().to_string(),
                snapshot_id: blob.snapshot_id(),
                sequence_number: blob.sequence_number(),
                fields: blob.fields().to_vec(),
                properties: blob.properties().clone(),
            });
            // Sketches are hashes, which don't get smaller.
            let added = writer.add(blob, CompressionCodec::None).await;
            added.map_err(save_error)?;
        }
        let size = writer.close().await.map_err(save_error)?.size;
        Ok(StatisticsFile {
            snapshot_id,
            statistics_path: path,
            file_size_in_bytes: size as i64,
            file_footer_size_in_bytes: size as i64 - footer_start as i64,
            key_metadata: None,
            blob_metadata,
        })
    }
}

fn scanned_table(scan: &LogicalPlan) -> Result<Table, CubeError> {
    let mut table = None;
    let mut is_view = false;
    scan.apply(|step| {
        // Under the name of a view is its query, which can read a table.
        is_view |= matches!(step, LogicalPlan::SubqueryAlias(_));
        if let LogicalPlan::TableScan(scan) = step {
            let provider = source_as_provider(&scan.source)?;
            table = provider
                .downcast_ref::<IcebergTable>()
                .map(|t| t.table().clone());
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    table.filter(|_| !is_view).ok_or_else(|| {
        CubeError::user(
            "ANALYZE needs an iceberg table, not a view or the metadata of a table".to_string(),
        )
    })
}

fn save_error(error: iceberg::Error) -> CubeError {
    CubeError::user(format!("Unable to save the statistics: {}", error))
}

#[cfg(all(test, not(target_os = "windows")))]
mod tests {
    use super::*;
    use datafusion::arrow::array::{ArrayRef, BinaryArray};
    use iceberg::io::{LocalFsStorageFactory, MemoryStorageFactory, StorageFactory};
    use iceberg::memory::{MemoryCatalogBuilder, MEMORY_CATALOG_WAREHOUSE};
    use iceberg::{CatalogBuilder, NamespaceIdent, TableIdent};
    use std::sync::Arc;

    /// A table with the columns `a` and `b`, and a snapshot without files.
    async fn table(catalog: &dyn Catalog, warehouse: &str) -> Table {
        table_with_snapshot(catalog, warehouse, 1).await
    }

    async fn table_with_snapshot(catalog: &dyn Catalog, warehouse: &str, id: i64) -> Table {
        let location = format!("{}/db/t", warehouse);
        let namespace = NamespaceIdent::new("db".to_string());
        let created = catalog.create_namespace(&namespace, HashMap::new());
        created.await.unwrap();
        let metadata = serde_json::json!({
            "format-version": 2,
            "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
            "location": location,
            "last-sequence-number": 1,
            "last-updated-ms": 1,
            "last-column-id": 2,
            "current-schema-id": 0,
            "schemas": [{"type": "struct", "schema-id": 0, "fields": [
                {"id": 1, "name": "a", "required": false, "type": "long"},
                {"id": 2, "name": "b", "required": false, "type": "long"}
            ]}],
            "default-spec-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "last-partition-id": 999,
            "default-sort-order-id": 0,
            "sort-orders": [{"order-id": 0, "fields": []}],
            "current-snapshot-id": id,
            "snapshots": [{
                "snapshot-id": id,
                "timestamp-ms": 1,
                "sequence-number": 1,
                "summary": {"operation": "append"},
                "manifest-list": format!("{}/metadata/missing.avro", location),
                "schema-id": 0
            }]
        });
        // The catalog gives its storage only with a table.
        let seed = iceberg::TableCreation::builder()
            .name("seed".to_string())
            .schema(iceberg::spec::Schema::builder().build().unwrap())
            .build();
        let seed = catalog.create_table(&namespace, seed).await.unwrap();
        let path = format!(
            "{}/metadata/00000-{}.metadata.json",
            location,
            Uuid::new_v4()
        );
        let output = seed.file_io().new_output(&path).unwrap();
        output.write(metadata.to_string().into()).await.unwrap();
        let name = TableIdent::new(namespace, "t".to_string());
        catalog.register_table(&name, path).await.unwrap()
    }

    const IN_MEMORY: &str = "memory:/lake";

    async fn catalog(storage: impl StorageFactory + 'static, warehouse: &str) -> impl Catalog {
        let warehouse = (MEMORY_CATALOG_WAREHOUSE.to_string(), warehouse.to_string());
        MemoryCatalogBuilder::default()
            .with_storage_factory(Arc::new(storage))
            .load("lake", HashMap::from([warehouse]))
            .await
            .unwrap()
    }

    fn analysis(table: &Table, columns: &[(i32, &str)], is_complete: bool) -> Analysis {
        let columns = columns.iter().map(|(id, name)| AnalyzedColumn {
            id: *id,
            name: name.to_string(),
        });
        Analysis {
            table: table.clone(),
            snapshot: table.metadata().current_snapshot().unwrap().clone(),
            columns: columns.collect(),
            is_complete,
        }
    }

    fn counted(counts: &[u8]) -> Vec<RecordBatch> {
        let sketches = counts.iter().enumerate().map(|(i, count)| {
            let mut sketch = ThetaDataSketch::new().unwrap();
            (0..*count).for_each(|value| sketch.add(&[value]));
            let bytes = sketch.write();
            let column = Arc::new(BinaryArray::from(vec![bytes.as_slice()])) as ArrayRef;
            (i.to_string(), column)
        });
        vec![RecordBatch::try_from_iter(sketches).unwrap()]
    }

    async fn saved(catalog: &dyn Catalog, table: &Table) -> Vec<(i32, String)> {
        let table = catalog.load_table(table.identifier()).await.unwrap();
        let file = table.metadata().statistics_for_snapshot(1).unwrap();
        let blobs = file.blob_metadata.iter();
        let mut saved = blobs
            .map(|blob| (blob.fields[0], blob.properties["ndv"].clone()))
            .collect::<Vec<_>>();
        saved.sort();
        saved
    }

    #[tokio::test]
    async fn numbers_saved_while_counting_are_kept() {
        let catalog = catalog(MemoryStorageFactory, IN_MEMORY).await;
        let table = table(&catalog, IN_MEMORY).await;
        // Both have read the same version of the table.
        let first = analysis(&table, &[(1, "a")], false);
        let second = analysis(&table, &[(2, "b")], false);
        first.save(&catalog, &counted(&[3])).await.unwrap();
        second.save(&catalog, &counted(&[5])).await.unwrap();
        let expected = [(1, "3".to_string()), (2, "5".to_string())];
        assert_eq!(saved(&catalog, &table).await, expected);
    }

    #[tokio::test]
    async fn damaged_statistics_are_replaced_when_all_columns_are_counted() {
        let catalog = catalog(MemoryStorageFactory, IN_MEMORY).await;
        let table = table(&catalog, IN_MEMORY).await;
        let before = analysis(&table, &[(1, "a"), (2, "b")], true);
        before.save(&catalog, &counted(&[3, 5])).await.unwrap();
        let current = catalog.load_table(table.identifier()).await.unwrap();
        let file = current.metadata().statistics_for_snapshot(1).unwrap();
        let storage = current.file_io();
        for is_missing in [true, false] {
            if is_missing {
                storage.delete(&file.statistics_path).await.unwrap();
            } else {
                let output = storage.new_output(&file.statistics_path).unwrap();
                output.write("damaged".into()).await.unwrap();
            }
            let one = analysis(&table, &[(1, "a")], false);
            let error = one.save(&catalog, &counted(&[4])).await.unwrap_err();
            let error = error.to_string();
            assert!(error.contains("without a list of columns"), "{}", error);
        }

        // Column `b` can't be counted here, and what the file had on it is given up.
        let all = analysis(&table, &[(1, "a")], true);
        all.save(&catalog, &counted(&[4])).await.unwrap();
        assert_eq!(saved(&catalog, &table).await, [(1, "4".to_string())]);
    }

    #[tokio::test]
    async fn statistics_are_not_given_up_when_storage_fails() {
        let directory = tempfile::tempdir().unwrap();
        let warehouse = format!("file://{}", directory.path().display());
        let catalog = catalog(LocalFsStorageFactory, &warehouse).await;
        let table = table(&catalog, &warehouse).await;
        let before = analysis(&table, &[(1, "a"), (2, "b")], true);
        before.save(&catalog, &counted(&[3, 5])).await.unwrap();
        let current = catalog.load_table(table.identifier()).await.unwrap();
        let file = current.metadata().statistics_for_snapshot(1).unwrap();
        // A directory exists, but can't be read.
        let path = file.statistics_path.strip_prefix("file://").unwrap();
        std::fs::remove_file(path).unwrap();
        std::fs::create_dir(path).unwrap();

        let all = analysis(&table, &[(1, "a")], true);
        let error = all.save(&catalog, &counted(&[4])).await.unwrap_err();
        let error = error.to_string();
        assert!(error.contains("Unable to save"), "{}", error);
        let expected = [(1, "3".to_string()), (2, "5".to_string())];
        assert_eq!(saved(&catalog, &table).await, expected);
    }

    #[tokio::test]
    async fn numbers_of_a_version_that_is_gone_are_not_saved() {
        // The table was made again under its name after it was read.
        let before = catalog(MemoryStorageFactory, IN_MEMORY).await;
        let read = table_with_snapshot(&before, IN_MEMORY, 2).await;
        let catalog = catalog(MemoryStorageFactory, IN_MEMORY).await;
        let table = table(&catalog, IN_MEMORY).await;
        let analysis = analysis(&read, &[(1, "a")], true);
        let error = analysis.save(&catalog, &counted(&[3])).await.unwrap_err();
        let error = error.to_string();
        assert!(error.contains("run ANALYZE again"), "{}", error);
        let table = catalog.load_table(table.identifier()).await.unwrap();
        assert_eq!(table.metadata().statistics_iter().count(), 0);
    }

    #[tokio::test]
    async fn numbers_of_dropped_columns_are_left_out() {
        let catalog = catalog(MemoryStorageFactory, IN_MEMORY).await;
        let table = table(&catalog, IN_MEMORY).await;
        let before = analysis(&table, &[(1, "a"), (9, "dropped")], false);
        before.save(&catalog, &counted(&[3, 7])).await.unwrap();
        let after = analysis(&table, &[(2, "b")], false);
        after.save(&catalog, &counted(&[5])).await.unwrap();
        let expected = [(1, "3".to_string()), (2, "5".to_string())];
        assert_eq!(saved(&catalog, &table).await, expected);
    }
}
