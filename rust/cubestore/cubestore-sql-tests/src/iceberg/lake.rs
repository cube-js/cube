//! Writes the Iceberg tables that tests read, without going through Cube Store.

use super::catalog_server::CatalogServer;
use crate::SqlClient;
use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::SchemaRef as ArrowSchemaRef;
use datafusion::parquet::file::properties::WriterProperties;
use iceberg::arrow::{schema_to_arrow_schema, RecordBatchPartitionSplitter};
use iceberg::io::LocalFsStorageFactory;
use iceberg::spec::{
    BlobMetadata, DataContentType, DataFile, DataFileFormat, FormatVersion, ManifestListWriter,
    ManifestWriterBuilder, NestedField, Operation, PartitionKey, PartitionStatisticsFile, Schema,
    SchemaRef, Snapshot, SnapshotReference, SnapshotRetention, StatisticsFile, Summary, Transform,
    Type, UnboundPartitionField, UnboundPartitionSpec, MAIN_BRANCH,
};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::base_writer::equality_delete_writer::{
    EqualityDeleteFileWriterBuilder, EqualityDeleteWriterConfig,
};
use iceberg::writer::base_writer::position_delete_writer::{
    position_delete_schema, PositionDeleteFileWriterBuilder,
};
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation, TableIdent, TableUpdate};
use iceberg_catalog_rest::{RestCatalog, RestCatalogBuilder};
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tempfile::TempDir;

pub const NAMESPACE: &str = "db";

pub struct Lake {
    pub url: String,
    pub server: CatalogServer,
    catalog: RestCatalog,
    warehouse: TempDir,
}

impl Lake {
    pub async fn start() -> Self {
        let warehouse = tempfile::tempdir().unwrap();
        let (server, url) = CatalogServer::start(warehouse.path());
        let catalog = RestCatalogBuilder::default()
            .with_storage_factory(Arc::new(LocalFsStorageFactory))
            .load("lake", HashMap::from([("uri".to_string(), url.clone())]))
            .await
            .unwrap();
        let lake = Self {
            url,
            server,
            catalog,
            warehouse,
        };
        lake.create_namespace(&[NAMESPACE]).await;
        lake
    }

    /// Starts a lake and names it `lake` in Cube Store.
    pub async fn connect(service: &dyn SqlClient) -> Self {
        let lake = Self::start().await;
        lake.create_source(service, "lake").await;
        lake
    }

    pub async fn create_source(&self, service: &dyn SqlClient, name: &str) {
        service
            .exec_query(&format!(
                "CREATE SOURCE OR UPDATE {} AS 'iceberg' VALUES (type = 'rest', uri = '{}')",
                name, self.url
            ))
            .await
            .unwrap();
    }

    pub async fn create_namespace(&self, levels: &[&str]) {
        let namespace = NamespaceIdent::from_strs(levels).unwrap();
        self.catalog
            .create_namespace(&namespace, HashMap::new())
            .await
            .unwrap();
    }

    pub async fn table(&self, name: &str) -> Table {
        self.catalog.load_table(&ident(name)).await.unwrap()
    }

    /// Creates a table of optional columns, with field ids from 1 in the given order.
    pub async fn create_table(
        &self,
        name: &str,
        columns: Vec<(&str, Type)>,
        partition_by: Option<(&str, Transform)>,
    ) {
        self.create_table_in(
            &NamespaceIdent::new(NAMESPACE.to_string()),
            name,
            columns,
            partition_by,
        )
        .await
    }

    pub async fn create_table_in(
        &self,
        namespace: &NamespaceIdent,
        name: &str,
        columns: Vec<(&str, Type)>,
        partition_by: Option<(&str, Transform)>,
    ) {
        let fields = columns
            .into_iter()
            .enumerate()
            .map(|(i, (name, t))| NestedField::optional(i as i32 + 1, name, t).into());
        let schema = Schema::builder().with_fields(fields).build().unwrap();
        let spec = partition_by.map(|(column, transform)| {
            UnboundPartitionSpec::builder()
                .add_partition_field(
                    UnboundPartitionField::builder()
                        .source_ids(vec![schema.field_id_by_name(column).unwrap()])
                        .name(format!("{}_part", column))
                        .transform(transform)
                        .build()
                        .unwrap(),
                )
                .unwrap()
                .build()
        });
        let creation = TableCreation::builder()
            .name(name.to_string())
            .schema(schema)
            .partition_spec_opt(spec)
            .build();
        self.catalog
            .create_table(namespace, creation)
            .await
            .unwrap();
    }

    /// Adds a snapshot with the rows of `columns`: one file per partition value.
    pub async fn append(&self, name: &str, columns: Vec<ArrayRef>) -> Vec<DataFile> {
        self.append_with(name, columns, WriterProperties::default())
            .await
    }

    pub async fn append_with(
        &self,
        name: &str,
        columns: Vec<ArrayRef>,
        properties: WriterProperties,
    ) -> Vec<DataFile> {
        let table = self.table(name).await;
        let schema = table.metadata().current_schema().clone();
        let batch = to_batch(&arrow_schema(&schema), columns);
        let builder = DataFileWriterBuilder::new(file_writer(&table, schema.clone(), properties));

        let mut files = Vec::new();
        for (key, batch) in partitions(&table, batch) {
            let mut writer = builder.build(key).await.unwrap();
            writer.write(batch).await.unwrap();
            files.extend(writer.close().await.unwrap());
        }
        let transaction = Transaction::new(&table);
        transaction
            .fast_append()
            .add_data_files(files.clone())
            .apply(transaction)
            .unwrap()
            .commit(&self.catalog)
            .await
            .unwrap();
        files
    }

    /// Deletes rows of one data file by their positions.
    pub async fn delete_positions(&self, name: &str, file: &DataFile, positions: Vec<i64>) {
        let table = self.table(name).await;
        let schema = position_delete_schema();
        let paths = StringArray::from(vec![file.file_path(); positions.len()]);
        let batch = to_batch(
            &arrow_schema(&schema),
            vec![Arc::new(paths), Arc::new(Int64Array::from(positions))],
        );
        let metadata = table.metadata();
        let spec = metadata.default_partition_spec().as_ref().clone();
        let partition = (!spec.is_unpartitioned()).then(|| {
            let schema = metadata.current_schema().clone();
            PartitionKey::new(spec, schema, file.partition().clone())
        });
        let mut writer = PositionDeleteFileWriterBuilder::new(file_writer(
            &table,
            schema,
            // Readers tell from the statistics which file it is about.
            WriterProperties::builder()
                .set_statistics_truncate_length(None)
                .build(),
        ))
        .build(partition)
        .await
        .unwrap();
        writer.write(batch).await.unwrap();
        let files = writer.close().await.unwrap();
        self.commit_deletes(&table, files).await;
    }

    /// Deletes the rows that have one of `values` in the column with id `field_id`.
    pub async fn delete_equal(&self, name: &str, field_id: i32, values: ArrayRef) {
        let table = self.table(name).await;
        let schema = table.metadata().current_schema().clone();
        let columns = schema
            .as_struct()
            .fields()
            .iter()
            .zip(arrow_schema(&schema).fields())
            .map(|(field, arrow)| {
                if field.id == field_id {
                    values.clone()
                } else {
                    datafusion::arrow::array::new_null_array(arrow.data_type(), values.len())
                }
            })
            .collect();
        let batch = to_batch(&arrow_schema(&schema), columns);
        let config = EqualityDeleteWriterConfig::new(vec![field_id], schema.clone()).unwrap();
        let delete_schema = Arc::new(
            iceberg::arrow::arrow_schema_to_schema(config.projected_arrow_schema_ref()).unwrap(),
        );
        let mut writer = EqualityDeleteFileWriterBuilder::new(
            file_writer(&table, delete_schema, WriterProperties::default()),
            config,
        )
        .build(None)
        .await
        .unwrap();
        writer.write(batch).await.unwrap();
        let files = writer.close().await.unwrap();
        self.commit_deletes(&table, files).await;
    }

    /// The library has no public way to commit deletes, so this builds the snapshot by hand.
    async fn commit_deletes(&self, table: &Table, files: Vec<DataFile>) {
        assert!(files
            .iter()
            .all(|f| f.content_type() != DataContentType::Data));
        let metadata = table.metadata();
        let io = table.file_io();
        let parent = metadata.current_snapshot().unwrap();
        let sequence_number = metadata.next_sequence_number();
        let snapshot_id = parent.snapshot_id().wrapping_add(1).abs();
        let prefix = format!("{}/metadata/{}", metadata.location(), snapshot_id);

        let mut writer = ManifestWriterBuilder::new(
            io.new_output(format!("{}-deletes.avro", prefix)).unwrap(),
            Some(snapshot_id),
            metadata.current_schema().clone(),
            metadata.default_partition_spec().as_ref().clone(),
        )
        .build_v2_deletes();
        for file in files {
            writer.add_file(file, sequence_number).unwrap();
        }
        let manifest = writer.write_manifest_file().await.unwrap();

        let manifest_list = format!("{}-list.avro", prefix);
        let output = io.new_output(&manifest_list).unwrap();
        let mut list = ManifestListWriter::v2(
            output.writer().await.unwrap(),
            snapshot_id,
            Some(parent.snapshot_id()),
            sequence_number,
        );
        let previous = table.manifest_list_reader(parent).load().await.unwrap();
        list.add_manifests(std::iter::once(manifest).chain(previous.consume_entries()))
            .unwrap();
        list.close().await.unwrap();

        let snapshot = Snapshot::builder()
            .with_snapshot_id(snapshot_id)
            .with_parent_snapshot_id(Some(parent.snapshot_id()))
            .with_sequence_number(sequence_number)
            .with_timestamp_ms(now_ms())
            .with_manifest_list(manifest_list)
            .with_summary(Summary {
                operation: Operation::Delete,
                additional_properties: HashMap::new(),
            })
            .with_schema_id(metadata.current_schema().schema_id())
            .build();
        let updates = vec![
            TableUpdate::AddSnapshot { snapshot },
            TableUpdate::SetSnapshotRef {
                ref_name: MAIN_BRANCH.to_string(),
                reference: SnapshotReference::new(
                    snapshot_id,
                    SnapshotRetention::branch(None, None, None),
                ),
            },
        ];
        self.commit(table.identifier(), updates).await;
    }

    /// Adds the number of distinct values of a column to the current snapshot, as `ANALYZE` of
    /// other engines does. The file has no sketch, as only this number is read.
    pub async fn set_distinct_count(&self, name: &str, field_id: i32, count: u64) {
        let table = self.table(name).await;
        let snapshot = table.metadata().current_snapshot().unwrap();
        let statistics = StatisticsFile {
            snapshot_id: snapshot.snapshot_id(),
            statistics_path: statistics_file(&table, "stats").await,
            file_size_in_bytes: 0,
            file_footer_size_in_bytes: 0,
            key_metadata: None,
            blob_metadata: vec![BlobMetadata {
                r#type: "apache-datasketches-theta-v1".to_string(),
                snapshot_id: snapshot.snapshot_id(),
                sequence_number: snapshot.sequence_number(),
                fields: vec![field_id],
                properties: HashMap::from([("ndv".to_string(), count.to_string())]),
            }],
        };
        let transaction = Transaction::new(&table);
        let update = transaction.update_statistics().set_statistics(statistics);
        let transaction = update.apply(transaction).unwrap();
        transaction.commit(&self.catalog).await.unwrap();
    }

    /// Adds a file with statistics of the partitions to the current snapshot. The file is empty.
    pub async fn set_partition_statistics(&self, name: &str) {
        let table = self.table(name).await;
        let partition_statistics = PartitionStatisticsFile {
            snapshot_id: table.metadata().current_snapshot_id().unwrap(),
            statistics_path: statistics_file(&table, "parquet").await,
            file_size_in_bytes: 0,
        };
        let update = TableUpdate::SetPartitionStatistics {
            partition_statistics,
        };
        self.commit(table.identifier(), vec![update]).await;
    }

    /// Replaces the columns of a table, given by field id. Doesn't add a snapshot.
    pub async fn change_columns(&self, name: &str, columns: Vec<(i32, &str, Type)>) {
        let fields = columns
            .into_iter()
            .map(|(id, name, t)| NestedField::optional(id, name, t).into());
        let schema = Schema::builder().with_fields(fields).build().unwrap();
        let updates = vec![
            TableUpdate::AddSchema { schema },
            // The one that was just added.
            TableUpdate::SetCurrentSchema { schema_id: -1 },
        ];
        self.commit(&ident(name), updates).await;
    }

    pub async fn set_property(&self, name: &str, key: &str, value: &str) {
        let updates = HashMap::from([(key.to_string(), value.to_string())]);
        self.commit(&ident(name), vec![TableUpdate::SetProperties { updates }])
            .await;
    }

    /// Removes all snapshots but the current one from the table. Their files stay.
    pub async fn forget_snapshots(&self, name: &str) {
        let table = self.table(name).await;
        let current = table.metadata().current_snapshot_id();
        let ids = table.metadata().snapshots().map(|s| s.snapshot_id());
        let snapshot_ids = ids.filter(|id| Some(*id) != current).collect();
        let updates = vec![TableUpdate::RemoveSnapshots { snapshot_ids }];
        self.commit(table.identifier(), updates).await;
    }

    /// Makes the first snapshot the current one again.
    pub async fn roll_back(&self, name: &str) {
        let table = self.table(name).await;
        let first = table.metadata().history()[0].snapshot_id;
        let updates = vec![TableUpdate::SetSnapshotRef {
            ref_name: MAIN_BRANCH.to_string(),
            reference: SnapshotReference::new(first, SnapshotRetention::branch(None, None, None)),
        }];
        self.commit(table.identifier(), updates).await;
    }

    /// Partitions the files written from now on in another way.
    pub async fn change_partitions(&self, name: &str, field_id: i32, by: &str, how: Transform) {
        let field = UnboundPartitionField::builder()
            .source_ids(vec![field_id])
            .name(by.to_string())
            .transform(how)
            .build()
            .unwrap();
        let spec = UnboundPartitionSpec::builder();
        let spec = spec.add_partition_field(field).unwrap().build();
        let updates = vec![
            TableUpdate::AddSpec { spec },
            // The one that was just added.
            TableUpdate::SetDefaultSpec { spec_id: -1 },
        ];
        self.commit(&ident(name), updates).await;
    }

    /// Creates or moves a branch or a tag.
    pub async fn set_ref(&self, name: &str, reference: &str, to: SnapshotReference) {
        let update = TableUpdate::SetSnapshotRef {
            ref_name: reference.to_string(),
            reference: to,
        };
        self.commit(&ident(name), vec![update]).await;
    }

    pub async fn upgrade(&self, name: &str, format_version: FormatVersion) {
        let updates = vec![TableUpdate::UpgradeFormatVersion { format_version }];
        self.commit(&ident(name), updates).await;
    }

    pub async fn snapshot(&self, name: &str) -> Option<i64> {
        let table = self.table(name).await;
        table.metadata().current_snapshot_id()
    }

    /// The data and delete files of the current snapshot.
    pub async fn files(&self, name: &str) -> Vec<DataFile> {
        let table = self.table(name).await;
        let Some(snapshot) = table.metadata().current_snapshot() else {
            return Vec::new();
        };
        let manifests = table.manifest_list_reader(snapshot).load().await.unwrap();
        let mut files = Vec::new();
        for manifest in manifests.entries() {
            let manifest = table.manifest_reader().read(manifest).await.unwrap();
            let entries = manifest.entries().iter().filter(|e| e.is_alive());
            files.extend(entries.map(|e| e.data_file().clone()));
        }
        files
    }

    /// All files with rows or deletes that are in the storage, also those of no snapshot.
    pub fn stored_files(&self, name: &str) -> usize {
        fn count(path: &Path) -> usize {
            let entries = std::fs::read_dir(path).unwrap();
            let paths = entries.map(|entry| entry.unwrap().path());
            paths.map(|p| if p.is_dir() { count(&p) } else { 1 }).sum()
        }
        count(
            &self
                .warehouse
                .path()
                .join(NAMESPACE)
                .join(name)
                .join("data"),
        )
    }

    async fn commit(&self, table: &TableIdent, updates: Vec<TableUpdate>) {
        let response = reqwest::Client::new()
            .post(format!(
                "{}/v1/namespaces/{}/tables/{}",
                self.url,
                NAMESPACE,
                table.name()
            ))
            .json(&serde_json::json!({"requirements": [], "updates": updates}))
            .send()
            .await
            .unwrap();
        assert!(
            response.status().is_success(),
            "{:?}",
            response.text().await
        );
    }
}

/// Writes an empty file for the current snapshot, and returns its path.
async fn statistics_file(table: &Table, file_type: &str) -> String {
    let metadata = table.metadata();
    let snapshot = metadata.current_snapshot_id().unwrap();
    let path = format!(
        "{}/metadata/{}.{}",
        metadata.location(),
        snapshot,
        file_type
    );
    let output = table.file_io().new_output(&path).unwrap();
    output.write(Default::default()).await.unwrap();
    path
}

fn ident(name: &str) -> TableIdent {
    TableIdent::from_strs([NAMESPACE, name]).unwrap()
}

fn now_ms() -> i64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    now.as_millis() as i64
}

fn arrow_schema(schema: &Schema) -> ArrowSchemaRef {
    Arc::new(schema_to_arrow_schema(schema).unwrap())
}

fn to_batch(schema: &ArrowSchemaRef, columns: Vec<ArrayRef>) -> RecordBatch {
    let columns = columns
        .iter()
        .zip(schema.fields())
        .map(|(column, field)| cast(column, field.data_type()).unwrap())
        .collect();
    RecordBatch::try_new(schema.clone(), columns).unwrap()
}

fn partitions(table: &Table, batch: RecordBatch) -> Vec<(Option<PartitionKey>, RecordBatch)> {
    let metadata = table.metadata();
    let spec = metadata.default_partition_spec().clone();
    if spec.is_unpartitioned() {
        return vec![(None, batch)];
    }
    RecordBatchPartitionSplitter::try_new_with_computed_values(
        metadata.current_schema().clone(),
        spec,
    )
    .unwrap()
    .split(&batch)
    .unwrap()
    .into_iter()
    .map(|(key, batch)| (Some(key), batch))
    .collect()
}

fn file_writer(
    table: &Table,
    schema: SchemaRef,
    properties: WriterProperties,
) -> RollingFileWriterBuilder<
    ParquetWriterBuilder,
    DefaultLocationGenerator,
    DefaultFileNameGenerator,
> {
    RollingFileWriterBuilder::new(
        ParquetWriterBuilder::new(properties, schema),
        usize::MAX,
        table.file_io().clone(),
        DefaultLocationGenerator::new(table.metadata()).unwrap(),
        DefaultFileNameGenerator::new(
            uuid::Uuid::new_v4().to_string(),
            None,
            DataFileFormat::Parquet,
        ),
    )
}
