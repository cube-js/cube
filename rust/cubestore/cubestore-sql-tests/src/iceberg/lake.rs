//! Writes the Iceberg tables that tests read, without going through Cube Store.

use super::catalog_server::CatalogServer;
use crate::SqlClient;
use arrow_avro::writer::AvroWriter;
use datafusion::arrow::array::{ArrayRef, AsArray, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Int64Type, SchemaRef as ArrowSchemaRef};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::file::metadata::FileMetaData;
use datafusion::parquet::file::properties::WriterProperties;
use datafusion::parquet::file::reader::{FileReader, SerializedFileReader};
use futures::TryStreamExt;
use iceberg::arrow::{schema_to_arrow_schema, RecordBatchPartitionSplitter};
use iceberg::io::LocalFsStorageFactory;
use iceberg::metadata_columns::{
    RESERVED_COL_NAME_LAST_UPDATED_SEQUENCE_NUMBER, RESERVED_COL_NAME_ROW_ID,
};
use iceberg::spec::{
    BlobMetadata, DataContentType, DataFile, DataFileBuilder, DataFileFormat, FormatVersion,
    Literal, ManifestListWriter, ManifestWriterBuilder, NestedField, Operation, PartitionKey,
    PartitionStatisticsFile, Schema, SchemaRef, Snapshot, SnapshotReference, SnapshotRetention,
    StatisticsFile, Struct, Summary, Transform, Type, UnboundPartitionField, UnboundPartitionSpec,
    MAIN_BRANCH,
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
use orc_rust::ArrowWriterBuilder;
use std::collections::HashMap;
use std::fs::File;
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
                .with_spec_id(0)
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
            .properties([("format-version".to_string(), "2".to_string())])
            .build();
        self.catalog
            .create_table(namespace, creation)
            .await
            .unwrap();
    }

    pub async fn create_table_of_version_1(&self, name: &str, columns: Vec<(&str, Type)>) {
        let fields = columns.into_iter().enumerate();
        let fields = fields.map(|(i, (name, t))| NestedField::optional(i as i32 + 1, name, t));
        let creation = TableCreation::builder()
            .name(name.to_string())
            .schema(
                Schema::builder()
                    .with_fields(fields.map(Into::into))
                    .build()
                    .unwrap(),
            )
            .properties([("format-version".to_string(), "1".to_string())])
            .build();
        let namespace = NamespaceIdent::new(NAMESPACE.to_string());
        self.catalog
            .create_table(&namespace, creation)
            .await
            .unwrap();
    }

    pub async fn create_table_of(&self, name: &str, schema: Schema) {
        let creation = TableCreation::builder()
            .name(name.to_string())
            .schema(schema.clone())
            .properties([("format-version".to_string(), "2".to_string())])
            .build();
        let namespace = NamespaceIdent::new(NAMESPACE.to_string());
        self.catalog
            .create_table(&namespace, creation)
            .await
            .unwrap();
        // A new table gets new field ids.
        self.change_schema(name, schema).await;
    }

    /// Adds a snapshot with a file that has these bytes. The id is that of the column by which it
    /// deletes rows, if it does.
    pub async fn add_file(
        &self,
        name: &str,
        content: DataContentType,
        format: DataFileFormat,
        bytes: &[u8],
        rows: u64,
        equality_id: Option<i32>,
    ) -> DataFile {
        let partition = Struct::empty();
        self.add_file_to(name, partition, content, format, bytes, rows, equality_id)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn add_file_to(
        &self,
        name: &str,
        partition: Struct,
        content: DataContentType,
        format: DataFileFormat,
        bytes: &[u8],
        rows: u64,
        equality_id: Option<i32>,
    ) -> DataFile {
        let table = self.table(name).await;
        let location = table.metadata().location();
        let path = format!("{}/data/{}.{}", location, uuid::Uuid::new_v4(), format);
        let output = table.file_io().new_output(&path).unwrap();
        output.write(bytes.to_vec().into()).await.unwrap();
        let file = DataFileBuilder::default()
            .content(content)
            .file_path(path)
            .file_format(format)
            .file_size_in_bytes(bytes.len() as u64)
            .record_count(rows)
            .partition(partition)
            .partition_spec_id(0)
            .equality_ids(equality_id.map(|id| vec![id]))
            .build()
            .unwrap();
        match content {
            DataContentType::Data => self.commit_data(&table, vec![file.clone()]).await,
            _ => self.commit_deletes(&table, vec![file.clone()]).await,
        }
        file
    }

    /// Like `append`, but the files are not always Parquet. Others have no field ids.
    pub async fn append_as(
        &self,
        name: &str,
        format: DataFileFormat,
        columns: Vec<ArrayRef>,
    ) -> DataFile {
        if format == DataFileFormat::Parquet {
            return self.append(name, columns).await.remove(0);
        }
        let table = self.table(name).await;
        let batch = to_batch(&arrow_schema(table.metadata().current_schema()), columns);
        let (bytes, rows) = (encode(&batch, format), batch.num_rows() as u64);
        self.add_file(name, DataContentType::Data, format, &bytes, rows, None)
            .await
    }

    /// Adds a data file that may lack columns, to a table that is partitioned by one column.
    pub async fn append_to_partition(
        &self,
        name: &str,
        format: DataFileFormat,
        partition: Option<Literal>,
        columns: Vec<(&str, ArrayRef)>,
    ) {
        let table = self.table(name).await;
        let all = arrow_schema(table.metadata().current_schema());
        // The fields have the ids by which the columns of Parquet files are found.
        let fields = columns.iter().map(|(name, _)| all.index_of(name).unwrap());
        let schema = Arc::new(all.project(&fields.collect::<Vec<_>>()).unwrap());
        let batch = to_batch(&schema, columns.into_iter().map(|(_, c)| c).collect());
        let (bytes, rows) = (encode(&batch, format), batch.num_rows() as u64);
        let (partition, content) = (Struct::from_iter([partition]), DataContentType::Data);
        self.add_file_to(name, partition, content, format, &bytes, rows, None)
            .await;
    }

    /// Deletes rows of a partition by the value of a column.
    pub async fn delete_from_partition(
        &self,
        name: &str,
        partition: Literal,
        column: &str,
        values: ArrayRef,
    ) {
        let table = self.table(name).await;
        let all = arrow_schema(table.metadata().current_schema());
        let schema = Arc::new(all.project(&[all.index_of(column).unwrap()]).unwrap());
        let id = table.metadata().current_schema().field_id_by_name(column);
        let batch = to_batch(&schema, vec![values]);
        let (partition, content) = (
            Struct::from_iter([Some(partition)]),
            DataContentType::EqualityDeletes,
        );
        let format = DataFileFormat::Parquet;
        let (bytes, rows) = (encode(&batch, format), batch.num_rows() as u64);
        self.add_file_to(name, partition, content, format, &bytes, rows, id)
            .await;
    }

    pub async fn delete_positions_as(
        &self,
        name: &str,
        format: DataFileFormat,
        file: &DataFile,
        positions: Vec<i64>,
    ) {
        if format == DataFileFormat::Parquet {
            return self.delete_positions(name, file, positions).await;
        }
        let rows = positions.len() as u64;
        let paths = StringArray::from(vec![file.file_path(); positions.len()]);
        let batch = to_batch(
            &arrow_schema(&position_delete_schema()),
            vec![Arc::new(paths), Arc::new(Int64Array::from(positions))],
        );
        let (content, bytes) = (DataContentType::PositionDeletes, encode(&batch, format));
        self.add_file(name, content, format, &bytes, rows, None)
            .await;
    }

    /// Deletes one row of each data file. The delete file doesn't tell which files it is about.
    pub async fn delete_position_of_all(&self, name: &str, position: i64) {
        let files = self.files(name).await;
        let mut paths = files.iter().map(|f| f.file_path()).collect::<Vec<_>>();
        paths.sort();
        let batch = to_batch(
            &arrow_schema(&position_delete_schema()),
            vec![
                Arc::new(StringArray::from(paths.clone())),
                Arc::new(Int64Array::from(vec![position; paths.len()])),
            ],
        );
        let format = DataFileFormat::Parquet;
        let (content, bytes) = (DataContentType::PositionDeletes, encode(&batch, format));
        let rows = paths.len() as u64;
        self.add_file(name, content, format, &bytes, rows, None)
            .await;
    }

    pub async fn delete_equal_as(
        &self,
        name: &str,
        format: DataFileFormat,
        column: &str,
        values: ArrayRef,
    ) {
        let table = self.table(name).await;
        let id = table.metadata().current_schema().field_id_by_name(column);
        if format == DataFileFormat::Parquet {
            return self.delete_equal(name, id.unwrap(), values).await;
        }
        let batch = RecordBatch::try_from_iter([(column, values)]).unwrap();
        let (content, bytes) = (DataContentType::EqualityDeletes, encode(&batch, format));
        self.add_file(name, content, format, &bytes, batch.num_rows() as u64, id)
            .await;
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
        self.commit_data(&table, files.clone()).await;
        files
    }

    async fn commit_data(&self, table: &Table, files: Vec<DataFile>) {
        let transaction = Transaction::new(table);
        transaction
            .fast_append()
            .add_data_files(files)
            .apply(transaction)
            .unwrap()
            .commit(&self.catalog)
            .await
            .unwrap();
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

        let writer = ManifestWriterBuilder::new(
            io.new_output(format!("{}-deletes.avro", prefix)).unwrap(),
            Some(snapshot_id),
            metadata.current_schema().clone(),
            metadata.default_partition_spec().as_ref().clone(),
        );
        let has_row_ids = metadata.format_version() == FormatVersion::V3;
        let mut writer = if has_row_ids {
            writer.build_v3_deletes()
        } else {
            writer.build_v2_deletes()
        };
        for file in files {
            writer.add_file(file, sequence_number).unwrap();
        }
        let manifest = writer.write_manifest_file().await.unwrap();

        let manifest_list = format!("{}-list.avro", prefix);
        let output = io.new_output(&manifest_list).unwrap();
        let output = output.writer().await.unwrap();
        let parent_id = Some(parent.snapshot_id());
        let next_row_id = metadata.next_row_id();
        let mut list = if has_row_ids {
            let first_row_id = Some(next_row_id);
            ManifestListWriter::v3(
                output,
                snapshot_id,
                parent_id,
                sequence_number,
                first_row_id,
            )
        } else {
            ManifestListWriter::v2(output, snapshot_id, parent_id, sequence_number)
        };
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
            .with_row_range(next_row_id, 0)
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
        self.change_schema(name, schema).await;
    }

    /// What expiry of snapshots does to schemas of old ones.
    pub async fn remove_old_schemas(&self, name: &str) {
        let table = self.table(name).await;
        let metadata = table.metadata();
        let ids = metadata.schemas_iter().map(|s| s.schema_id());
        let schema_ids = ids.filter(|id| *id != metadata.current_schema_id());
        let update = TableUpdate::RemoveSchemas {
            schema_ids: schema_ids.collect(),
        };
        self.commit(&ident(name), vec![update]).await;
    }

    pub async fn change_schema(&self, name: &str, schema: Schema) {
        let updates = vec![
            TableUpdate::AddSchema { schema },
            // The one that was just added.
            TableUpdate::SetCurrentSchema { schema_id: -1 },
        ];
        self.commit(&ident(name), updates).await;
    }

    /// Forgets all but the current snapshot and schema.
    pub async fn clean_metadata(&self, name: &str) {
        let table = self.table(name).await;
        let metadata = table.metadata();
        let current = metadata.current_snapshot().unwrap().snapshot_id();
        let snapshots = metadata.snapshots().map(|s| s.snapshot_id());
        let schemas = metadata.schemas_iter().map(|s| s.schema_id());
        let updates = vec![
            TableUpdate::RemoveSnapshots {
                snapshot_ids: snapshots.filter(|id| *id != current).collect(),
            },
            TableUpdate::RemoveSchemas {
                schema_ids: schemas
                    .filter(|id| *id != metadata.current_schema_id())
                    .collect(),
            },
        ];
        self.commit(&ident(name), updates).await;
    }

    /// Partitions the files written from now on in another way.
    pub async fn change_partitions(&self, name: &str, field_id: i32, by: &str, how: Transform) {
        let table = self.table(name).await;
        let ids = table.metadata().partition_specs_iter().map(|s| s.spec_id());
        let spec_id = ids.max().unwrap() + 1;
        let field = UnboundPartitionField::builder()
            .source_ids(vec![field_id])
            .name(by.to_string())
            .transform(how)
            .build()
            .unwrap();
        let spec = UnboundPartitionSpec::builder().with_spec_id(spec_id);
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

    /// The metadata of a Parquet file that is in the warehouse.
    pub fn parquet_metadata(&self, file: &DataFile) -> FileMetaData {
        let path = file.file_path().trim_start_matches("file://");
        let file = SerializedFileReader::new(File::open(path).unwrap()).unwrap();
        file.metadata().file_metadata().clone()
    }

    /// The value of the first column (-1 for null), the id of the row and the last commit that changed
    /// it, for all rows.
    pub async fn row_lineage(&self, name: &str) -> Vec<(i64, Option<i64>, Option<i64>)> {
        let table = self.table(name).await;
        let first = table.metadata().current_schema().as_struct().fields()[0].clone();
        let columns = [
            first.name.as_str(),
            RESERVED_COL_NAME_ROW_ID,
            RESERVED_COL_NAME_LAST_UPDATED_SEQUENCE_NUMBER,
        ];
        let scan = table.scan().select(columns).build().unwrap();
        let batches = scan.to_arrow().await.unwrap();
        let batches: Vec<RecordBatch> = batches.try_collect().await.unwrap();
        let mut rows = Vec::new();
        for batch in batches {
            let columns = batch.columns().iter().map(|column| {
                let column = cast(column, &DataType::Int64).unwrap();
                column.as_primitive::<Int64Type>().iter().collect()
            });
            let columns = columns.collect::<Vec<Vec<_>>>();
            rows.extend(
                (0..batch.num_rows())
                    .map(|i| (columns[0][i].unwrap_or(-1), columns[1][i], columns[2][i])),
            );
        }
        rows.sort();
        rows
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

pub(super) fn encode(batch: &RecordBatch, format: DataFileFormat) -> Vec<u8> {
    let mut bytes = Vec::new();
    match format {
        DataFileFormat::Avro => {
            let mut writer = AvroWriter::new(&mut bytes, batch.schema().as_ref().clone()).unwrap();
            writer.write(batch).unwrap();
            writer.finish().unwrap();
        }
        DataFileFormat::Orc => {
            let writer = ArrowWriterBuilder::new(&mut bytes, batch.schema());
            let mut writer = writer.try_build().unwrap();
            writer.write(batch).unwrap();
            writer.close().unwrap();
        }
        DataFileFormat::Parquet => {
            let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), None).unwrap();
            writer.write(batch).unwrap();
            writer.close().unwrap();
        }
        _ => panic!("Can't write {}", format),
    }
    bytes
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
