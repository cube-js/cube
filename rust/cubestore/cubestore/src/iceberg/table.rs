use crate::iceberg::branches::on_branch;
use crate::iceberg::distributed::QueryWorkers;
use crate::iceberg::join_filters::{JoinFilterWait, ScanFilters};
use crate::iceberg::output::mark_fixed;
use crate::iceberg::scan::IcebergScan;
use crate::iceberg::splits::{
    is_partition_value, retyped_columns, with_predicate, with_schema, IcebergSplits,
};
use crate::iceberg::statistics::StatisticsCache;
use crate::iceberg::write::{
    insert_without_partitions, nullable_columns, PartitionValuesExec, WriteInputExec,
};
use async_trait::async_trait;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::Session;
use datafusion::common::utils::project_schema;
use datafusion::common::{not_impl_err, plan_err};
use datafusion::datasource::source::DataSourceExec;
use datafusion::datasource::{TableProvider, TableType};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_expr::expressions::{cast, Column};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionConfig;
use futures::TryStreamExt;
use iceberg::arrow::{datum_to_arrow_type_with_ree, schema_to_arrow_schema};
use iceberg::expr::Predicate;
use iceberg::metadata_columns::{
    get_metadata_field_id, is_metadata_column_name, RESERVED_COL_NAME_FILE,
    RESERVED_COL_NAME_LAST_UPDATED_SEQUENCE_NUMBER, RESERVED_COL_NAME_POS,
    RESERVED_COL_NAME_ROW_ID,
};
use iceberg::scan::FileScanTask;
use iceberg::spec::{
    DataFileFormat, Datum, FormatVersion, NestedFieldRef, PartitionSpecRef, PrimitiveType,
    Schema as IcebergSchema, SchemaRef as IcebergSchemaRef, SnapshotRef, Type, MAIN_BRANCH,
};
use iceberg::table::Table;
use iceberg::{expr::Bind, Catalog, Runtime};
use iceberg_datafusion::read::convert_filters_to_predicate;
use iceberg_datafusion::{to_datafusion_error, IcebergCatalogTableProvider};
use parking_lot::Mutex;
use std::collections::hash_map::Entry;
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Duration;

/// One snapshot of an Iceberg table, the current one unless `at` picked another. The table's
/// metadata is not loaded again, so every scan of a query sees the same snapshot.
#[derive(Debug, Clone)]
pub struct IcebergTable {
    catalog: Arc<dyn Catalog>,
    table: Table,
    /// The branch that writes go to. Its latest snapshot is the current one of `table`.
    branch: String,
    schema: SchemaRef,
    /// Columns at the end of `schema` that are not in the table.
    added_columns: usize,
    /// The snapshot that the query asked for, if not for the current state.
    version: Option<SnapshotRef>,
    /// The condition of all rows that scans read, for tables that tell where the rows are.
    scanned: Option<Arc<Mutex<Option<Predicate>>>>,
    /// Tells kept results of this source from those of others.
    source: Option<Arc<[u8]>>,
}

impl IcebergTable {
    /// The write loads the table again and takes the columns of its input by position, so they
    /// have to be planned for the columns that it finds.
    async fn check_unchanged(&self) -> Result<()> {
        let name = self.table.identifier();
        let now = self.catalog.load_table(name).await;
        let now = now.map_err(to_datafusion_error)?;
        let (now, planned) = (now.metadata(), self.table.metadata());
        // The commit reads what the writers return with the partitioning and format that were planned.
        if now.uuid() != planned.uuid()
            || now.current_schema_id() != planned.current_schema_id()
            || now.default_partition_spec_id() != planned.default_partition_spec_id()
            || now.format_version() != planned.format_version()
        {
            return plan_err!(
                "Table {name} was changed while the statement was planned, repeat the statement"
            );
        }
        Ok(())
    }

    pub fn try_new(catalog: Arc<dyn Catalog>, table: Table) -> Result<Self> {
        let schema = arrow_schema(table.metadata().current_schema())?;
        Ok(Self {
            catalog,
            table,
            branch: MAIN_BRANCH.to_string(),
            schema,
            added_columns: 0,
            version: None,
            scanned: None,
            source: None,
        })
    }

    /// The table as it was at `snapshot`, with the columns it had.
    pub fn at(&self, snapshot: SnapshotRef) -> Result<Self> {
        let schema = snapshot.schema(self.table.metadata());
        Ok(Self {
            catalog: self.catalog.clone(),
            table: self.table.clone(),
            branch: self.branch.clone(),
            schema: arrow_schema(schema.map_err(to_datafusion_error)?.as_ref())?,
            added_columns: 0,
            version: Some(snapshot),
            scanned: None,
            source: self.source.clone(),
        })
    }

    /// The table as writes to a branch see it: the rows of the branch, with the columns that the
    /// table has now.
    pub fn on_branch(mut self, branch: &str, runtime: Runtime) -> Result<Self> {
        self.table = on_branch(&self.table, branch, runtime)
            .map_err(|e| DataFusionError::Plan(e.message().to_string()))?;
        self.branch = branch.to_string();
        Ok(self)
    }

    /// Adds the columns `_file` and `_pos`, by which the rows can be deleted, and, if
    /// `keeps_row_ids`, `_row_id`, which an updated row keeps.
    pub fn with_positions(mut self, keeps_row_ids: bool) -> Result<Self> {
        let mut reserved = vec![
            Field::new(RESERVED_COL_NAME_FILE, DataType::Utf8View, false),
            Field::new(RESERVED_COL_NAME_POS, DataType::Int64, false),
        ];
        if keeps_row_ids {
            reserved.push(row_id_column());
        }
        self = self.with_reserved(reserved)?;
        self.scanned = Some(Default::default());
        Ok(self)
    }

    /// Adds what tells other engines how a row changed: its id, and the commit that changed it last.
    /// Tables of earlier format versions don't have it.
    pub fn with_lineage(self) -> Result<Self> {
        if !self.has_row_ids() {
            return Ok(self);
        }
        let name = RESERVED_COL_NAME_LAST_UPDATED_SEQUENCE_NUMBER;
        let changed_by = Field::new(name, DataType::Int64, true);
        self.with_reserved(vec![row_id_column(), changed_by])
    }

    fn with_reserved(mut self, reserved: Vec<Field>) -> Result<Self> {
        for field in &reserved {
            if self.schema.index_of(field.name()).is_ok() {
                return plan_err!(
                    "Rows of iceberg table {} can't be changed, because it has a column with the reserved name '{}'",
                    self.table.identifier(),
                    field.name()
                );
            }
        }
        self.added_columns = reserved.len();
        let fields = self.schema.fields().iter().map(|f| f.as_ref().clone());
        let fields = fields.chain(reserved).collect::<Vec<_>>();
        let metadata = self.schema.metadata().clone();
        self.schema = Arc::new(Schema::new_with_metadata(fields, metadata));
        Ok(self)
    }

    pub fn has_row_ids(&self) -> bool {
        self.table.metadata().format_version() >= FormatVersion::V3
    }

    pub fn table(&self) -> &Table {
        &self.table
    }

    pub fn branch(&self) -> &str {
        &self.branch
    }

    pub fn catalog(&self) -> &Arc<dyn Catalog> {
        &self.catalog
    }

    /// The columns of the table itself.
    pub fn table_schema(&self) -> SchemaRef {
        if self.added_columns == 0 {
            return self.schema.clone();
        }
        let fields = self.schema.fields();
        let fields = fields
            .iter()
            .take(fields.len() - self.added_columns)
            .cloned();
        Arc::new(Schema::new(fields.collect::<Vec<_>>()))
    }

    /// The condition of all rows that were read. `None` if there was no scan.
    pub fn scanned_rows(&self) -> Option<Predicate> {
        self.scanned.as_ref()?.lock().clone()
    }

    pub fn with_source(mut self, source: Arc<[u8]>) -> Self {
        self.source = Some(source);
        self
    }

    /// Reads files of the table, whose tasks are for the columns of `schema`.
    pub fn scan_splits(
        &self,
        config: &SessionConfig,
        schema: SchemaRef,
        splits: IcebergSplits,
    ) -> IcebergScan {
        IcebergScan::new(
            config,
            schema,
            self.table.file_io().clone(),
            self.table.reader_builder(),
            Arc::new(splits),
        )
    }

    /// The columns that the table has in this version.
    fn version_schema(&self) -> Result<IcebergSchemaRef> {
        let metadata = self.table.metadata();
        match &self.version {
            Some(snapshot) => snapshot.schema(metadata).map_err(to_datafusion_error),
            None => Ok(metadata.current_schema().clone()),
        }
    }

    fn field_ids(&self, projected: &Schema) -> Result<Vec<i32>> {
        let schema = self.version_schema()?;
        let fields = self.schema.fields();
        let added = &fields[fields.len() - self.added_columns..];
        let ids = projected.fields().iter().map(|field| {
            if added.iter().any(|f| f.name() == field.name()) {
                return get_metadata_field_id(field.name()).map_err(to_datafusion_error);
            }
            // A scan would return the metadata instead of the column.
            if is_metadata_column_name(field.name()) {
                return plan_err!(
                    "Column '{}' of iceberg table {} can't be read, because its name is reserved",
                    field.name(),
                    self.table.identifier()
                );
            }
            schema.field_id_by_name(field.name()).ok_or_else(|| {
                DataFusionError::Internal(format!("Iceberg table lacks column {}", field.name()))
            })
        });
        ids.collect()
    }

    /// All files with all columns, to write them again.
    pub async fn all_files(&self) -> Result<Vec<FileScanTask>> {
        self.field_ids(&self.schema)?;
        self.plan_files(&self.schema, &[]).await
    }

    async fn plan_files(&self, projected: &Schema, filters: &[Expr]) -> Result<Vec<FileScanTask>> {
        let columns = projected.fields().iter().map(|f| f.name());
        let mut scan = self.table.scan().select(columns);
        if let Some(snapshot) = &self.version {
            scan = scan.snapshot_id(snapshot.snapshot_id());
        }
        if let Some(predicate) = convert_filters_to_predicate(filters) {
            scan = scan.with_filter(predicate);
        }
        let files = scan
            .build()
            .map_err(to_datafusion_error)?
            .plan_files()
            .await
            .map_err(to_datafusion_error)?
            .try_collect::<Vec<_>>()
            .await
            .map_err(to_datafusion_error)?;
        let files = self.keep_columns_of_deletes(files)?;
        self.keep_safe_filters(files, filters)
    }

    /// Deletes can compare a column that was dropped after them. This adds such columns to the
    /// schemas of files, as they were in the last schema that had them.
    fn keep_columns_of_deletes(&self, mut files: Vec<FileScanTask>) -> Result<Vec<FileScanTask>> {
        let metadata = self.table.metadata();
        let schema = self.version_schema()?;
        let deletes = files.iter().flat_map(|f| f.deletes());
        let dropped = deletes
            .flat_map(|d| d.equality_ids().unwrap_or_default())
            .filter(|id| schema.field_by_id(**id).is_none())
            .copied()
            .collect::<BTreeSet<_>>();
        if dropped.is_empty() {
            return Ok(files);
        }
        let mut fields = schema.as_struct().fields().to_vec();
        for id in dropped {
            let before = metadata.schemas_iter().filter_map(|s| {
                let mut fields = s.as_struct().fields().iter();
                Some((s.schema_id(), fields.find(|f| f.id == id)?))
            });
            let Some((_, field)) = before.max_by_key(|(schema_id, _)| *schema_id) else {
                return not_impl_err!(
                    "Can't apply deletes by the dropped column with the id {}: the table has no \
                     schema with it at the top level",
                    id
                );
            };
            let mut field = field.as_ref().clone();
            // Files from after the drop lack it.
            field.required = false;
            // Another column can have the name now.
            if fields.iter().any(|f| f.name == field.name) {
                field.name = format!("{} (dropped, id {})", field.name, id);
            }
            fields.push(field.into());
        }
        let schema = iceberg::spec::Schema::builder()
            .with_schema_id(schema.schema_id())
            .with_fields(fields)
            .with_identifier_field_ids(schema.identifier_field_ids())
            .build()
            .map_err(to_datafusion_error)?;
        let schema = Arc::new(schema);
        for file in &mut files {
            *file = with_schema(file, schema.clone())?;
        }
        Ok(files)
    }

    /// Takes filters away from the Parquet reader that it would lose rows by. It compares the page
    /// statistics of a file by the type that the column has in the query. And it takes a column that the
    /// file lacks for null, even if the value is the default or that of the partition.
    fn keep_safe_filters(
        &self,
        mut files: Vec<FileScanTask>,
        filters: &[Expr],
    ) -> Result<Vec<FileScanTask>> {
        let metadata = self.table.metadata();
        let schema = self.version_schema()?;
        let retyped = retyped_columns(metadata);
        let is_changed =
            |field: &NestedFieldRef| field.initial_default.is_some() || retyped.contains(&field.id);
        // The filters that are safe for files of a partition spec. None if all are.
        let safe_filters = |spec: Option<&PartitionSpecRef>| {
            let is_safe = |filter: &&Expr| {
                filter.column_refs().iter().all(|c| {
                    let field = schema.field_by_name(&c.name);
                    field.is_some_and(|f| !is_changed(f) && !is_partition_value(spec, f.id))
                })
            };
            let safe = filters.iter().filter(is_safe).cloned().collect::<Vec<_>>();
            if safe.len() == filters.len() {
                return Ok(None);
            }
            let predicate = convert_filters_to_predicate(&safe)
                .map(|p| p.rewrite_not().bind(schema.clone(), true))
                .transpose();
            predicate.map(Some).map_err(to_datafusion_error)
        };
        let mut by_spec = HashMap::new();
        for file in &mut files {
            if file.data_file_format() != DataFileFormat::Parquet {
                continue;
            }
            let spec = file.partition_spec();
            let predicate = match by_spec.entry(spec.map(|s| s.spec_id())) {
                Entry::Occupied(known) => known.into_mut(),
                Entry::Vacant(new) => new.insert(safe_filters(spec)?),
            };
            if let Some(predicate) = predicate {
                *file = with_predicate(file, predicate.clone())?;
            }
        }
        Ok(files)
    }
}

pub fn arrow_schema(iceberg_schema: &IcebergSchema) -> Result<SchemaRef> {
    let schema = schema_to_arrow_schema(iceberg_schema).map_err(to_datafusion_error)?;
    let fields = schema
        .fields()
        .iter()
        .zip(iceberg_schema.as_struct().fields())
        .map(|(field, from)| match from.field_type.as_ref() {
            Type::Primitive(PrimitiveType::Fixed(_)) => {
                Arc::new(mark_fixed(field.as_ref().clone()))
            }
            _ => field.clone(),
        })
        .collect::<Vec<_>>();
    let schema = Schema::new_with_metadata(fields, schema.metadata().clone());
    Ok(Arc::new(schema))
}

/// Null in files from before the table got format version 3.
fn row_id_column() -> Field {
    Field::new(RESERVED_COL_NAME_ROW_ID, DataType::Int64, true)
}

/// The columns as the reader returns them. The path of the file is the same in all rows of a batch,
/// in a form that not all steps of a plan can work with.
fn read_schema(schema: &Schema) -> Schema {
    let fields = schema.fields().iter().map(|field| {
        if field.name() == RESERVED_COL_NAME_FILE && field.data_type() == &DataType::Utf8View {
            let read_type = datum_to_arrow_type_with_ree(&Datum::string(""));
            return Arc::new(field.as_ref().clone().with_data_type(read_type));
        }
        field.clone()
    });
    Schema::new_with_metadata(fields.collect::<Vec<_>>(), schema.metadata().clone())
}

#[async_trait]
impl TableProvider for IcebergTable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = project_schema(&self.schema, projection)?;
        if let Some(scanned) = &self.scanned {
            let read = convert_filters_to_predicate(filters).unwrap_or(Predicate::AlwaysTrue);
            let mut scanned = scanned.lock();
            *scanned = match scanned.take() {
                // The same again if the statement is planned again for other workers.
                Some(before) if before != read => Some(before.or(read)),
                _ => Some(read),
            };
        }
        let config = state.config();
        let cache = config.get_extension::<StatisticsCache>();
        let current = self.table.metadata().current_snapshot();
        let snapshot = self.version.as_ref().or(current);
        let statistics = async {
            match cache.zip(snapshot) {
                Some((cache, snapshot)) => {
                    cache.load(&self.table, snapshot, self.source.clone()).await
                }
                None => Default::default(),
            }
        };
        let (files, statistics) = tokio::join!(self.plan_files(&schema, filters), statistics);
        let files = files?;
        let nodes = config
            .get_extension::<QueryWorkers>()
            .map_or(1, |w| w.urls().len());
        let splits = IcebergSplits::try_new(files, config.target_partitions(), nodes)?;
        let columns = statistics.columns(&schema, &self.field_ids(&schema)?, splits.num_rows());
        let splits = splits
            .with_statistics(columns, statistics.rows())
            .with_source(self.source.clone());
        let wait = config.get_extension::<JoinFilterWait>();
        let wait = wait.map_or(Duration::ZERO, |wait| wait.0);
        let source = self
            .scan_splits(config, Arc::new(read_schema(&schema)), splits)
            .with_limit(limit)
            .with_filters(ScanFilters::of_table(
                self.table.clone(),
                snapshot.cloned(),
                wait,
            ));
        let scan = DataSourceExec::from_data_source(source);
        if scan.schema() == schema {
            return Ok(scan);
        }
        let columns = schema.fields().iter().enumerate().map(|(i, field)| {
            let column = Arc::new(Column::new(field.name(), i));
            let column = cast(column, &scan.schema(), field.data_type().clone())?;
            Ok((column, field.name().clone()))
        });
        let columns = columns.collect::<Result<Vec<_>>>()?;
        Ok(Arc::new(ProjectionExec::try_new(columns, scan)?))
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        // The scan skips files and rows with the filters it can convert, and drops the others.
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }

    async fn insert_into(
        &self,
        state: &dyn Session,
        input: Arc<dyn ExecutionPlan>,
        insert_op: InsertOp,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let input = Arc::new(WriteInputExec::try_new(
            input,
            &nullable_columns(&self.schema()),
        )?);
        let ident = self.table.identifier();
        // Wrong if the table was changed, which `check_unchanged` finds.
        let is_unpartitioned = (self.table.metadata().default_partition_spec()).is_unpartitioned();
        let plan = if is_unpartitioned && insert_op == InsertOp::Append {
            // The library fails to sort by partitions that a table doesn't have anymore, if it still
            // has the property that asks for it.
            let table = self.catalog.load_table(ident).await;
            let table = table.map_err(to_datafusion_error)?;
            let partitions = state.config().target_partitions();
            insert_without_partitions(self.catalog.clone(), table, input, partitions)?
        } else {
            let provider = IcebergCatalogTableProvider::try_new(
                self.catalog.clone(),
                ident.namespace().clone(),
                ident.name(),
            );
            provider.await?.insert_into(state, input, insert_op).await?
        };
        self.check_unchanged().await?;
        PartitionValuesExec::replace_projections(plan)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::prelude::SessionContext;
    use iceberg::memory::{MemoryCatalogBuilder, MEMORY_CATALOG_WAREHOUSE};
    use iceberg::spec::{
        FormatVersion, NestedField, Schema, Transform, UnboundPartitionField, UnboundPartitionSpec,
    };
    use iceberg::{CatalogBuilder, NamespaceIdent, TableCommit, TableCreation, TableUpdate};
    use std::collections::HashMap;

    #[tokio::test]
    async fn rows_are_not_written_to_a_changed_table() {
        let warehouse = HashMap::from([(
            MEMORY_CATALOG_WAREHOUSE.to_string(),
            "memory:/lake".to_string(),
        )]);
        let catalog = MemoryCatalogBuilder::default().load("lake", warehouse);
        let catalog: Arc<dyn Catalog> = Arc::new(catalog.await.unwrap());
        let namespace = NamespaceIdent::new("db".to_string());
        catalog
            .create_namespace(&namespace, HashMap::new())
            .await
            .unwrap();
        let create = |column: &str| {
            let long = Type::Primitive(PrimitiveType::Long);
            let schema = Schema::builder()
                .with_fields([Arc::new(NestedField::optional(1, column, long))])
                .build();
            let table = TableCreation::builder()
                .name("t".to_string())
                .schema(schema.unwrap())
                .build();
            catalog.create_table(&namespace, table)
        };
        let table = create("a").await.unwrap();
        let ident = table.identifier().clone();
        let provider = IcebergTable::try_new(catalog.clone(), table).unwrap();
        let state = SessionContext::new().state();
        let insert = || {
            let input = Arc::new(EmptyExec::new(provider.schema()));
            provider.insert_into(&state, input, InsertOp::Append)
        };
        insert().await.unwrap();

        // The same table and columns, but other partitions or another format.
        let field = UnboundPartitionField::builder()
            .source_ids(vec![1])
            .name("a".to_string())
            .transform(Transform::Identity)
            .build()
            .unwrap();
        let spec = UnboundPartitionSpec::builder()
            .add_partition_field(field)
            .unwrap()
            .build();
        let format_version = FormatVersion::V3;
        for updates in [
            vec![
                TableUpdate::AddSpec { spec },
                TableUpdate::SetDefaultSpec { spec_id: -1 },
            ],
            vec![
                TableUpdate::SetDefaultSpec { spec_id: 0 },
                TableUpdate::UpgradeFormatVersion { format_version },
            ],
        ] {
            let commit = TableCommit::builder()
                .ident(ident.clone())
                .updates(updates)
                .requirements(vec![])
                .build();
            catalog.update_table(commit).await.unwrap();
            let error = insert().await.unwrap_err().to_string();
            assert!(error.contains("repeat the statement"), "{}", error);
        }

        catalog.drop_table(&ident).await.unwrap();
        create("b").await.unwrap();
        let error = insert().await.unwrap_err().to_string();
        assert!(error.contains("repeat the statement"), "{}", error);
    }
}
