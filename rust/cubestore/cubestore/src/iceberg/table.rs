use crate::iceberg::distributed::QueryWorkers;
use crate::iceberg::output::mark_fixed;
use crate::iceberg::scan::IcebergScan;
use crate::iceberg::splits::IcebergSplits;
use crate::iceberg::statistics::StatisticsCache;
use crate::iceberg::write::{nullable_columns, PartitionValuesExec, WriteInputExec};
use async_trait::async_trait;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::Session;
use datafusion::common::plan_err;
use datafusion::common::utils::project_schema;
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
    get_metadata_field_id, is_metadata_column_name, RESERVED_COL_NAME_FILE, RESERVED_COL_NAME_POS,
};
use iceberg::scan::FileScanTask;
use iceberg::spec::{Datum, PrimitiveType, Schema as IcebergSchema, SnapshotRef, Type};
use iceberg::table::Table;
use iceberg::Catalog;
use iceberg_datafusion::read::convert_filters_to_predicate;
use iceberg_datafusion::{to_datafusion_error, IcebergCatalogTableProvider};
use parking_lot::Mutex;
use std::sync::Arc;

/// One snapshot of an Iceberg table, the current one unless `at` picked another. The table's
/// metadata is not loaded again, so every scan of a query sees the same snapshot.
#[derive(Debug, Clone)]
pub struct IcebergTable {
    catalog: Arc<dyn Catalog>,
    table: Table,
    schema: SchemaRef,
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
        if now.uuid() != planned.uuid() || now.current_schema_id() != planned.current_schema_id() {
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
            schema,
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
            schema: arrow_schema(schema.map_err(to_datafusion_error)?.as_ref())?,
            version: Some(snapshot),
            scanned: None,
            source: self.source.clone(),
        })
    }

    /// Adds the columns `_file` and `_pos`, by which the rows can be deleted.
    pub fn with_positions(mut self) -> Result<Self> {
        let reserved = [
            Field::new(RESERVED_COL_NAME_FILE, DataType::Utf8View, false),
            Field::new(RESERVED_COL_NAME_POS, DataType::Int64, false),
        ];
        for field in &reserved {
            if self.schema.index_of(field.name()).is_ok() {
                return plan_err!(
                    "Rows of iceberg table {} can't be changed, because it has a column with the reserved name '{}'",
                    self.table.identifier(),
                    field.name()
                );
            }
        }
        let fields = self.schema.fields().iter().map(|f| f.as_ref().clone());
        let fields = fields.chain(reserved).collect::<Vec<_>>();
        let metadata = self.schema.metadata().clone();
        self.schema = Arc::new(Schema::new_with_metadata(fields, metadata));
        self.scanned = Some(Default::default());
        Ok(self)
    }

    pub fn table(&self) -> &Table {
        &self.table
    }

    pub fn catalog(&self) -> &Arc<dyn Catalog> {
        &self.catalog
    }

    /// The columns of the table itself.
    pub fn table_schema(&self) -> SchemaRef {
        if self.scanned.is_none() {
            return self.schema.clone();
        }
        let fields = self.schema.fields();
        let fields = fields.iter().take(fields.len() - 2).cloned();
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
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let source = IcebergScan::new(
            config,
            schema,
            self.table.file_io().clone(),
            self.table.reader_builder(),
            Arc::new(splits),
        )
        .with_limit(limit);
        Ok(DataSourceExec::from_data_source(source))
    }

    fn field_ids(&self, projected: &Schema) -> Result<Vec<i32>> {
        let metadata = self.table.metadata();
        let schema = match &self.version {
            Some(snapshot) => snapshot.schema(metadata).map_err(to_datafusion_error)?,
            None => metadata.current_schema().clone(),
        };
        let ids = projected.fields().iter().map(|field| {
            if self.scanned.is_some() && is_metadata_column_name(field.name()) {
                return get_metadata_field_id(field.name()).map_err(to_datafusion_error);
            }
            schema.field_id_by_name(field.name()).ok_or_else(|| {
                DataFusionError::Internal(format!("Iceberg table lacks column {}", field.name()))
            })
        });
        ids.collect()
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
        scan.build()
            .map_err(to_datafusion_error)?
            .plan_files()
            .await
            .map_err(to_datafusion_error)?
            .try_collect()
            .await
            .map_err(to_datafusion_error)
    }
}

fn arrow_schema(iceberg_schema: &IcebergSchema) -> Result<SchemaRef> {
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
        let statistics = async {
            let current = self.table.metadata().current_snapshot();
            match cache.zip(self.version.as_ref().or(current)) {
                Some((cache, snapshot)) => cache.load(&self.table, snapshot).await,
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
        let read_schema = Arc::new(read_schema(&schema));
        let scan = self.scan_splits(config, read_schema, splits, limit)?;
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
        let table = self.table.identifier();
        let plan = IcebergCatalogTableProvider::try_new(
            self.catalog.clone(),
            table.namespace().clone(),
            table.name(),
        )
        .await?
        .insert_into(state, input, insert_op)
        .await?;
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
    use iceberg::spec::{NestedField, Schema};
    use iceberg::{CatalogBuilder, NamespaceIdent, TableCreation};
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

        catalog.drop_table(&ident).await.unwrap();
        create("b").await.unwrap();
        let error = insert().await.unwrap_err().to_string();
        assert!(error.contains("repeat the statement"), "{}", error);
    }
}
