use crate::iceberg::distributed::{iceberg_scan, QueryWorkers};
use crate::iceberg::files::{count_rows, FileSource};
use crate::iceberg::hive_catalog::HiveCatalog;
use crate::iceberg::hive_tables::definition::Definition;
use crate::iceberg::hive_tables::partitions::{
    directories, is_of_partitions, Directory, PartitionList,
};
use crate::iceberg::join_filters::{FileBounds, JoinFilterWait, ScanFilters};
use crate::iceberg::maintenance::listing::{ListedFile, OpenStorage};
use crate::iceberg::scan::IcebergScan;
use crate::iceberg::splits::IcebergSplits;
use crate::iceberg::statistics::StatisticsCache;
use crate::iceberg::storage::IcebergStorageFactory;
use async_trait::async_trait;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::catalog::Session;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::utils::project_schema;
use datafusion::common::{internal_datafusion_err, not_impl_err};
use datafusion::datasource::source::DataSourceExec;
use datafusion::datasource::{source_as_provider, TableProvider, TableType};
use datafusion::error::Result;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::{Expr, LogicalPlan, TableProviderFilterPushDown};
use datafusion::physical_plan::ExecutionPlan;
use futures::{StreamExt, TryStreamExt};
use hive_metastore::model::Table;
use iceberg::arrow::ArrowReaderBuilder;
use iceberg::expr::{Bind, BoundPredicate};
use iceberg::scan::FileScanTask;
use iceberg::spec::{DataFileFormat, Struct};
use iceberg_datafusion::read::convert_filters_to_predicate;
use iceberg_datafusion::to_datafusion_error;
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;

/// Directories that a query lists at a time.
const CONCURRENT_LISTINGS: usize = 32;
/// The planner does without the number of rows if it takes longer to find.
const COUNT_TIMEOUT: Duration = Duration::from_secs(2);

/// A Hive table as one query sees it. All its scans read the same files.
#[derive(Clone)]
pub struct HiveTable {
    catalog: Arc<HiveCatalog>,
    storage: Arc<IcebergStorageFactory>,
    definition: Arc<Definition>,
    source: Arc<[u8]>,
    found: Arc<Mutex<Found>>,
}

/// What the query has found of the table so far.
#[derive(Default)]
struct Found {
    partitions: Option<Arc<PartitionList>>,
    /// By the names of the partitions that a scan asked for.
    directories: HashMap<Vec<String>, Arc<Vec<Arc<Directory>>>>,
    /// By the location of the directory.
    files: HashMap<String, Arc<Vec<ListedFile>>>,
}

struct PartitionFiles {
    directory: Arc<Directory>,
    files: Arc<Vec<ListedFile>>,
}

impl std::fmt::Debug for HiveTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HiveTable")
            .field("definition", &self.definition)
            .finish_non_exhaustive()
    }
}

impl HiveTable {
    /// `source` tells kept results of this source from those of others.
    pub fn try_new(
        catalog: Arc<HiveCatalog>,
        storage: Arc<IcebergStorageFactory>,
        table: &Table,
        source: Arc<[u8]>,
    ) -> iceberg::Result<Self> {
        Ok(Self {
            catalog,
            storage,
            definition: Arc::new(Definition::try_new(table)?),
            source,
            found: Default::default(),
        })
    }

    /// Finds the files in the partitions that pass the filters.
    async fn find(&self, state: &dyn Session, filters: &[Expr]) -> Result<Vec<PartitionFiles>> {
        // Another scan of the same table waits, and then has what it needs.
        let mut found = self.found.lock().await;
        let directories = if self.definition.partition_columns == 0 {
            Arc::new(vec![Arc::new(Directory {
                location: self.definition.location.clone(),
                values: Struct::empty(),
                bounds: Vec::new(),
            })])
        } else {
            self.find_partitions(&mut found, state, filters).await?
        };
        let new = directories.iter().map(|directory| &directory.location);
        let new = new.filter(|location| !found.files.contains_key(*location));
        let new = self.list(new.collect::<BTreeSet<_>>()).await?;
        found.files.extend(new);
        let files = directories.iter().map(|directory| {
            let files = found.files.get(&directory.location).cloned();
            Ok(PartitionFiles {
                directory: directory.clone(),
                files: files.ok_or_else(|| internal_datafusion_err!("A directory has no list"))?,
            })
        });
        files.collect()
    }

    async fn find_partitions(
        &self,
        found: &mut Found,
        state: &dyn Session,
        filters: &[Expr],
    ) -> Result<Arc<Vec<Arc<Directory>>>> {
        let (database, name) = self.name();
        let partitions = match &found.partitions {
            Some(partitions) => partitions.clone(),
            None => {
                let names = self.catalog.partition_names(database, name).await;
                let names = names.map_err(to_datafusion_error)?;
                let list = Arc::new(PartitionList::try_new(&self.definition, names)?);
                found.partitions.insert(list).clone()
            }
        };
        let selected = partitions.select(state, filters)?;
        let names = selected.iter().map(|name| name.to_string());
        let names = names.collect::<Vec<_>>();
        if let Some(known) = found.directories.get(&names) {
            return Ok(known.clone());
        }
        // Those that were dropped since they were listed are not returned.
        let partitions = self.catalog.partitions(database, name, &selected).await;
        let partitions = partitions.map_err(to_datafusion_error)?;
        let directories = directories(&self.definition, partitions)?.into_iter();
        let directories = Arc::new(directories.map(Arc::new).collect::<Vec<_>>());
        found.directories.insert(names, directories.clone());
        Ok(directories)
    }

    fn name(&self) -> (&str, &str) {
        (&self.definition.database, &self.definition.name)
    }

    async fn list(
        &self,
        locations: BTreeSet<&String>,
    ) -> Result<Vec<(String, Arc<Vec<ListedFile>>)>> {
        let config = self.catalog.file_io().config();
        let is_recursive = self.catalog.has_recursive_directories();
        // Mostly one for all partitions.
        let mut storages: Vec<Arc<OpenStorage>> = Vec::new();
        let mut listings = Vec::with_capacity(locations.len());
        for location in locations {
            let open = storages.iter().find(|storage| storage.has(location));
            let storage = match open {
                Some(storage) => storage.clone(),
                None => {
                    let storage = OpenStorage::of(&self.storage, config, location).await;
                    let storage = Arc::new(storage.map_err(to_datafusion_error)?);
                    storages.push(storage.clone());
                    storage
                }
            };
            let location = location.clone();
            listings.push(async move {
                let files = storage.list(&location, is_recursive).await?;
                let files = files.try_filter(|file| {
                    futures::future::ready(is_data_file(file, &location, is_recursive))
                });
                let files = files.try_collect::<Vec<_>>().await?;
                Ok::<_, iceberg::Error>((location, Arc::new(files)))
            });
        }
        // Not `map` of the stream, whose futures the compiler can't tell are `Send`.
        futures::stream::iter(listings)
            .buffer_unordered(CONCURRENT_LISTINGS)
            .try_collect()
            .await
            .map_err(to_datafusion_error)
    }

    fn task(
        &self,
        partition: &PartitionFiles,
        file: &ListedFile,
        field_ids: &[i32],
        predicate: Option<&BoundPredicate>,
    ) -> Result<FileScanTask> {
        FileScanTask::builder()
            .with_file_size_in_bytes(file.size)
            .with_start(0)
            .with_length(file.size)
            // A file of the same name can be another one the next time.
            .with_data_sequence_number(file.version())
            .with_data_file_path(file.path.clone())
            .with_data_file_format(DataFileFormat::Parquet)
            .with_schema(self.definition.schema.clone())
            .with_project_field_ids(field_ids.to_vec())
            .with_predicate(predicate.cloned())
            .with_partition(Some(partition.directory.values.clone()))
            .with_partition_spec(Some(self.definition.partition_spec.clone()))
            .with_case_sensitive(true)
            .build()
            .map_err(to_datafusion_error)
    }

    fn field_ids(&self, projected: &Schema) -> Result<Vec<i32>> {
        let ids = projected.fields().iter().map(|field| {
            let id = self.definition.schema.field_id_by_name(field.name());
            id.ok_or_else(|| internal_datafusion_err!("Hive table lacks column {}", field.name()))
        });
        ids.collect()
    }

    /// What is known of the partition columns of each file, for the filters of joins.
    fn bounds(&self, partitions: &[PartitionFiles]) -> FileBounds {
        let spec = &self.definition.partition_spec;
        let ids = spec.fields().iter().map(|f| f.source_id);
        let ids = ids.collect::<Vec<_>>();
        let mut result = FileBounds::new();
        for partition in partitions {
            let known = ids.iter().zip(&partition.directory.bounds);
            let known = known.filter_map(|(id, bounds)| Some((*id, bounds.clone()?)));
            let known = known.collect::<HashMap<_, _>>();
            for file in partition.files.iter() {
                if result.insert(file.path.clone(), known.clone()).is_some() {
                    // Two partitions with the same files.
                    return FileBounds::new();
                }
            }
        }
        result
    }

    /// Guesses the number of rows in all files by those of the largest one. Neither the metastore nor
    /// a listing has it.
    async fn estimate_rows(&self, partitions: &[PartitionFiles]) -> Option<usize> {
        let files = partitions
            .iter()
            .flat_map(|partition| partition.files.iter());
        let total = files.clone().map(|file| file.size).sum::<u64>();
        let file = files.max_by_key(|file| file.size)?;
        let count = async {
            let file_io = self.catalog.file_io();
            let open = FileSource::open_version(file_io, &file.path, file.size, file.version());
            count_rows(open.await?).await
        };
        match tokio::time::timeout(COUNT_TIMEOUT, count).await {
            Ok(Ok(rows)) => Some((rows as f64 * (total as f64 / file.size as f64)) as usize),
            // The scan fails for the same reason, if it reads the file.
            Ok(Err(e)) => {
                log::debug!("Can't count the rows of {}: {}", file.path, e);
                None
            }
            Err(_) => None,
        }
    }
}

/// As in Hive, names that start with `_` or `.` are for files that are being written, and other
/// things that are not rows.
fn is_data_file(file: &ListedFile, directory: &str, is_recursive: bool) -> bool {
    let name = file.path.get(directory.trim_end_matches('/').len()..);
    let name = name.unwrap_or_default().trim_start_matches('/');
    file.size > 0
        && !name.split('/').any(|part| part.starts_with(['_', '.']))
        && (is_recursive || !name.contains('/'))
}

/// Makes the scans of a plan list the files of Hive tables again. Returns whether there are any.
pub async fn forget_files(plan: &LogicalPlan) -> Result<bool> {
    let mut tables = Vec::new();
    plan.apply_with_subqueries(|step| {
        if let LogicalPlan::TableScan(scan) = step {
            if let Ok(provider) = source_as_provider(&scan.source) {
                tables.extend(provider.downcast_ref::<HiveTable>().cloned());
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    for table in &tables {
        *table.found.lock().await = Found::default();
    }
    Ok(!tables.is_empty())
}

/// Whether a plan that runs on this node alone has a scan of a Hive table.
pub fn reads_hive_files(plan: &dyn ExecutionPlan) -> bool {
    let is_scan = iceberg_scan(plan).is_some_and(|(scan, _)| scan.has_hive_files());
    let children = plan.children();
    is_scan || children.iter().any(|p| reads_hive_files(p.as_ref()))
}

#[async_trait]
impl TableProvider for HiveTable {
    fn schema(&self) -> SchemaRef {
        self.definition.arrow_schema.clone()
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
        let schema = project_schema(&self.definition.arrow_schema, projection)?;
        let partitions = self.definition.partition_schema();
        let (of_partitions, of_rows): (Vec<_>, Vec<_>) = filters
            .iter()
            .cloned()
            .partition(|filter| is_of_partitions(filter, &partitions));
        let partitions = self.find(state, &of_partitions).await?;

        let predicate = convert_filters_to_predicate(&of_rows)
            .map(|p| p.rewrite_not().bind(self.definition.schema.clone(), true))
            .transpose()
            .map_err(to_datafusion_error)?;
        let field_ids = self.field_ids(&schema)?;
        let files = partitions
            .iter()
            .flat_map(|partition| partition.files.iter().map(move |file| (partition, file)))
            .map(|(partition, file)| self.task(partition, file, &field_ids, predicate.as_ref()))
            .collect::<Result<Vec<_>>>()?;

        let config = state.config();
        let nodes = config.get_extension::<QueryWorkers>();
        let nodes = nodes.map_or(1, |workers| workers.urls().len());
        // Results can't be kept if it's not known when they are of other files.
        let are_known = files.iter().all(|f| f.data_sequence_number().is_some());
        let has_joins = config.get_extension::<StatisticsCache>().is_some();
        // Only joins are planned by the number of rows, which has to be read from storage.
        let (bounds, rows) = if has_joins {
            (
                self.bounds(&partitions),
                self.estimate_rows(&partitions).await,
            )
        } else {
            (FileBounds::new(), None)
        };
        let splits = IcebergSplits::try_new(files, config.target_partitions(), nodes)?
            .with_source(are_known.then(|| self.source.clone()))
            .with_estimated_rows(rows);
        let wait = config.get_extension::<JoinFilterWait>();
        let wait = wait.map_or(Duration::ZERO, |wait| wait.0);
        let file_io = self.catalog.file_io().clone();
        let parquet = ArrowReaderBuilder::new(file_io.clone(), self.catalog.runtime().clone());
        let scan = IcebergScan::new(config, schema, file_io, parquet, Arc::new(splits))
            .with_hive_files()
            .with_limit(limit)
            .with_filters(ScanFilters::received(
                Vec::new(),
                wait,
                BTreeSet::new(),
                bounds,
            ));
        Ok(DataSourceExec::from_data_source(scan))
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        let partitions = self.definition.partition_schema();
        let filters = filters.iter().map(|filter| {
            if is_of_partitions(filter, &partitions) {
                TableProviderFilterPushDown::Exact
            } else {
                TableProviderFilterPushDown::Inexact
            }
        });
        Ok(filters.collect())
    }

    async fn insert_into(
        &self,
        _state: &dyn Session,
        _input: Arc<dyn ExecutionPlan>,
        _insert_op: InsertOp,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let (database, name) = self.name();
        not_impl_err!("The Hive table {database}.{name} can only be read")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn listed_files() {
        let file = |path: &str, size, etag: Option<&str>, modified_at| ListedFile {
            path: path.to_string(),
            modified_at,
            size,
            etag: etag.map(str::to_string),
        };
        let is_data = |path: &str, is_recursive| {
            is_data_file(&file(path, 1, None, None), "s3://b/_t/", is_recursive)
        };
        assert!(is_data("s3://b/_t/a.parquet", false));
        assert!(!is_data("s3://b/_t/_SUCCESS", false));
        assert!(!is_data("s3://b/_t/.a.crc", true));
        assert!(!is_data("s3://b/_t/_temporary/a", true));
        assert!(!is_data("s3://b/_t/sub/a", false));
        assert!(is_data("s3://b/_t/sub/a", true));
        assert!(!is_data_file(
            &file("s3://b/t/a", 0, None, None),
            "s3://b/t",
            true
        ));

        let known = file("a", 1, Some("x"), Some(1)).version();
        assert_eq!(known, file("a", 1, Some("x"), Some(2)).version());
        assert_ne!(known, file("a", 1, Some("y"), Some(1)).version());
        assert_ne!(known, file("a", 1, None, Some(1)).version());
        assert_eq!(file("a", 1, None, None).version(), None);
    }
}
