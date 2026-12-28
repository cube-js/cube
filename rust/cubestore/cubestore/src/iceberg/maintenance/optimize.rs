//! Merges small data files of a table into larger Parquet files, without deleted rows. Each step is a
//! commit of its own, so a statement that stops early keeps what it has merged.

use crate::config::jittered;
use crate::iceberg::changes::with_stored_metadata;
use crate::iceberg::commit::{current_manifests, read_manifests, CommitError, TableChange};
use crate::iceberg::maintenance::files::FileSet;
use crate::iceberg::maintenance::options::OptimizeOptions;
use crate::iceberg::maintenance::{delete_files, Metrics};
use crate::iceberg::splits::IcebergSplits;
use crate::iceberg::table::IcebergTable;
use crate::iceberg::write::PartitionValuesExec;
use crate::iceberg::{
    maintenance_error, IcebergServiceImpl, PlannedQuery, WrittenFiles, DEFAULT_CATALOG,
    RETRY_INTERVAL,
};
use crate::CubeError;
use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::{CatalogProviderList, MemoryCatalogProviderList, Session};
use datafusion::datasource::source::DataSourceExec;
use datafusion::datasource::{provider_as_source, TableProvider, TableType};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::{Expr, LogicalPlan, LogicalPlanBuilder};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::ExecutionPlan;
use futures::TryStreamExt;
use iceberg::metadata_columns::{last_updated_sequence_number_field, row_id_field};
use iceberg::scan::{FileScanTask, FileScanTaskDeleteFile};
use iceberg::spec::{
    DataContentType, DataFile, FormatVersion, ManifestContentType, Operation, Struct,
};
use iceberg::table::Table;
use iceberg::{Catalog, Error, ErrorKind, TableIdent};
use iceberg_datafusion::to_datafusion_error;
use iceberg_datafusion::write::{IcebergCommitExec, IcebergWriteExec, PartitionExpr};
use std::cmp::Reverse;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// Files to merge for one new file, in percent of the size that the table wants. A file that gets
/// a little larger than what it's made of is not cut then.
const FILL_PERCENT: u64 = 90;
/// Unfinished new files of a partition that may take one more file.
const OPEN_BINS: usize = 8;
/// New files that one writer makes one after the other, if they are small.
const MAX_BINS_IN_LANE: usize = 64;
/// How often a step is made again in a row because others changed the same files.
const MAX_CONFLICTS: usize = 5;
/// How many times fewer files a step has after each conflict but the first, as it takes less time then.
const STEP_SHRINK: usize = 4;

/// Files to merge into one.
type Bin = Vec<FileScanTask>;

/// What is done, and what is left to later statements.
struct Progress {
    /// Files that the table had when the statement started. It ends because it takes no others,
    /// also if someone keeps inserting. Sequence numbers can't tell in format version 1.
    first_files: FileSet,
    /// Position deletes that the table had then. They are for files that it had then too, but they
    /// match any others of their partition with the same sequence number.
    first_position_deletes: FileSet,
    /// Files that others changed while a step merged them. They come last, so that they don't hold up
    /// the others.
    busy_files: FileSet,
    /// The files of a step that failed because of others, and the position deletes that each had.
    failed_step: Option<HashMap<String, HashSet<String>>>,
    /// How many files a step may have.
    step_files: usize,
    rewritten_files: usize,
    added_files: usize,
    removed_delete_files: usize,
}

impl Progress {
    fn metrics(&self) -> Metrics {
        vec![
            ("rewritten_data_files_count", self.rewritten_files),
            ("added_data_files_count", self.added_files),
            ("removed_delete_files_count", self.removed_delete_files),
        ]
    }
}

impl IcebergServiceImpl {
    pub(in crate::iceberg) async fn optimize(
        &self,
        catalog: Arc<dyn Catalog>,
        ident: TableIdent,
        options: OptimizeOptions,
    ) -> std::result::Result<Metrics, CubeError> {
        let mut rewritten_files = 0;
        let steps = self.optimize_in_steps(catalog, ident, options, &mut rewritten_files);
        let result = steps.await;
        result.map_err(|e| step_error(e, rewritten_files))
    }

    async fn optimize_in_steps(
        &self,
        catalog: Arc<dyn Catalog>,
        ident: TableIdent,
        options: OptimizeOptions,
        rewritten_files: &mut usize,
    ) -> std::result::Result<Metrics, CubeError> {
        let engine = self.engine().await?;
        let mut progress = None;
        let mut conflicts = 0;
        loop {
            let text: Arc<str> = format!("optimize {}", ident).into();
            let workers = self.query_workers(&text, None).await?;
            let nodes = workers.as_ref().map_or(1, |w| w.urls().len().max(1));
            let lanes = engine.target_partitions * nodes;

            let (from, name, options) = (catalog.clone(), ident.clone(), options.clone());
            let planning = engine.runtime.spawn(async move {
                let table = from.load_table(&name).await.map_err(maintenance_error)?;
                check_table(&table).map_err(maintenance_error)?;
                let files = IcebergTable::try_new(from, table.clone())?
                    .with_lineage()?
                    .all_files()
                    .await?;
                let mut progress = progress.unwrap_or_else(|| Progress::new(&files));
                if let Some(failed) = progress.failed_step.take() {
                    progress.avoid_changed(&failed, &files);
                    if conflicts > 1 {
                        progress.step_files = (failed.len() / STEP_SHRINK).max(1);
                    }
                }
                let rewrite = Rewrite::plan(table, files, &options, &mut progress, lanes).await;
                Ok::<_, CubeError>((rewrite.map_err(maintenance_error)?, progress))
            })?;
            let (rewrite, mut now) = planning.await??;
            let Some(rewrite) = rewrite else {
                return Ok(now.metrics());
            };

            let written = if rewrite.lanes.is_empty() {
                Vec::new()
            } else {
                let catalogs = MemoryCatalogProviderList::new();
                let local = self.local_catalog(&Vec::new(), None)?;
                catalogs.register_catalog(DEFAULT_CATALOG.to_string(), local);
                let query = PlannedQuery {
                    text,
                    state: engine.session(Arc::new(catalogs), workers)?,
                    logical: rewrite.logical_plan(catalog.clone())?,
                    is_write: true,
                };
                let (written, _admitted) = self.run(query, WrittenFiles::write).await?;
                written
                    .data_files(&rewrite.table)
                    .map_err(maintenance_error)?
            };

            let to = catalog.clone();
            let commit = engine.runtime.spawn(async move {
                let result = rewrite.commit(to.as_ref(), written, &mut now).await;
                (result, now)
            })?;
            let (result, now) = commit.await?;
            match result {
                Ok(()) => {
                    conflicts = 0;
                    *rewritten_files = now.rewritten_files;
                }
                Err(CommitError::Conflict(reason)) if conflicts < MAX_CONFLICTS => {
                    conflicts += 1;
                    log::info!(
                        "Merging files of Iceberg table {} again, others changed it: {}",
                        ident,
                        reason
                    );
                    tokio::time::sleep(jittered(RETRY_INTERVAL * conflicts as u32)).await;
                }
                Err(e) => return Err(commit_error(e)),
            }
            progress = Some(now);
        }
    }
}

fn commit_error(error: CommitError) -> CubeError {
    CubeError::user(match error {
        CommitError::Conflict(reason) => format!(
            "Files of the iceberg table can't be merged, because others change it at the same time: {}",
            reason
        ),
        e => e.to_string(),
    })
}

/// Earlier steps are in the table already.
fn step_error(mut error: CubeError, rewritten_files: usize) -> CubeError {
    if rewritten_files > 0 {
        let message = error.message.trim_end_matches('.');
        error.message = format!("{}. The files merged so far are kept.", message);
    }
    error
}

/// Refuses tables whose files can't be written again without losing something.
pub fn check_table(table: &Table) -> iceberg::Result<()> {
    let refuse = |reason: &str| {
        let message = format!(
            "Files of {} can't be merged: {}",
            table.identifier(),
            reason
        );
        Err(Error::new(ErrorKind::FeatureUnsupported, message))
    };
    if table.encryption_manager().is_some() {
        return refuse("the table is encrypted");
    }
    Ok(())
}

impl Progress {
    /// Whether a delete file that matches a data file can have deletes for it.
    fn may_need(&self, file: &FileScanTask, delete: &FileScanTaskDeleteFile) -> bool {
        self.first_files.contains(file.data_file_path())
            || !self.first_position_deletes.contains(delete.file_path())
    }

    fn avoid_changed(
        &mut self,
        failed_step: &HashMap<String, HashSet<String>>,
        files: &[FileScanTask],
    ) {
        for file in files {
            let before = failed_step.get(file.data_file_path());
            if before.is_some_and(|before| *before != position_deletes(file)) {
                self.busy_files.insert(file.data_file_path());
            }
        }
    }

    fn new(files: &[FileScanTask]) -> Self {
        let mut first_files = FileSet::default();
        let mut first_position_deletes = FileSet::default();
        for file in files {
            first_files.insert(file.data_file_path());
            for delete in file.deletes() {
                if delete.file_type() == DataContentType::PositionDeletes {
                    first_position_deletes.insert(delete.file_path());
                }
            }
        }
        Self {
            first_files,
            first_position_deletes,
            busy_files: FileSet::default(),
            failed_step: None,
            step_files: usize::MAX,
            rewritten_files: 0,
            added_files: 0,
            removed_delete_files: 0,
        }
    }
}

/// One step: the files that are replaced in one commit.
struct Rewrite {
    table: Table,
    /// Each one is written by one writer, one after the other.
    lanes: Vec<Vec<FileScanTask>>,
    /// Whether rows of a partition are next to each other in each lane.
    is_clustered: bool,
    /// Full entries of the data files in `lanes`.
    data_files: Vec<DataFile>,
    /// Delete files that apply to no other data files.
    delete_files: Vec<DataFile>,
}

impl Rewrite {
    /// Returns nothing if there is nothing to do.
    async fn plan(
        table: Table,
        files: Vec<FileScanTask>,
        options: &OptimizeOptions,
        progress: &mut Progress,
        max_lanes: usize,
    ) -> iceberg::Result<Option<Self>> {
        let properties = table.metadata().table_properties();
        let target_size = properties.write_target_file_size_bytes()? as u64;

        // How many data files each delete file is for.
        let mut deletes = HashMap::<String, usize>::new();
        for file in &files {
            for delete in file.deletes() {
                if progress.may_need(file, delete) {
                    *deletes.entry(delete.file_path().to_string()).or_default() += 1;
                }
            }
        }
        let candidates = files.into_iter().filter(|file| {
            (file.length() < options.file_size_threshold || !file.deletes().is_empty())
                && progress.first_files.contains(file.data_file_path())
        });
        let candidates = candidates.collect::<Vec<_>>();
        let is_busy = |file: &FileScanTask| progress.busy_files.contains(file.data_file_path());
        let idle = candidates.iter().filter(|file| !is_busy(file)).cloned();
        let mut bins = bins(idle.collect(), target_size);
        if bins.is_empty() {
            progress.busy_files = FileSet::default();
            bins = self::bins(candidates, target_size);
        }
        let mut lanes = lanes(first_files(bins, progress.step_files), target_size);
        lanes.truncate(max_lanes.max(1));
        for delete in lanes.iter().flatten().flat_map(|file| file.deletes()) {
            if let Some(uses) = deletes.get_mut(delete.file_path()) {
                *uses -= 1;
            }
        }
        deletes.retain(|_, uses| *uses > 0);

        let spec_id = table.metadata().default_partition_spec_id();
        // Rows of files with other partitions than the table has now go to several ones.
        let is_clustered = lanes.iter().flatten().all(|f| spec_of(f) == spec_id);
        let (data_files, delete_files) = entries(&table, &lanes, &deletes).await?;
        if lanes.is_empty() && delete_files.is_empty() {
            return Ok(None);
        }
        Ok(Some(Self {
            is_clustered,
            table,
            lanes,
            data_files,
            delete_files,
        }))
    }

    /// An insert of the rows of the files in the same table.
    fn logical_plan(&self, catalog: Arc<dyn Catalog>) -> Result<LogicalPlan> {
        let name = self.table.identifier().to_string();
        let table = IcebergTable::try_new(catalog.clone(), self.table.clone())?.with_lineage()?;
        let provider = provider_as_source(Arc::new(RewriteTable {
            schema: table.schema(),
            table,
            catalog,
            base: self.table.clone(),
            lanes: self.lanes.clone(),
            is_clustered: self.is_clustered,
        }));
        let rows = LogicalPlanBuilder::scan(name.clone(), provider.clone(), None)?.build()?;
        LogicalPlanBuilder::insert_into(rows, name, provider, InsertOp::Append)?.build()
    }

    async fn commit(
        self,
        catalog: &dyn Catalog,
        written: Vec<DataFile>,
        progress: &mut Progress,
    ) -> std::result::Result<(), CommitError> {
        let (rewritten, removed) = (self.data_files.len(), self.delete_files.len());
        let paths = written.iter().map(|f| f.file_path().to_string());
        let paths = paths.collect::<Vec<_>>();
        let step = self.lanes.iter().flatten();
        let step = step.map(|f| (f.data_file_path().to_string(), position_deletes(f)));
        let step = step.collect::<HashMap<_, _>>();
        let mut change = TableChange::new(self.table.clone(), Operation::Replace)
            .remove_data_files(self.data_files)
            .remove_delete_files(self.delete_files)
            .add_data_files(written);
        let metadata = self.table.metadata();
        if let (Some(snapshot), true) = (
            metadata.current_snapshot(),
            metadata.format_version() >= FormatVersion::V2,
        ) {
            change = change.with_data_sequence_number(snapshot.sequence_number());
        }
        match change.commit(catalog).await {
            Ok(_) => {
                progress.rewritten_files += rewritten;
                progress.removed_delete_files += removed;
                progress.added_files += paths.len();
                progress.step_files = progress.step_files.saturating_mul(2);
                Ok(())
            }
            Err(e) if !e.leaves_table_unchanged() => Err(e),
            Err(e) => {
                progress.failed_step = Some(step);
                // What stays is found by a later cleanup, and the log has the reason.
                let _ = delete_files(self.table.file_io(), paths).await;
                Err(e)
            }
        }
    }
}

fn spec_of(file: &FileScanTask) -> i32 {
    file.partition_spec().map_or(0, |spec| spec.spec_id())
}

fn position_deletes(file: &FileScanTask) -> HashSet<String> {
    let deletes = file.deletes().iter();
    deletes
        .filter(|delete| delete.file_type() == DataContentType::PositionDeletes)
        .map(|delete| delete.file_path().to_string())
        .collect()
}

/// The first bins, with about `count` files in total. There is always something to do in them if
/// there is in `bins`.
fn first_files(bins: Vec<Bin>, count: usize) -> Vec<Bin> {
    let mut left = count;
    let mut first = Vec::new();
    for mut bin in bins {
        if left == 0 {
            break;
        }
        bin.truncate(left.max(2));
        left = left.saturating_sub(bin.len());
        first.push(bin);
    }
    first
}

/// Finds files of one partition to merge. The ones of a bin were added at about the same time, so
/// that values which grow with it stay together.
fn bins(mut files: Vec<FileScanTask>, target_size: u64) -> Vec<Bin> {
    let order = |f: &FileScanTask| (f.data_sequence_number(), f.data_file_path().to_string());
    files.sort_by_cached_key(order);
    let mut partitions = HashMap::<(i32, Option<Struct>), usize>::new();
    // Bins that may take more files, with their sizes, and the others.
    let mut by_partition = Vec::<(Vec<(u64, Bin)>, Vec<Bin>)>::new();
    let size = target_size / 100 * FILL_PERCENT;
    for file in files {
        let partition = (spec_of(&file), file.partition().cloned());
        let partition = *partitions.entry(partition).or_insert_with(|| {
            by_partition.push(Default::default());
            by_partition.len() - 1
        });
        let (open, full) = &mut by_partition[partition];
        let length = file.length();
        match open.iter_mut().find(|(used, _)| *used + length <= size) {
            Some((used, bin)) => {
                *used += length;
                bin.push(file);
                continue;
            }
            None => open.push((length, vec![file])),
        }
        if open.len() > OPEN_BINS {
            // The fullest one goes, or large files would push out all the small ones between them.
            let fullest = (0..open.len()).max_by_key(|i| (open[*i].0, Reverse(*i)));
            full.extend(fullest.map(|i| open.remove(i).1));
        }
    }
    let is_useful = |bin: &Bin| bin.len() > 1 || bin.iter().any(|f| !f.deletes().is_empty());
    by_partition
        .into_iter()
        .flat_map(|(open, full)| full.into_iter().chain(open.into_iter().map(|(_, bin)| bin)))
        .filter(is_useful)
        .collect()
}

fn total_size(files: &[FileScanTask]) -> u64 {
    files.iter().map(|f| f.length()).sum()
}

/// Gives small bins to one writer, as each writer takes a place among those that run at once. The
/// bins of a partition stay next to each other, because a writer can't go back to a partition.
fn lanes(bins: Vec<Bin>, target_size: u64) -> Vec<Vec<FileScanTask>> {
    let mut lanes = Vec::<Vec<FileScanTask>>::new();
    let (mut bins_in_lane, mut lane_size) = (0, 0);
    for bin in bins {
        let bin_size = total_size(&bin);
        match lanes.last_mut() {
            Some(lane)
                if bins_in_lane < MAX_BINS_IN_LANE && lane_size + bin_size <= target_size =>
            {
                lane.extend(bin);
                bins_in_lane += 1;
                lane_size += bin_size;
            }
            _ => {
                lanes.push(bin);
                bins_in_lane = 1;
                lane_size = bin_size;
            }
        }
    }
    lanes
}

/// The entries of the files in `lanes`, and those of all delete files but the `needed` ones.
async fn entries(
    table: &Table,
    lanes: &[Vec<FileScanTask>],
    needed: &HashMap<String, usize>,
) -> iceberg::Result<(Vec<DataFile>, Vec<DataFile>)> {
    let paths = lanes.iter().flatten().map(|f| f.data_file_path());
    let paths = paths.collect::<HashSet<_>>();
    let specs = lanes.iter().flatten().map(spec_of).collect::<HashSet<_>>();
    let manifests = current_manifests(table).await?.into_iter().filter(|m| {
        m.content == ManifestContentType::Deletes || specs.contains(&m.partition_spec_id)
    });
    let mut manifests = read_manifests(table, manifests.collect());
    let (mut data_files, mut delete_files) = (Vec::new(), Vec::new());
    while let Some((file, manifest)) = manifests.try_next().await? {
        let entries = manifest.entries().iter().filter(|e| e.is_alive());
        for entry in entries {
            if file.content == ManifestContentType::Deletes {
                // A file can have the deletion vectors of several data files.
                let data_file = entry.data_file().referenced_data_file();
                let is_for_merged = data_file.is_some_and(|path| paths.contains(path.as_str()));
                if is_for_merged || !needed.contains_key(entry.file_path()) {
                    delete_files.push(entry.data_file().clone());
                }
            } else if paths.contains(entry.file_path()) {
                data_files.push(entry.data_file().clone());
            }
        }
    }
    if data_files.len() != paths.len() {
        return Err(Error::new(
            ErrorKind::DataInvalid,
            format!(
                "Table {} has {} entries for {} data files",
                table.identifier(),
                data_files.len(),
                paths.len()
            ),
        ));
    }
    Ok((data_files, delete_files))
}

/// A table that is read from some of its files, and gets one new file or more from each lane.
#[derive(Debug)]
struct RewriteTable {
    table: IcebergTable,
    schema: SchemaRef,
    catalog: Arc<dyn Catalog>,
    base: Table,
    lanes: Vec<Vec<FileScanTask>>,
    is_clustered: bool,
}

#[async_trait]
impl TableProvider for RewriteTable {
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
        let is_whole =
            projection.is_none_or(|p| p.iter().copied().eq(0..self.schema.fields().len()));
        if !is_whole || !filters.is_empty() || limit.is_some() {
            return Err(DataFusionError::Internal(
                "Files to merge have to be read whole".to_string(),
            ));
        }
        let splits = IcebergSplits::from_groups(self.lanes.clone()).with_kept_groups();
        let source = self
            .table
            .scan_splits(state.config(), self.schema.clone(), splits);
        Ok(DataSourceExec::from_data_source(source))
    }

    async fn insert_into(
        &self,
        _state: &dyn Session,
        mut input: Arc<dyn ExecutionPlan>,
        _insert_op: InsertOp,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let metadata = self.base.metadata();
        let spec = metadata.default_partition_spec();
        if !spec.is_unpartitioned() {
            let partition =
                PartitionExpr::try_new(spec.clone(), metadata.current_schema().clone())?;
            let values = PartitionValuesExec::try_new(partition, input)?;
            input = Arc::new(values.with_clustered_rows(self.is_clustered));
        }
        let table = if self.table.has_row_ids() {
            let fields = [row_id_field(), last_updated_sequence_number_field()];
            with_stored_metadata(&self.base, fields.map(Clone::clone))
                .map_err(to_datafusion_error)?
        } else {
            self.base.clone()
        };
        let write = Arc::new(IcebergWriteExec::new(table, input));
        Ok(Arc::new(IcebergCommitExec::new(
            self.base.clone(),
            self.catalog.clone(),
            Arc::new(CoalescePartitionsExec::new(write)),
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::iceberg::commit::tests::{self as commit, TestCatalog};
    use crate::iceberg::splits::tests::file;

    const TARGET_SIZE: u64 = 1000;

    fn files(sizes: &[u64]) -> Vec<FileScanTask> {
        let files = sizes.iter().enumerate();
        files
            .map(|(i, size)| file(&format!("{:04}", i), *size, None))
            .collect()
    }

    fn sizes(groups: &[Vec<FileScanTask>]) -> Vec<Vec<u64>> {
        let sizes = |files: &Vec<FileScanTask>| files.iter().map(|f| f.length()).collect();
        groups.iter().map(sizes).collect()
    }

    #[test]
    fn bins_have_files_for_one_new_file() {
        for (files_to_merge, expected) in [
            (vec![], vec![]),
            // Nothing to merge it with.
            (vec![10], vec![]),
            (vec![10, 20], vec![vec![10, 20]]),
            // The new file wouldn't fit into one of the size that the table wants.
            (vec![500, 401], vec![]),
            (vec![500, 400], vec![vec![500, 400]]),
            (
                vec![600, 500, 300, 400],
                vec![vec![600, 300], vec![500, 400]],
            ),
            // Small files with many between them that are full, or nearly.
            (
                [vec![10], vec![1000; 20], vec![20], vec![895; 20], vec![30]].concat(),
                vec![vec![10, 20, 30]],
            ),
        ] {
            let bins = bins(files(&files_to_merge), TARGET_SIZE);
            assert_eq!(sizes(&bins), expected, "{:?}", files_to_merge);
        }
    }

    #[test]
    fn steps_can_be_small() {
        let bins = || vec![files(&[1, 2, 3]), files(&[4, 5]), files(&[6, 7, 8])];
        for (count, expected) in [
            (usize::MAX, vec![vec![1, 2, 3], vec![4, 5], vec![6, 7, 8]]),
            (5, vec![vec![1, 2, 3], vec![4, 5]]),
            // One file alone can't be merged.
            (4, vec![vec![1, 2, 3], vec![4, 5]]),
            (2, vec![vec![1, 2]]),
            (1, vec![vec![1, 2]]),
        ] {
            assert_eq!(sizes(&first_files(bins(), count)), expected, "{}", count);
        }
    }

    #[tokio::test]
    async fn vectors_of_other_files_stay() {
        let catalog = TestCatalog::new().await;
        catalog.create(FormatVersion::V3).await;
        let (a, b) = (commit::data("a", 0), commit::data("b", 0));
        let table = catalog.append([a.clone(), b.clone()]).await;
        // One file has the vectors of both.
        let vectors = [(4, &a), (54, &b)];
        let vectors = vectors.map(|(offset, data)| commit::deletion_vector("v", offset, data));
        let change = TableChange::new(table, Operation::Delete).add_delete_files(vectors, [a, b]);
        let table = change.commit(&catalog).await.unwrap();

        let lanes = vec![vec![file("a", 10, None)]];
        let needed = HashMap::from([("v".to_string(), 1)]);
        let (data_files, delete_files) = entries(&table, &lanes, &needed).await.unwrap();
        let of = delete_files.iter().map(|f| f.referenced_data_file());
        assert_eq!(of.collect::<Vec<_>>(), [Some("a".to_string())]);

        let step = Rewrite {
            table,
            lanes,
            is_clustered: true,
            data_files,
            delete_files,
        };
        let mut progress = Progress::new(&[]);
        let written = vec![commit::data("a2", 0)];
        step.commit(&catalog, written, &mut progress).await.unwrap();
        assert_eq!(progress.removed_delete_files, 1);
        let table = catalog.load_table(&commit::ident()).await.unwrap();
        let expected = commit::named(&[("a2", 2), ("b", 1), ("v", 2)]);
        assert_eq!(commit::files(&table).await, expected);
    }

    #[test]
    fn errors_tell_what_is_kept() {
        let conflict = || commit_error(CommitError::Conflict("it removed a.parquet".to_string()));
        let first = step_error(conflict(), 0).message;
        assert!(first.contains("it removed a.parquet"), "{}", first);
        assert!(!first.contains("are kept"), "{}", first);
        let later = step_error(conflict(), 2).message;
        assert!(later.contains("merged so far are kept"), "{}", later);
    }

    #[test]
    fn small_bins_share_a_writer() {
        let bin = |size| files(&[size, size]);
        let grouped = lanes(vec![bin(200), bin(300), bin(100), bin(450)], TARGET_SIZE);
        assert_eq!(
            sizes(&grouped),
            [vec![200, 200, 300, 300], vec![100, 100], vec![450, 450]]
        );
        let many = lanes(vec![bin(1); MAX_BINS_IN_LANE + 1], TARGET_SIZE);
        let lengths = many.iter().map(|lane| lane.len()).collect::<Vec<_>>();
        assert_eq!(lengths, [2 * MAX_BINS_IN_LANE, 2]);
    }
}
