//! Commits that take files out of a table or delete rows of files that stay. The library commits
//! only new files.

use crate::config::jittered;
use crate::iceberg::branches::{on_branch, references};
use crate::iceberg::metastore_catalog::is_metastore_error;
use async_trait::async_trait;
use futures::{StreamExt, TryStreamExt};
use iceberg::expr::Predicate;
use iceberg::metadata_columns::RESERVED_FIELD_ID_DELETE_FILE_PATH;
use iceberg::spec::{
    DataContentType, DataFile, DataFileFormat, FormatVersion, Manifest, ManifestContentType,
    ManifestFile, ManifestListWriter, ManifestWriter, ManifestWriterBuilder, Operation,
    PartitionSpec, PrimitiveLiteral, SchemaRef, Snapshot, SnapshotRef, SnapshotReference,
    SnapshotRetention, SnapshotSummaryCollector, Summary, TableMetadata, TableProperties,
    MAIN_BRANCH,
};
use iceberg::table::Table;
use iceberg::{Catalog, Error, ErrorKind, Runtime, TableCommit, TableRequirement, TableUpdate};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::time::{Duration, Instant};
use uuid::Uuid;

pub mod metadata;

/// Manifests that are read at a time.
const MANIFEST_READERS: usize = 16;
/// Tells `ManifestWriter::add_file` to use the sequence number of the new snapshot.
const NEW_SEQUENCE_NUMBER: i64 = -1;

/// Totals in the summary of a snapshot, and the changes that they are made of.
pub const TOTALS: &[(&str, &str, &str)] = &[
    ("total-data-files", "added-data-files", "deleted-data-files"),
    (
        "total-delete-files",
        "added-delete-files",
        "removed-delete-files",
    ),
    ("total-records", "added-records", "deleted-records"),
    ("total-files-size", "added-files-size", "removed-files-size"),
    (
        "total-position-deletes",
        "added-position-deletes",
        "removed-position-deletes",
    ),
    (
        "total-equality-deletes",
        "added-equality-deletes",
        "removed-equality-deletes",
    ),
];

#[derive(Debug)]
pub enum CommitError {
    /// The table has changed in a way that this change doesn't fit anymore. Nothing was committed,
    /// and it can be made again from the table as it is now.
    Conflict(String),
    /// Nothing was committed.
    Failed(Error),
    /// The catalog failed while it committed, and may have done it.
    Unknown(Error),
}

impl CommitError {
    /// Whether the files that were written for the change can be deleted.
    pub fn leaves_table_unchanged(&self) -> bool {
        match self {
            Self::Conflict(_) | Self::Failed(_) => true,
            Self::Unknown(_) => false,
        }
    }
}

impl fmt::Display for CommitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Conflict(reason) => write!(
                f,
                "The iceberg table was changed by another statement at the same time: {}. Nothing was changed, repeat the statement.",
                reason
            ),
            Self::Failed(e) => write!(f, "Unable to commit to the iceberg table: {}", e),
            Self::Unknown(e) => write!(
                f,
                "The commit to the iceberg table failed, but may have been made. Check the table before you repeat the statement: {}",
                e
            ),
        }
    }
}

impl std::error::Error for CommitError {}

impl From<Error> for CommitError {
    fn from(error: Error) -> Self {
        Self::Failed(error)
    }
}

pub type Result<T> = std::result::Result<T, CommitError>;

pub fn conflict<T>(reason: impl Into<String>) -> Result<T> {
    Err(CommitError::Conflict(reason.into()))
}

/// A change that was made from one snapshot of a table. It is committed on top of the snapshots
/// that others add in the meantime, unless they changed the same rows.
pub struct TableChange {
    base: Table,
    branch: String,
    operation: Operation,
    removed_data_files: Vec<DataFile>,
    removed_delete_files: Vec<DataFile>,
    added_data_files: Vec<DataFile>,
    added_delete_files: Vec<DataFile>,
    data_sequence_number: Option<i64>,
    changed_data_files: Vec<DataFile>,
    moves_rows: bool,
    read_rows: Option<Predicate>,
    reads_table: bool,
}

impl TableChange {
    /// `base` is the table that the change was made from.
    pub fn new(base: Table, operation: Operation) -> Self {
        Self {
            base,
            branch: MAIN_BRANCH.to_string(),
            operation,
            removed_data_files: Vec::new(),
            removed_delete_files: Vec::new(),
            added_data_files: Vec::new(),
            added_delete_files: Vec::new(),
            data_sequence_number: None,
            changed_data_files: Vec::new(),
            moves_rows: false,
            read_rows: None,
            reads_table: false,
        }
    }

    /// Makes the change on a branch. The table that it was made from has to be `on_branch` too.
    pub fn on_branch(mut self, branch: &str) -> Self {
        self.branch = branch.to_string();
        self
    }

    /// Takes out data files. Their rows are gone or are in the added files.
    pub fn remove_data_files(mut self, files: impl IntoIterator<Item = DataFile>) -> Self {
        self.removed_data_files.extend(files);
        self
    }

    /// Takes out delete files. Deletion vectors of removed data files go without being named.
    pub fn remove_delete_files(mut self, files: impl IntoIterator<Item = DataFile>) -> Self {
        self.removed_delete_files.extend(files);
        self
    }

    pub fn add_data_files(mut self, files: impl IntoIterator<Item = DataFile>) -> Self {
        self.added_data_files.extend(files);
        self
    }

    /// `changed` are the data files that the deletes are for.
    pub fn add_delete_files(
        mut self,
        files: impl IntoIterator<Item = DataFile>,
        changed: impl IntoIterator<Item = DataFile>,
    ) -> Self {
        self.added_delete_files.extend(files);
        self.changed_data_files.extend(changed);
        self
    }

    /// Gives added data files the sequence number of the snapshot whose rows they have. Equality
    /// deletes that others commit in the meantime apply to them then.
    pub fn with_data_sequence_number(mut self, sequence_number: i64) -> Self {
        self.data_sequence_number = Some(sequence_number);
        self
    }

    /// The added data files have new versions of rows that the added delete files delete. Deletes
    /// of these rows by others would be lost.
    pub fn moves_rows(mut self) -> Self {
        self.moves_rows = true;
        self
    }

    /// The change depends on there being no other rows that match `rows`.
    pub fn read_rows(mut self, rows: Predicate) -> Self {
        self.read_rows = Some(rows);
        self
    }

    /// The change depends on all rows of the table, in any way.
    pub fn reads_table(mut self) -> Self {
        self.reads_table = true;
        self
    }

    fn is_empty(&self) -> bool {
        self.removed_data_files.is_empty()
            && self.removed_delete_files.is_empty()
            && self.added_data_files.is_empty()
            && self.added_delete_files.is_empty()
    }

    /// Whether it fits on any state of the table.
    fn only_adds_rows(&self) -> bool {
        self.removed_data_files.is_empty()
            && self.removed_delete_files.is_empty()
            && self.added_delete_files.is_empty()
            && self.data_sequence_number.is_none()
            && self.read_rows.is_none()
            && !self.reads_table
    }

    /// Commits to the branch. Returns the table with the change.
    pub async fn commit(self, catalog: &dyn Catalog) -> Result<Table> {
        if self.is_empty() {
            return Ok(self.base);
        }
        if self.base.encryption_manager().is_some() {
            return Err(CommitError::Failed(Error::new(
                ErrorKind::FeatureUnsupported,
                "Rows of encrypted tables can't be changed",
            )));
        }
        let base = self.base.clone();
        let branch = self.branch.clone();
        let change = RowChange {
            change: self,
            rewritten: RewrittenManifests::default(),
        };
        commit_to(catalog, &branch, &base, change).await
    }

    async fn apply(
        &self,
        table: &Table,
        writer: &mut SnapshotWriter,
        rewritten: &mut RewrittenManifests,
    ) -> Result<NewSnapshot> {
        let manifests = current_manifests(table).await?;
        self.check(table, &manifests).await?;
        let (mut manifests, removed) = self
            .remove_files(table, manifests, writer, rewritten)
            .await?;
        manifests.extend(self.added_manifests(table, writer, rewritten).await?);
        Ok(NewSnapshot {
            operation: self.operation.clone(),
            changes: self.summary(table.metadata(), &removed)?,
            manifests,
        })
    }

    /// Finds changes of others since the base that this one would undo or miss.
    async fn check(&self, table: &Table, manifests: &[ManifestFile]) -> Result<()> {
        let (base, now) = (self.base.metadata(), table.metadata());
        if base.uuid() != now.uuid() {
            return conflict("the table was replaced by another one with the same name");
        }
        if self.only_adds_rows() {
            return Ok(());
        }
        // Version 3 doesn't allow new position delete files, and its rows have ids that new files lose
        // if they were written without them.
        let has_vectors = |t: &TableMetadata| t.format_version() >= FormatVersion::V3;
        let replaces_files =
            !self.removed_data_files.is_empty() && !self.added_data_files.is_empty();
        if (replaces_files || !self.added_delete_files.is_empty())
            && has_vectors(base) != has_vectors(now)
        {
            return conflict("the format version of the table changed");
        }
        if base.current_snapshot_id() == now.current_snapshot_id() {
            return Ok(());
        }
        // The first snapshot of version 3 gives ids to all rows, which files written before don't know.
        let have_ids = |t: &TableMetadata| {
            let snapshot = t.current_snapshot();
            snapshot.is_some_and(|s| s.first_row_id().is_some())
        };
        if (!self.removed_data_files.is_empty() || self.moves_rows)
            && have_ids(base) != have_ids(now)
        {
            return conflict("the rows of the table got ids");
        }
        if !is_ancestor(base.current_snapshot_id(), now) {
            return conflict("the table doesn't go on from the snapshot that was read");
        }
        if self.reads_table && has_other_rows(base.current_snapshot_id(), now) {
            return conflict("it changed rows that this one has read");
        }
        let base_sequence_number = base
            .current_snapshot()
            .map_or(0, |snapshot| snapshot.sequence_number());
        self.check_new_deletes(table, manifests, base_sequence_number)
            .await?;
        self.check_new_rows(table, base_sequence_number).await
    }

    async fn check_new_deletes(
        &self,
        table: &Table,
        manifests: &[ManifestFile],
        base_sequence_number: i64,
    ) -> Result<()> {
        // Two deletion vectors for one file aren't allowed, so the later one has to have it all.
        let checks_changed =
            self.moves_rows || table.metadata().format_version() >= FormatVersion::V3;
        let changed = self.changed_data_files.iter().filter(|_| checks_changed);
        let guarded = (self.removed_data_files.iter().map(|f| (f, true)))
            .chain(changed.map(|f| (f, false)))
            .collect::<Vec<_>>();
        if guarded.is_empty() {
            return Ok(());
        }
        // Rows that move to another partition spec leave the reach of deletes for their old partition,
        // and come into that of others.
        let replaced = || self.removed_data_files.iter().chain(&self.added_data_files);
        let spec = replaced().next().map(|f| f.partition_spec_id());
        let changes_spec = replaced().any(|f| Some(f.partition_spec_id()) != spec);
        let new = manifests.iter().filter(|m| {
            m.content == ManifestContentType::Deletes && m.sequence_number > base_sequence_number
        });
        let mut new = read_manifests(table, new.cloned().collect());
        while let Some((_, manifest)) = new.try_next().await? {
            for entry in manifest.entries() {
                let is_new = entry.is_alive()
                    && entry.sequence_number().unwrap_or(i64::MAX) > base_sequence_number;
                if !is_new {
                    continue;
                }
                let deletes = entry.data_file();
                let keeps_age = self.data_sequence_number.is_some()
                    && deletes.content_type() == DataContentType::EqualityDeletes;
                if keeps_age
                    && changes_spec
                    && !is_global(table.metadata(), deletes)
                    && replaced().any(|f| may_delete_from(table.metadata(), deletes, f))
                {
                    return conflict("it deleted rows of a partition that this one changes");
                }
                let changed = guarded.iter().find(|(file, is_removed)| {
                    // They apply to the added files too, by the sequence number of those.
                    let still_applies = *is_removed && keeps_age;
                    !still_applies && may_delete_from(table.metadata(), deletes, file)
                });
                if let Some((file, _)) = changed {
                    return conflict(format!("it deleted rows of {}", file.file_path()));
                }
            }
        }
        Ok(())
    }

    async fn check_new_rows(&self, table: &Table, base_sequence_number: i64) -> Result<()> {
        let Some(read_rows) = &self.read_rows else {
            return Ok(());
        };
        let scan = table.scan().select_empty().with_filter(read_rows.clone());
        let scan = match scan.build() {
            Ok(scan) => scan,
            Err(e) => return conflict(format!("the columns that were read changed: {}", e)),
        };
        let mut files = scan.plan_files().await?;
        while let Some(file) = files.try_next().await? {
            if file.data_sequence_number().unwrap_or(i64::MAX) > base_sequence_number {
                return conflict("it added rows that this one may have to change");
            }
        }
        Ok(())
    }

    /// Marks the removed files in the manifests that have them. Returns all manifests, and the
    /// files as they were in the table.
    async fn remove_files(
        &self,
        table: &Table,
        manifests: Vec<ManifestFile>,
        writer: &mut SnapshotWriter,
        rewritten: &mut RewrittenManifests,
    ) -> Result<(Vec<ManifestFile>, Vec<DataFile>)> {
        let format_version = table.metadata().format_version();
        if rewritten.format_version != Some(format_version) {
            *rewritten = RewrittenManifests {
                format_version: Some(format_version),
                ..Default::default()
            };
        }
        let removed = RemovedFiles::new(self);
        let mut to_find = removed.files.clone();
        let finds_changed = self.may_miss_changed_files(table, &manifests).await?;
        let mut to_find_changed = if finds_changed {
            file_paths(&self.changed_data_files)
        } else {
            HashSet::new()
        };

        let mut result = Vec::with_capacity(manifests.len());
        let mut to_read = Vec::new();
        for manifest in manifests {
            if rewritten.manifests.contains_key(&manifest.manifest_path) {
                result.push(manifest);
            } else if removed.may_be_in(&manifest)
                || finds_changed && self.may_have_changed_files(&manifest)
            {
                to_read.push(manifest);
            } else {
                result.push(manifest);
            }
        }
        let mut read = read_manifests(table, to_read);
        while let Some((file, manifest)) = read.try_next().await? {
            let checked = removed
                .mark_in(table, &file, &manifest, &self.changed_data_files, writer)
                .await?;
            rewritten
                .manifests
                .insert(file.manifest_path.clone(), checked);
            result.push(file);
        }

        let mut removed_files = Vec::new();
        let mut kept = Vec::with_capacity(result.len());
        for manifest in result {
            let is_kept = |m: &ManifestFile| m.has_added_files() || m.has_existing_files();
            match rewritten.manifests.get(&manifest.manifest_path) {
                Some(checked) => {
                    for file in &checked.removed {
                        to_find.remove(&file_key(file));
                    }
                    for path in &checked.changed {
                        to_find_changed.remove(path.as_str());
                    }
                    removed_files.extend(checked.removed.iter().cloned());
                    match &checked.replacement {
                        // Stays even if it has only removed files, which belong to this snapshot.
                        Some(replacement) => kept.push(replacement.clone()),
                        None if is_kept(&manifest) => kept.push(manifest),
                        None => {}
                    }
                }
                None if is_kept(&manifest) => kept.push(manifest),
                None => {}
            }
        }
        let missing = to_find.iter().map(|(path, _)| *path);
        if let Some(path) = missing.chain(to_find_changed).next() {
            return conflict(format!("it removed or replaced {}", path));
        }
        Ok((kept, removed_files))
    }

    /// The changed files were in the manifests of the base, so they are still there if these are.
    async fn may_miss_changed_files(
        &self,
        table: &Table,
        manifests: &[ManifestFile],
    ) -> Result<bool> {
        let snapshot = table.metadata().current_snapshot_id();
        if self.changed_data_files.is_empty()
            || snapshot == self.base.metadata().current_snapshot_id()
        {
            return Ok(false);
        }
        let paths = manifests.iter().map(|m| m.manifest_path.as_str());
        let paths = paths.collect::<HashSet<_>>();
        let base = current_manifests(&self.base).await?;
        let mut base = base.iter().filter(|m| self.may_have_changed_files(m));
        Ok(base.any(|m| !paths.contains(m.manifest_path.as_str())))
    }

    fn may_have_changed_files(&self, manifest: &ManifestFile) -> bool {
        manifest.content == ManifestContentType::Data
            && has_spec(&self.changed_data_files, manifest.partition_spec_id)
    }

    /// Writes manifests of the added files, one per kind and partition spec.
    async fn added_manifests(
        &self,
        table: &Table,
        writer: &mut SnapshotWriter,
        rewritten: &mut RewrittenManifests,
    ) -> Result<Vec<ManifestFile>> {
        if let Some(added) = &rewritten.added {
            return Ok(added.clone());
        }
        let mut added = Vec::new();
        let data = (ManifestContentType::Data, &self.added_data_files);
        let deletes = (ManifestContentType::Deletes, &self.added_delete_files);
        for (content, files) in [data, deletes] {
            let mut by_spec = BTreeMap::<i32, Vec<&DataFile>>::new();
            for file in files {
                by_spec
                    .entry(file.partition_spec_id())
                    .or_default()
                    .push(file);
            }
            let sequence_number = match content {
                ManifestContentType::Data => self.data_sequence_number,
                ManifestContentType::Deletes => None,
            };
            for (spec_id, files) in by_spec {
                let metadata = table.metadata();
                let Some(spec) = metadata.partition_spec_by_id(spec_id) else {
                    return conflict("the partitioning that was written for is gone");
                };
                let schema = schema_of_spec(metadata, spec);
                let mut manifest =
                    writer.manifest(table, content, schema, spec.as_ref().clone())?;
                for file in files {
                    let sequence_number = sequence_number.unwrap_or(NEW_SEQUENCE_NUMBER);
                    manifest.add_file(file.clone(), sequence_number)?;
                }
                added.push(manifest.write_manifest_file().await?);
            }
        }
        rewritten.added = Some(added.clone());
        Ok(added)
    }

    fn summary(
        &self,
        metadata: &TableMetadata,
        removed: &[DataFile],
    ) -> Result<HashMap<String, String>> {
        let mut summary = SnapshotSummaryCollector::default();
        summary.set_partition_summary_limit(partition_summary_limit(metadata));
        let added = self.added_data_files.iter().chain(&self.added_delete_files);
        for (file, is_added) in (added.map(|f| (f, true))).chain(removed.iter().map(|f| (f, false)))
        {
            let spec = metadata
                .partition_spec_by_id(file.partition_spec_id())
                .ok_or_else(|| Error::new(ErrorKind::DataInvalid, "Unknown partition spec"))?;
            let schema = schema_of_spec(metadata, spec);
            if is_added {
                summary.add_file(file, schema, spec.clone());
            } else {
                summary.remove_file(file, schema, spec.clone());
            }
        }
        Ok(summary.build())
    }
}

/// The manifests that a new snapshot has, and what its summary tells about the change.
pub struct NewSnapshot {
    pub operation: Operation,
    pub changes: HashMap<String, String>,
    pub manifests: Vec<ManifestFile>,
}

/// Makes a new snapshot from the table as it is at each attempt to commit.
#[async_trait]
pub trait SnapshotChange: Send {
    /// Returns nothing if there is nothing to change.
    async fn apply(
        &mut self,
        table: &Table,
        writer: &mut SnapshotWriter,
    ) -> Result<Option<NewSnapshot>>;
}

struct RowChange {
    change: TableChange,
    rewritten: RewrittenManifests,
}

#[async_trait]
impl SnapshotChange for RowChange {
    async fn apply(
        &mut self,
        table: &Table,
        writer: &mut SnapshotWriter,
    ) -> Result<Option<NewSnapshot>> {
        let snapshot = self.change.apply(table, writer, &mut self.rewritten).await;
        snapshot.map(Some)
    }
}

/// Commits a change to the main branch.
pub async fn commit(
    catalog: &dyn Catalog,
    base: &Table,
    change: impl SnapshotChange,
) -> Result<Table> {
    commit_to(catalog, MAIN_BRANCH, base, change).await
}

/// Commits a change to a branch, again if others commit at the same time. Files that were written
/// for it and aren't needed are deleted.
async fn commit_to(
    catalog: &dyn Catalog,
    branch: &str,
    base: &Table,
    mut change: impl SnapshotChange,
) -> Result<Table> {
    let retries = Retries::new(base.metadata())?;
    let mut writer = SnapshotWriter::new(base, branch);
    let mut attempt = 0;
    loop {
        // The answer to an earlier attempt may be lost, or be wrong after a retry on the way.
        let committed = match catalog.load_table(base.identifier()).await {
            Ok(table) if writer.is_committed(table.metadata()) => {
                return Ok(writer.finish(table).await)
            }
            Ok(table) => try_commit(catalog, &table, &mut change, &mut writer).await,
            Err(e) => Err(e.into()),
        };
        let error = match committed {
            Ok((table, kept)) => {
                writer.discard_except(&table, &kept).await;
                return Ok(table);
            }
            Err(CommitError::Unknown(e)) if is_metastore_error(&e) => {
                return Err(CommitError::Unknown(e))
            }
            Err(CommitError::Unknown(e)) => match catalog.load_table(base.identifier()).await {
                Ok(table) if writer.is_committed(table.metadata()) => {
                    return Ok(writer.finish(table).await)
                }
                Ok(table) if writer.is_outdated(table.metadata()) => outdated(e).into(),
                _ => return Err(CommitError::Unknown(e)),
            },
            Err(e) => e,
        };
        let is_retryable = matches!(&error, CommitError::Failed(e) if e.retryable());
        if is_retryable {
            if let Some(delay) = retries.delay(attempt) {
                attempt += 1;
                tokio::time::sleep(delay).await;
                continue;
            }
        }
        if writer.is_sent {
            // A conflict can come from a repeated request after the first one was committed.
            match catalog.load_table(base.identifier()).await {
                Ok(table) if writer.is_committed(table.metadata()) => {
                    return Ok(writer.finish(table).await)
                }
                Ok(_) => {}
                Err(e) => return Err(CommitError::Unknown(e)),
            }
        }
        writer.discard_except(base, &HashSet::new()).await;
        return match error {
            CommitError::Failed(e) if e.kind() == ErrorKind::CatalogCommitConflicts => {
                conflict("too many other commits")
            }
            e => Err(e),
        };
    }
}

async fn try_commit(
    catalog: &dyn Catalog,
    table: &Table,
    change: &mut impl SnapshotChange,
    writer: &mut SnapshotWriter,
) -> Result<(Table, HashSet<String>)> {
    let mut requirements = other_branches(table.metadata(), &writer.branch)?;
    let table = &on_branch(table, &writer.branch, Runtime::try_current()?)?;
    let Some(snapshot) = change.apply(table, writer).await? else {
        return Ok((table.clone(), HashSet::new()));
    };
    let NewSnapshot {
        operation,
        changes,
        manifests,
    } = snapshot;
    let paths = manifests.iter().map(|m| m.manifest_path.clone());
    let mut kept = paths.collect::<HashSet<_>>();
    let update = writer
        .write_snapshot(table, operation, changes, manifests)
        .await?;
    kept.insert(update.manifest_list);
    requirements.extend(update.requirements);
    let commit = TableCommit::builder()
        .ident(table.identifier().clone())
        .updates(update.updates)
        .requirements(requirements)
        .build();
    writer.is_sent = true;
    let committed = catalog.update_table(commit).await.map_err(|e| {
        match e.kind() {
            // Catalogs refuse a commit with `PreconditionFailed` before they send it.
            ErrorKind::CatalogCommitConflicts | ErrorKind::PreconditionFailed => {
                CommitError::Failed(e)
            }
            _ if e.retryable() => CommitError::Failed(e),
            _ => CommitError::Unknown(e),
        }
    })?;
    Ok((committed, kept))
}

/// What one commit wrote for the manifests of the table, by their paths. The files that others
/// commit in the meantime are in other manifests, so the next attempt can use it again.
#[derive(Default)]
struct RewrittenManifests {
    format_version: Option<FormatVersion>,
    manifests: HashMap<String, CheckedManifest>,
    added: Option<Vec<ManifestFile>>,
}

struct CheckedManifest {
    /// None if the manifest has no removed files.
    replacement: Option<ManifestFile>,
    removed: Vec<DataFile>,
    /// Paths of changed data files that are in the manifest.
    changed: Vec<String>,
}

/// Deletion vectors of several data files can be in one file.
type FileKey<'a> = (&'a str, Option<i64>);

fn file_key(file: &DataFile) -> FileKey<'_> {
    (file.file_path(), file.content_offset())
}

fn file_paths(files: &[DataFile]) -> HashSet<&str> {
    files.iter().map(|f| f.file_path()).collect()
}

fn has_spec(files: &[DataFile], spec_id: i32) -> bool {
    files.iter().any(|f| f.partition_spec_id() == spec_id)
}

struct RemovedFiles<'a> {
    change: &'a TableChange,
    files: HashSet<FileKey<'a>>,
    data_files: HashSet<&'a str>,
}

impl<'a> RemovedFiles<'a> {
    fn new(change: &'a TableChange) -> Self {
        let deletes = change.removed_delete_files.iter();
        Self {
            change,
            files: change
                .removed_data_files
                .iter()
                .chain(deletes)
                .map(file_key)
                .collect(),
            data_files: file_paths(&change.removed_data_files),
        }
    }

    fn may_be_in(&self, manifest: &ManifestFile) -> bool {
        let spec_id = manifest.partition_spec_id;
        has_spec(&self.change.removed_data_files, spec_id)
            || manifest.content == ManifestContentType::Deletes
                && has_spec(&self.change.removed_delete_files, spec_id)
    }

    fn contains(&self, file: &DataFile) -> bool {
        self.files.contains(&file_key(file))
            || file
                .referenced_data_file()
                .is_some_and(|data| self.data_files.contains(data.as_str()))
    }

    /// Writes a new version of a manifest if it has removed files.
    async fn mark_in(
        &self,
        table: &Table,
        file: &ManifestFile,
        manifest: &Manifest,
        changed: &[DataFile],
        writer: &mut SnapshotWriter,
    ) -> Result<CheckedManifest> {
        let live = || manifest.entries().iter().filter(|e| e.is_alive());
        let changed = file_paths(changed);
        let mut checked = CheckedManifest {
            replacement: None,
            removed: live()
                .map(|e| e.data_file())
                .filter(|f| self.contains(f))
                .cloned()
                .collect(),
            changed: live()
                .map(|e| e.file_path())
                .filter(|path| changed.contains(path))
                .map(str::to_string)
                .collect(),
        };
        if checked.removed.is_empty() {
            return Ok(checked);
        }
        // Values in the manifest are of the types that its own schema has.
        let metadata = manifest.metadata();
        let mut replacement = writer.manifest(
            table,
            file.content,
            metadata.schema().clone(),
            metadata.partition_spec().clone(),
        )?;
        for entry in live() {
            let is_removed = self.contains(entry.data_file());
            let entry = entry.as_ref().clone();
            if is_removed {
                replacement.add_delete_entry(entry)?;
            } else {
                replacement.add_existing_entry(entry)?;
            }
        }
        checked.replacement = Some(replacement.write_manifest_file().await?);
        Ok(checked)
    }
}

pub struct SnapshotUpdate {
    pub updates: Vec<TableUpdate>,
    pub requirements: Vec<TableRequirement>,
    pub manifest_list: String,
}

/// Writes the metadata files of one new snapshot, in as many attempts as it takes.
pub struct SnapshotWriter {
    branch: String,
    commit_id: Uuid,
    snapshot_id: i64,
    /// That of the last attempt.
    sequence_number: Option<i64>,
    /// Every file gets another name, also those of later attempts.
    written: Vec<String>,
    /// The catalog got the snapshot, so whether the files are in use has to be looked up.
    is_sent: bool,
}

impl SnapshotWriter {
    pub fn new(table: &Table, branch: &str) -> Self {
        let is_free = |id: &i64| *id > 0 && table.metadata().snapshot_by_id(*id).is_none();
        let ids = std::iter::repeat_with(|| rand::random::<i64>() & i64::MAX);
        Self {
            branch: branch.to_string(),
            commit_id: Uuid::new_v4(),
            snapshot_id: { ids }.find(is_free).unwrap_or(1),
            sequence_number: None,
            written: Vec::new(),
            is_sent: false,
        }
    }

    /// Starts a manifest whose new entries belong to the snapshot.
    pub fn manifest(
        &mut self,
        table: &Table,
        content: ManifestContentType,
        schema: SchemaRef,
        spec: PartitionSpec,
    ) -> iceberg::Result<ManifestWriter> {
        let metadata = table.metadata();
        let path = format!(
            "{}/{}-m{}.avro",
            metadata.metadata_location()?,
            self.commit_id,
            self.written.len()
        );
        let output = table.file_io().new_output(&path)?;
        self.written.push(path);
        let writer = ManifestWriterBuilder::new(output, Some(self.snapshot_id), schema, spec);
        Ok(match (metadata.format_version(), content) {
            (FormatVersion::V1, ManifestContentType::Data) => writer.build_v1(),
            (FormatVersion::V1, ManifestContentType::Deletes) => {
                return Err(Error::new(
                    ErrorKind::FeatureUnsupported,
                    "Tables of format version 1 can't have deleted rows",
                ))
            }
            (FormatVersion::V2, ManifestContentType::Data) => writer.build_v2_data(),
            (FormatVersion::V2, ManifestContentType::Deletes) => writer.build_v2_deletes(),
            (FormatVersion::V3, ManifestContentType::Data) => writer.build_v3_data(),
            (FormatVersion::V3, ManifestContentType::Deletes) => writer.build_v3_deletes(),
        })
    }

    /// Writes the list of `manifests`, which are all that the branch has from then on. `table` has the
    /// latest snapshot of the branch as the current one. `changes` are the parts of the summary that tell what the snapshot adds and removes.
    pub async fn write_snapshot(
        &mut self,
        table: &Table,
        operation: Operation,
        changes: HashMap<String, String>,
        manifests: Vec<ManifestFile>,
    ) -> iceberg::Result<SnapshotUpdate> {
        let metadata = table.metadata();
        let id = self.snapshot_id;
        let parent = metadata.current_snapshot_id();
        let sequence_number = metadata.next_sequence_number();
        self.sequence_number = Some(sequence_number);
        let first_row_id = metadata.next_row_id();
        let manifest_list = format!(
            "{}/snap-{}-{}-{}.avro",
            metadata.metadata_location()?,
            id,
            self.written.len(),
            self.commit_id
        );
        self.written.push(manifest_list.clone());
        let output = table.file_io().new_output(&manifest_list)?.writer().await?;
        let mut list = match metadata.format_version() {
            FormatVersion::V1 => ManifestListWriter::v1(output, id, parent),
            FormatVersion::V2 => ManifestListWriter::v2(output, id, parent, sequence_number),
            FormatVersion::V3 => {
                ManifestListWriter::v3(output, id, parent, sequence_number, Some(first_row_id))
            }
        };
        list.add_manifests(manifests.into_iter())?;
        let next_row_id = list.next_row_id();
        list.close().await?;

        let previous = metadata.current_snapshot().map(|s| s.summary());
        let snapshot = Snapshot::builder()
            .with_snapshot_id(id)
            .with_parent_snapshot_id(parent)
            .with_sequence_number(sequence_number)
            .with_timestamp_ms(chrono::Utc::now().timestamp_millis())
            .with_manifest_list(manifest_list.clone())
            .with_summary(Summary {
                operation,
                additional_properties: with_totals(changes, previous),
            })
            .with_schema_id(metadata.current_schema_id());
        let snapshot = match next_row_id {
            Some(next) => snapshot
                .with_row_range(first_row_id, next.saturating_sub(first_row_id))
                .build(),
            None => snapshot.build(),
        };
        let retention = metadata.retention_for_ref(&self.branch).cloned();
        let retention = retention.unwrap_or(SnapshotRetention::branch(None, None, None));
        let updates = vec![
            TableUpdate::AddSnapshot { snapshot },
            TableUpdate::SetSnapshotRef {
                ref_name: self.branch.clone(),
                reference: SnapshotReference::new(id, retention),
            },
        ];
        let requirements = vec![
            TableRequirement::UuidMatch {
                uuid: metadata.uuid(),
            },
            TableRequirement::RefSnapshotIdMatch {
                r#ref: self.branch.clone(),
                snapshot_id: parent,
            },
        ];
        Ok(SnapshotUpdate {
            updates,
            requirements,
            manifest_list,
        })
    }

    /// Whether catalogs refuse the last snapshot from now on, because another branch that wasn't there
    /// before has got one with its sequence number.
    pub fn is_outdated(&self, metadata: &TableMetadata) -> bool {
        metadata.format_version() >= FormatVersion::V2
            && !self.is_committed(metadata)
            && self
                .sequence_number
                .is_some_and(|number| metadata.last_sequence_number() >= number)
    }

    pub fn is_committed(&self, metadata: &TableMetadata) -> bool {
        let snapshot = metadata.snapshot_by_id(self.snapshot_id);
        snapshot.is_some()
    }

    /// Deletes what earlier attempts wrote, once `table` has the snapshot.
    async fn finish(self, table: Table) -> Table {
        let Some(snapshot) = table.metadata().snapshot_by_id(self.snapshot_id) else {
            return table;
        };
        match table.manifest_list_reader(snapshot).load().await {
            Ok(list) => {
                let manifests = list.entries().iter().map(|m| m.manifest_path.clone());
                let list = snapshot.manifest_list().to_string();
                let kept = manifests.chain([list]).collect();
                self.discard_except(&table, &kept).await;
            }
            Err(e) => log::warn!("Can't look for unused Iceberg metadata: {}", e),
        }
        table
    }

    /// Deletes what was written and isn't in the table. What stays is found by a later cleanup.
    pub async fn discard_except(self, table: &Table, kept: &HashSet<String>) {
        for path in self.written.iter().filter(|path| !kept.contains(*path)) {
            if let Err(e) = table.file_io().delete(path).await {
                log::warn!("Can't delete unused Iceberg metadata {}: {}", path, e);
            }
        }
    }
}

/// Waits between attempts, as the properties of the table say.
pub struct Retries {
    max_retries: usize,
    min_wait: Duration,
    max_wait: Duration,
    deadline: Instant,
}

impl Retries {
    pub fn new(metadata: &TableMetadata) -> iceberg::Result<Self> {
        let properties = metadata.table_properties();
        let total = Duration::from_millis(properties.commit_total_retry_timeout_ms()?);
        // More than the default wait of any table, and far from what an `Instant` can hold.
        let total = total.min(Duration::from_secs(24 * 60 * 60));
        Ok(Self {
            max_retries: properties.commit_num_retries()?,
            min_wait: Duration::from_millis(properties.commit_min_retry_wait_ms()?),
            max_wait: Duration::from_millis(properties.commit_max_retry_wait_ms()?),
            deadline: Instant::now() + total,
        })
    }

    /// None if the last attempt was made.
    pub fn delay(&self, attempt: usize) -> Option<Duration> {
        let factor = 1 << attempt.min(16);
        let delay = jittered(self.min_wait.saturating_mul(factor).min(self.max_wait));
        (attempt < self.max_retries && Instant::now() + delay < self.deadline).then_some(delay)
    }
}

pub async fn current_manifests(table: &Table) -> iceberg::Result<Vec<ManifestFile>> {
    let Some(snapshot) = table.metadata().current_snapshot() else {
        return Ok(Vec::new());
    };
    let list = table.manifest_list_reader(snapshot).load().await?;
    Ok(list.consume_entries().into_iter().collect())
}

/// Reads manifests in any order.
pub fn read_manifests(
    table: &Table,
    manifests: Vec<ManifestFile>,
) -> impl futures::Stream<Item = iceberg::Result<(ManifestFile, Manifest)>> + Unpin + Send {
    let table = table.clone();
    futures::stream::iter(manifests)
        .map(move |file| {
            let reader = table.manifest_reader();
            async move {
                let manifest = reader.read(&file).await?;
                Ok((file, manifest))
            }
        })
        .buffer_unordered(MANIFEST_READERS)
        .boxed()
}

pub fn is_deletion_vector(file: &DataFile) -> bool {
    file.content_type() == DataContentType::PositionDeletes
        && file.file_format() == DataFileFormat::Puffin
}

/// Whether a later snapshot than the given one did more than write the same rows to other files.
fn has_other_rows(since: Option<i64>, metadata: &TableMetadata) -> bool {
    let mut snapshot = metadata.current_snapshot();
    while let Some(later) = snapshot.filter(|s| Some(s.snapshot_id()) != since) {
        if later.summary().operation != Operation::Replace {
            return true;
        }
        let parent = later.parent_snapshot_id();
        snapshot = parent.and_then(|id| metadata.snapshot_by_id(id));
    }
    false
}

/// The latest snapshot of a branch or tag.
pub fn head_of(metadata: &TableMetadata, name: &str) -> Option<i64> {
    metadata.snapshot_for_ref(name).map(|s| s.snapshot_id())
}

/// Snapshots of all branches share their sequence numbers, so catalogs refuse one made before a
/// commit to another branch, but not as a conflict. These requirements make it one that can be tried
/// again. A branch that isn't there yet can't be named, see `is_outdated`.
pub fn other_branches(metadata: &TableMetadata, branch: &str) -> Result<Vec<TableRequirement>> {
    let references = references(metadata)?;
    let main = (MAIN_BRANCH.to_string(), metadata.current_snapshot_id());
    let others = references
        .into_iter()
        .filter(|(name, reference)| reference.is_branch() && name != MAIN_BRANCH)
        .map(|(name, reference)| (name, Some(reference.snapshot_id)));
    Ok(std::iter::once(main)
        .chain(others)
        .filter(|(name, _)| name != branch)
        .map(|(name, snapshot_id)| TableRequirement::RefSnapshotIdMatch {
            r#ref: name,
            snapshot_id,
        })
        .collect())
}

/// The conflict that a catalog reported as another error.
pub fn outdated(error: Error) -> Error {
    Error::new(
        ErrorKind::CatalogCommitConflicts,
        "Another branch got a snapshot at the same time",
    )
    .with_retryable(true)
    .with_source(error)
}

/// Whether the current snapshot comes from the given one through commits only.
fn is_ancestor(snapshot_id: Option<i64>, metadata: &TableMetadata) -> bool {
    descends_from(metadata.current_snapshot(), snapshot_id, metadata)
}

/// Whether a snapshot is the one with the given id or comes from it through commits only.
pub fn descends_from<'a>(
    mut current: Option<&'a SnapshotRef>,
    snapshot_id: Option<i64>,
    metadata: &'a TableMetadata,
) -> bool {
    let Some(snapshot_id) = snapshot_id else {
        // Everything comes after an empty table.
        return true;
    };
    while let Some(snapshot) = current {
        if snapshot.snapshot_id() == snapshot_id {
            return true;
        }
        let parent = snapshot.parent_snapshot_id();
        current = parent.and_then(|id| metadata.snapshot_by_id(id));
    }
    false
}

/// Whether an equality delete file is for all partitions, also of other partition specs.
fn is_global(metadata: &TableMetadata, deletes: &DataFile) -> bool {
    metadata
        .partition_spec_by_id(deletes.partition_spec_id())
        .map_or(true, |spec| spec.is_unpartitioned())
}

/// Whether a delete file can have deletes for rows of a data file that was there before.
pub fn may_delete_from(metadata: &TableMetadata, deletes: &DataFile, file: &DataFile) -> bool {
    if deletes.content_type() == DataContentType::EqualityDeletes {
        return is_global(metadata, deletes)
            || deletes.partition_spec_id() == file.partition_spec_id()
                && deletes.partition() == file.partition();
    }
    let path = file.file_path();
    if let Some(only) = deletes.referenced_data_file() {
        return only == path;
    }
    // Bounds can be cut, but still have all paths between them.
    let bound = |bounds: &HashMap<i32, iceberg::spec::Datum>| {
        let bound = bounds.get(&RESERVED_FIELD_ID_DELETE_FILE_PATH)?;
        match bound.literal() {
            PrimitiveLiteral::String(path) => Some(path.clone()),
            _ => None,
        }
    };
    let is_below = bound(deletes.lower_bounds()).is_some_and(|lower| path < lower.as_str());
    let is_above = bound(deletes.upper_bounds()).is_some_and(|upper| path > upper.as_str());
    !is_below && !is_above
}

/// The newest schema with the columns of a partition spec: they may be dropped by now.
pub fn schema_of_spec(metadata: &TableMetadata, spec: &PartitionSpec) -> SchemaRef {
    let has_columns = |schema: &&SchemaRef| {
        let mut ids = spec.fields().iter().map(|f| f.source_id);
        ids.all(|id| schema.field_by_id(id).is_some())
    };
    let current = metadata.current_schema();
    if has_columns(&current) {
        return current.clone();
    }
    metadata
        .schemas_iter()
        .filter(has_columns)
        .max_by_key(|schema| schema.schema_id())
        .unwrap_or(current)
        .clone()
}

/// Up to how many changed partitions a snapshot tells what changed in each of them.
pub fn partition_summary_limit(metadata: &TableMetadata) -> u64 {
    metadata
        .properties()
        .get(TableProperties::PROPERTY_WRITE_PARTITION_SUMMARY_LIMIT)
        .and_then(|limit| limit.parse().ok())
        .unwrap_or(TableProperties::PROPERTY_WRITE_PARTITION_SUMMARY_LIMIT_DEFAULT)
}

/// Adds the totals of the table after `changes` that aren't there. A total that isn't known stays
/// out.
fn with_totals(
    mut changes: HashMap<String, String>,
    previous: Option<&Summary>,
) -> HashMap<String, String> {
    for (total, added, removed) in TOTALS {
        if changes.contains_key(*total) {
            continue;
        }
        let change = |name: &str| changes.get(name).map_or(Some(0), |v| v.parse::<u64>().ok());
        let before = match previous {
            Some(summary) => summary
                .additional_properties
                .get(*total)
                .and_then(|v| v.parse::<u64>().ok()),
            None => Some(0),
        };
        let after = (|| (before? + change(added)?).checked_sub(change(removed)?))();
        if let Some(after) = after {
            changes.insert(total.to_string(), after.to_string());
        }
    }
    changes
}

#[cfg(test)]
pub(super) mod tests;
