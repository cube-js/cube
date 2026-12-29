use crate::iceberg::maintenance::files::{
    earlier_versions, heads, metadata_files, statistics_of, unsafe_to_delete, FileSet, Snapshots,
};
use crate::iceberg::maintenance::options::ExpireOptions;
use crate::iceberg::maintenance::orphans::{check_location, check_not_replaced};
use crate::iceberg::maintenance::{
    cutoff, delete_files, files_are_left, is_below, Maintenance, Metrics,
};
use chrono::Utc;
use iceberg::spec::{SnapshotRef, TableMetadata, MAIN_BRANCH};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::Result;
use std::collections::HashSet;

impl Maintenance {
    /// Removes old snapshots from the table, then the files that only they needed.
    pub async fn expire_snapshots(&self, options: ExpireOptions) -> Result<Metrics> {
        let before = self.load_table().await?;
        check_location(&before)?;
        let cutoff = cutoff(options.retention);
        let older_than = replaced_before(before.metadata(), cutoff);
        let has_old = before
            .metadata()
            .snapshots()
            .any(|snapshot| snapshot.timestamp_ms() < older_than);
        if !has_old && !has_old_refs(before.metadata())? {
            return Ok(Expired::default().metrics());
        }
        // Before the commit, because the table shouldn't change if this fails.
        let candidates = self.list_metadata_files(&before).await?;
        // Listing takes a while. What was committed meanwhile isn't that of others.
        let before = self.reload(&before).await?;
        let mut others = FileSet::default();
        let earlier = earlier_versions(&before).await;
        self.add_files_of_others(&before, &earlier, candidates, &mut others)
            .await?;
        // Another statement may have moved or removed a branch or tag just now.
        self.add_files_at(&before, &earlier, cutoff, &mut others)
            .await?;
        let older_than = replaced_before(before.metadata(), cutoff);
        check_branch_ages(before.metadata(), cutoff, options.retain_last)?;

        let transaction = Transaction::new(&before);
        let mut action = transaction
            .expire_snapshots()
            .expire_older_than_ms(older_than);
        if let Some(retain_last) = options.retain_last {
            action = action.retain_last(retain_last);
        }
        let after = action
            .apply(transaction)?
            .commit(self.catalog.as_ref())
            .await?;
        let expired = async {
            let after = self.stored(&after, &before).await?;
            check_not_replaced(before.metadata(), after.metadata(), &self.ident)?;
            check_location(&after)?;
            check_later(before.metadata(), after.metadata())?;
            Expired::find(&before, &after, &others, cutoff).await
        };
        let expired = expired.await.map_err(files_are_left)?;
        let metrics = expired.metrics();
        delete_files(before.file_io(), expired.into_paths()).await?;
        Ok(metrics)
    }
}

/// A version from before the expiry lacks newer snapshots, which would look like expired ones.
fn check_later(before: &TableMetadata, after: &TableMetadata) -> Result<()> {
    if after.last_updated_ms() >= before.last_updated_ms() {
        return Ok(());
    }
    Err(unsafe_to_delete(
        "The catalog returned an older version of the table after the commit".to_string(),
    ))
}

/// Whether there is a branch or tag that expires because of its own age.
fn has_old_refs(metadata: &TableMetadata) -> Result<bool> {
    let default = metadata.table_properties().max_ref_age_ms()?;
    let now = Utc::now().timestamp_millis();
    let json = serde_json::to_value(metadata)?;
    let refs = json["refs"].as_object().into_iter().flatten();
    let mut others = refs.filter(|(name, _)| *name != MAIN_BRANCH);
    Ok(others.any(|(_, r)| {
        let id = r["snapshot-id"].as_i64();
        let snapshot = id.and_then(|id| metadata.snapshot_by_id(id));
        let age = r["max-ref-age-ms"].as_i64().unwrap_or(default);
        snapshot.is_some_and(|snapshot| now.saturating_sub(snapshot.timestamp_ms()) > age)
    }))
}

/// The time from which on snapshots are needed to read the table as of `cutoff` or later.
fn replaced_before(metadata: &TableMetadata, cutoff: i64) -> i64 {
    current_since(metadata, cutoff)
        .map(|snapshot| snapshot.timestamp_ms())
        .fold(cutoff, i64::min)
}

/// The snapshots that were the current one at `cutoff` or later. They can be much older, also
/// because the table was rolled back, but queries that started then may still read them.
fn current_since(metadata: &TableMetadata, cutoff: i64) -> impl Iterator<Item = &SnapshotRef> {
    let history = metadata.history().iter();
    let (before, since): (Vec<_>, Vec<_>) =
        history.partition(|entry| entry.timestamp_ms() <= cutoff);
    let at_cutoff = before.into_iter().max_by_key(|entry| entry.timestamp_ms());
    since
        .into_iter()
        .chain(at_cutoff)
        .map(|entry| entry.snapshot_id)
        .chain(replaced_on_branches(metadata, cutoff))
        .filter_map(|id| metadata.snapshot_by_id(id))
}

/// Other branches than the main one have no history, but a snapshot was the current one of its
/// branch at least until the next one was committed. Returns the ids of those replaced since then.
fn replaced_on_branches(metadata: &TableMetadata, cutoff: i64) -> impl Iterator<Item = i64> + '_ {
    metadata
        .snapshots()
        .filter(move |snapshot| snapshot.timestamp_ms() > cutoff)
        .filter_map(|snapshot| snapshot.parent_snapshot_id())
}

/// Branches can have an age of their own for snapshots to expire, which the library uses instead of
/// the time it's given. Fails if that expires a snapshot that was the current one since `cutoff`.
fn check_branch_ages(
    metadata: &TableMetadata,
    cutoff: i64,
    retain_last: Option<usize>,
) -> Result<()> {
    let older_than = replaced_before(metadata, cutoff);
    let retain_last = match retain_last {
        Some(retain_last) => retain_last,
        None => metadata.table_properties().min_snapshots_to_keep()?,
    };
    let now = Utc::now().timestamp_millis();
    let json = serde_json::to_value(metadata)?;
    let refs = json["refs"].as_object().into_iter().flatten();
    let mut retained = heads(metadata)?;
    let mut expired = Vec::new();
    for (name, branch) in refs.filter(|(_, r)| r["type"] == "branch") {
        let age = branch["max-snapshot-age-ms"].as_i64();
        let older_than = age.map_or(older_than, |age| now.saturating_sub(age));
        let count = branch["min-snapshots-to-keep"].as_u64();
        let count = count.map_or(retain_last, |count| count as usize);
        let mut next = branch["snapshot-id"].as_i64();
        let snapshots = std::iter::from_fn(|| {
            let snapshot = metadata.snapshot_by_id(next?)?;
            next = snapshot.parent_snapshot_id();
            Some(snapshot)
        });
        for (i, snapshot) in snapshots.enumerate() {
            // The library would never finish.
            if i >= metadata.snapshots().len() {
                return Err(unsafe_to_delete(format!(
                    "The snapshots of branch {} are parents of each other",
                    name
                )));
            }
            if i < count || snapshot.timestamp_ms() >= older_than {
                retained.insert(snapshot.snapshot_id());
            } else {
                expired.push((name, snapshot.snapshot_id()));
            }
        }
    }
    // Another branch or a tag can still keep them.
    expired.retain(|(_, id)| !retained.contains(id));
    let needed: HashSet<i64> = current_since(metadata, cutoff)
        .map(|snapshot| snapshot.snapshot_id())
        .collect();
    match expired.iter().find(|(_, id)| needed.contains(id)) {
        Some((name, id)) => Err(unsafe_to_delete(format!(
            "The max-snapshot-age-ms of branch {} expires snapshot {}, which the retention keeps. Raise or remove it",
            name, id
        ))),
        None => Ok(()),
    }
}

/// Files that no snapshot needs anymore.
#[derive(Default)]
struct Expired {
    snapshots: usize,
    manifest_lists: Vec<String>,
    manifests: Vec<String>,
    data_files: Vec<String>,
    statistics: Vec<String>,
    /// Files elsewhere, which stay. The metadata can name any file, also one of others.
    skipped: usize,
}

impl Expired {
    /// Compares the table with what it was, except for files that `others` need.
    async fn find(before: &Table, after: &Table, others: &FileSet, cutoff: i64) -> Result<Self> {
        let expired: Vec<SnapshotRef> = before
            .metadata()
            .snapshots()
            .filter(|s| after.metadata().snapshot_by_id(s.snapshot_id()).is_none())
            .cloned()
            .collect();
        if expired.is_empty() {
            return Ok(Self::default());
        }
        let mut needed = FileSet::default();
        Snapshots::new(after)
            .add_files(after.metadata().snapshots().cloned().collect(), &mut needed)
            .await?;
        metadata_files(after.metadata()).for_each(|path| {
            needed.insert(path);
        });
        // Those that another commit on a branch replaced just before this one, or that reached the
        // age of their branch just now. A branch or tag that was removed could be read until then.
        let read_since: HashSet<i64> = current_since(before.metadata(), cutoff)
            .map(|snapshot| snapshot.snapshot_id())
            .chain(replaced_on_branches(after.metadata(), cutoff))
            .chain(heads(before.metadata())?)
            .collect();
        statistics_of(before.metadata(), &read_since).for_each(|path| {
            needed.insert(path);
        });
        let read = expired
            .iter()
            .filter(|snapshot| read_since.contains(&snapshot.snapshot_id()));
        Snapshots::that_may_lack_files(before)
            .add_files(read.cloned().collect(), &mut needed)
            .await?;

        let mut found = Self {
            snapshots: expired.len(),
            ..Self::default()
        };
        let location = after.metadata().location();
        let mut skipped = 0;
        let mut take = |paths: &mut Vec<String>, path: &str| {
            // Also keeps the same file from being taken twice.
            if others.contains(path) || !needed.insert(path) {
                return;
            }
            if is_below(path, location) {
                paths.push(path.to_string());
            } else {
                skipped += 1;
            }
        };
        for statistics in before.metadata().statistics_iter() {
            take(&mut found.statistics, &statistics.statistics_path);
        }
        for statistics in before.metadata().partition_statistics_iter() {
            take(&mut found.statistics, &statistics.statistics_path);
        }
        // Another catalog that had the table may have expired them already.
        let snapshots = Snapshots::that_may_lack_files(before);
        let mut seen = FileSet::default();
        let manifests = snapshots.manifests(expired.clone(), &mut seen).await?;
        for snapshot in expired {
            take(&mut found.manifest_lists, snapshot.manifest_list());
        }
        let manifests: Vec<_> = manifests
            .into_iter()
            .filter(|manifest| {
                let count = found.manifests.len();
                take(&mut found.manifests, &manifest.manifest_path);
                found.manifests.len() > count
            })
            .collect();
        snapshots
            .read_manifests(&manifests, |manifest| {
                for entry in manifest.entries() {
                    take(&mut found.data_files, entry.file_path());
                }
            })
            .await?;
        found.skipped = skipped;
        Ok(found)
    }

    fn metrics(&self) -> Metrics {
        vec![
            ("expired_snapshots_count", self.snapshots),
            ("deleted_data_files_count", self.data_files.len()),
            ("deleted_manifests_count", self.manifests.len()),
            ("deleted_manifest_lists_count", self.manifest_lists.len()),
            ("deleted_statistics_files_count", self.statistics.len()),
            ("skipped_files_count", self.skipped),
        ]
    }

    /// In the order to delete them. Without its list, nobody takes a snapshot for one that is
    /// still used, so what is left if this stops halfway counts as orphan files.
    fn into_paths(self) -> Vec<String> {
        let mut paths = self.manifest_lists;
        paths.extend(self.manifests);
        paths.extend(self.data_files);
        paths.extend(self.statistics);
        paths
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::iceberg::maintenance::options::OrphanOptions;
    use crate::iceberg::maintenance::tests::{
        append, maintenance, new_table, table, with_metadata,
    };
    use crate::iceberg::storage::IcebergStorageFactory;
    use async_trait::async_trait;
    use iceberg::io::FileIOBuilder;
    use iceberg::{
        Catalog, Namespace, NamespaceIdent, Runtime, TableCommit, TableCreation, TableIdent,
    };
    use serde_json::json;
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    /// Commits to a table right after it was loaded for the first time.
    #[derive(Debug)]
    struct BusyCatalog {
        inner: Arc<dyn Catalog>,
        is_loaded: AtomicBool,
        /// Sends metadata without snapshots, unlike that in the file.
        hides_snapshots: bool,
        /// Sends another storage from the second time on.
        changes_storage: bool,
    }

    #[async_trait]
    impl Catalog for BusyCatalog {
        async fn load_table(&self, table: &TableIdent) -> Result<Table> {
            let loaded = self.inner.load_table(table).await;
            let is_first = !self.is_loaded.swap(true, Ordering::Relaxed);
            if is_first {
                append(self.inner.as_ref(), table, "meanwhile").await;
                // The new files are older than a retention of 0 then.
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let mut loaded = loaded?;
            if self.changes_storage && !is_first {
                // Can't read the files of the table.
                let storage = IcebergStorageFactory::new(false, Vec::new(), false);
                loaded = Table::builder()
                    .file_io(FileIOBuilder::new(Arc::new(storage)).build())
                    .metadata(loaded.metadata_ref())
                    .metadata_location(loaded.metadata_location_result()?)
                    .identifier(loaded.identifier().clone())
                    .runtime(Runtime::current())
                    .build()?;
            }
            if !self.hides_snapshots {
                return Ok(loaded);
            }
            let mut metadata = serde_json::to_value(loaded.metadata())?;
            let fields = metadata.as_object_mut().unwrap();
            for name in ["snapshots", "snapshot-log", "refs", "current-snapshot-id"] {
                fields.remove(name);
            }
            Ok(with_metadata(&loaded, metadata.to_string()))
        }

        async fn update_table(&self, commit: TableCommit) -> Result<Table> {
            self.inner.update_table(commit).await
        }

        async fn list_namespaces(&self, _: Option<&NamespaceIdent>) -> Result<Vec<NamespaceIdent>> {
            unimplemented!()
        }

        async fn create_namespace(
            &self,
            _: &NamespaceIdent,
            _: HashMap<String, String>,
        ) -> Result<Namespace> {
            unimplemented!()
        }

        async fn get_namespace(&self, _: &NamespaceIdent) -> Result<Namespace> {
            unimplemented!()
        }

        async fn namespace_exists(&self, _: &NamespaceIdent) -> Result<bool> {
            unimplemented!()
        }

        async fn update_namespace(
            &self,
            _: &NamespaceIdent,
            _: HashMap<String, String>,
        ) -> Result<()> {
            unimplemented!()
        }

        async fn drop_namespace(&self, _: &NamespaceIdent) -> Result<()> {
            unimplemented!()
        }

        async fn list_tables(&self, _: &NamespaceIdent) -> Result<Vec<TableIdent>> {
            unimplemented!()
        }

        async fn create_table(&self, _: &NamespaceIdent, _: TableCreation) -> Result<Table> {
            unimplemented!()
        }

        async fn drop_table(&self, _: &TableIdent) -> Result<()> {
            unimplemented!()
        }

        async fn purge_table(&self, _: &TableIdent) -> Result<()> {
            unimplemented!()
        }

        async fn table_exists(&self, _: &TableIdent) -> Result<bool> {
            unimplemented!()
        }

        async fn rename_table(&self, _: &TableIdent, _: &TableIdent) -> Result<()> {
            unimplemented!()
        }

        async fn register_table(&self, _: &TableIdent, _: String) -> Result<Table> {
            unimplemented!()
        }
    }

    #[tokio::test]
    async fn commits_while_files_are_listed() {
        let directory = tempfile::tempdir().unwrap();
        let (inner, table) = new_table(directory.path()).await;
        for name in ["1", "2"] {
            append(inner.as_ref(), table.identifier(), name).await;
        }
        let catalog = BusyCatalog {
            inner,
            is_loaded: AtomicBool::new(false),
            hides_snapshots: false,
            changes_storage: true,
        };
        let maintenance = maintenance(Arc::new(catalog), &table);
        tokio::time::sleep(Duration::from_millis(5)).await;
        let options = ExpireOptions {
            retention: Duration::ZERO,
            retain_last: None,
        };
        let metrics = maintenance.expire_snapshots(options).await.unwrap();
        // The version of the new commit is not one of another catalog, which would need the files.
        assert_eq!(metrics[0], ("expired_snapshots_count", 2));
        assert_eq!(metrics[3], ("deleted_manifest_lists_count", 2));
    }

    #[tokio::test]
    async fn commits_while_orphans_are_listed() {
        let directory = tempfile::tempdir().unwrap();
        let (inner, table) = new_table(directory.path()).await;
        append(inner.as_ref(), table.identifier(), "1").await;
        let catalog = BusyCatalog {
            inner,
            is_loaded: AtomicBool::new(false),
            hides_snapshots: false,
            changes_storage: true,
        };
        let maintenance = maintenance(Arc::new(catalog), &table);
        let options = OrphanOptions {
            retention: Duration::ZERO,
            dry_run: true,
        };
        let metrics = maintenance.remove_orphan_files(options).await.unwrap();
        assert_eq!(metrics[1], ("orphan_files_count", 0));
        let table = maintenance.catalog.load_table(&maintenance.ident).await;
        let table = table.unwrap();
        assert_eq!(table.metadata().snapshots().len(), 2);
    }

    #[tokio::test]
    async fn catalogs_can_send_other_metadata_than_the_file_has() {
        let directory = tempfile::tempdir().unwrap();
        let (inner, table) = new_table(directory.path()).await;
        for name in ["1", "2"] {
            append(inner.as_ref(), table.identifier(), name).await;
        }
        let catalog = BusyCatalog {
            inner,
            is_loaded: AtomicBool::new(true),
            hides_snapshots: true,
            changes_storage: false,
        };
        let maintenance = maintenance(Arc::new(catalog), &table);
        let sent = maintenance.catalog.load_table(&maintenance.ident).await;
        assert_eq!(sent.unwrap().metadata().snapshots().len(), 0);
        tokio::time::sleep(Duration::from_millis(5)).await;
        let options = OrphanOptions {
            retention: Duration::ZERO,
            dry_run: true,
        };
        let metrics = maintenance.remove_orphan_files(options).await.unwrap();
        assert_eq!(metrics[1], ("orphan_files_count", 0));
        let options = ExpireOptions {
            retention: Duration::ZERO,
            retain_last: None,
        };
        let metrics = maintenance.expire_snapshots(options).await.unwrap();
        assert_eq!(metrics[0], ("expired_snapshots_count", 0));
    }

    #[tokio::test]
    async fn metadata_is_not_where_the_table_says() {
        let directory = tempfile::tempdir().unwrap();
        let (catalog, table) = new_table(directory.path()).await;
        let mut metadata = serde_json::to_value(table.metadata()).unwrap();
        metadata["properties"]["write.metadata.path"] = json!("file:///elsewhere");
        let changed = with_metadata(&table, metadata.to_string());
        let maintenance = maintenance(catalog, &table);
        check_location(&changed).unwrap();
        let found = maintenance.list_metadata_files(&changed).await.unwrap();
        assert_eq!(found.len(), 1);
    }

    #[tokio::test]
    async fn snapshots_replaced_during_the_commit() {
        let directory = tempfile::tempdir().unwrap();
        let (catalog, table) = new_table(directory.path()).await;
        for name in ["1", "2"] {
            append(catalog.as_ref(), table.identifier(), name).await;
        }
        let before = catalog.load_table(table.identifier()).await.unwrap();
        tokio::time::sleep(Duration::from_millis(5)).await;
        let transaction = Transaction::new(&before);
        let action = transaction
            .expire_snapshots()
            .expire_older_than_ms(Utc::now().timestamp_millis());
        let transaction = action.apply(transaction).unwrap();
        let after = transaction.commit(catalog.as_ref()).await.unwrap();
        let find = async |cutoff| {
            let others = FileSet::default();
            let found = Expired::find(&before, &after, &others, cutoff).await;
            let found = found.unwrap();
            (found.snapshots, found.manifest_lists.len())
        };
        assert_eq!(find(Utc::now().timestamp_millis()).await, (1, 1));
        // The second one was committed after the cutoff, and queries may still read the first.
        assert_eq!(find(0).await, (1, 0));

        // The first one was that of a tag, which was too old and is gone.
        let first = before.metadata().history()[0].snapshot_id;
        let mut metadata = serde_json::to_value(before.metadata()).unwrap();
        metadata["refs"]["old"] =
            json!({ "snapshot-id": first, "type": "tag", "max-ref-age-ms": 1 });
        let tagged = with_metadata(&before, metadata.to_string());
        let (now, others) = (Utc::now().timestamp_millis(), FileSet::default());
        let found = Expired::find(&tagged, &after, &others, now).await.unwrap();
        assert_eq!((found.snapshots, found.manifest_lists.len()), (1, 0));

        // The metadata of a table that was added can name files of others.
        let current = after.metadata().current_snapshot_id();
        let mut snapshots = before.metadata().snapshots();
        let old = snapshots
            .find(|s| Some(s.snapshot_id()) != current)
            .unwrap();
        let metadata = serde_json::to_string(before.metadata()).unwrap();
        let metadata = metadata.replace(old.manifest_list(), "file:///others/1.avro");
        let before = with_metadata(&before, metadata);
        let found = Expired::find(&before, &after, &others, now).await.unwrap();
        assert_eq!((found.snapshots, found.skipped), (1, 1));
        assert!(found.into_paths().is_empty());
    }

    #[tokio::test]
    async fn age_counts_from_when_a_snapshot_was_replaced() {
        const DAY: i64 = 24 * 60 * 60 * 1000;
        let days = |days: &[i64]| days.iter().map(|day| day * DAY).collect::<Vec<_>>();
        for (snapshots, history, cutoff, expected) in [
            // The one of day 2 was the current one until day 9.
            (&[1, 2, 9][..], &[(1, 1), (2, 2), (9, 9)][..], 5, 2),
            (&[1, 2, 9], &[(1, 1), (2, 2), (9, 9)], 9, 9),
            // Nothing was replaced since then.
            (&[1, 2], &[(1, 1), (2, 2)], 5, 2),
            // Rolled back on day 10, and replaced again after that.
            (&[1, 2, 11], &[(1, 1), (2, 2), (10, 1), (11, 11)], 4, 1),
            // The history was cut, or starts later.
            (&[1, 8, 9], &[(8, 8), (9, 9)], 5, 5),
            // The one that was current at the cutoff is gone already.
            (&[9], &[(2, 2), (9, 9)], 5, 5),
        ] {
            let history = history.iter().map(|(time, id)| (time * DAY, id * DAY));
            let metadata = table(&days(snapshots), &history.collect::<Vec<_>>());
            let found = replaced_before(metadata.metadata(), cutoff * DAY);
            assert_eq!(found, expected * DAY, "{:?} at {}", snapshots, cutoff);
        }
    }

    /// Snapshots 1, 2 and 9, of which the main branch has the second one, and `audit` the others.
    fn with_branch(branch: serde_json::Value) -> TableMetadata {
        let table = table(&[1, 2, 9], &[(2, 2)]);
        let mut metadata = serde_json::to_value(table.metadata()).unwrap();
        // They are in no particular order.
        for snapshot in metadata["snapshots"].as_array_mut().unwrap() {
            if snapshot["snapshot-id"] == 9 {
                snapshot["parent-snapshot-id"] = json!(1);
            }
        }
        metadata["refs"]["audit"] = branch;
        serde_json::from_value(metadata).unwrap()
    }

    #[tokio::test]
    async fn snapshots_replaced_on_a_branch() {
        let metadata = with_branch(json!({ "snapshot-id": 9, "type": "branch" }));
        // The first one was the current one there until 9.
        assert_eq!(replaced_before(&metadata, 5), 1);
        assert_eq!(replaced_before(&metadata, 9), 2);
    }

    #[tokio::test]
    async fn snapshots_can_be_parents_of_each_other() {
        let table = table(&[1, 2], &[(1, 1), (2, 2)]);
        let mut metadata = serde_json::to_value(table.metadata()).unwrap();
        for snapshot in metadata["snapshots"].as_array_mut().unwrap() {
            let other = 3 - snapshot["snapshot-id"].as_i64().unwrap();
            snapshot["parent-snapshot-id"] = json!(other);
        }
        let metadata = serde_json::from_value(metadata).unwrap();
        let error = check_branch_ages(&metadata, 9, None).unwrap_err();
        assert!(error.to_string().contains("branch main"), "{}", error);
    }

    #[tokio::test]
    async fn older_versions_are_not_results_of_a_commit() {
        let directory = tempfile::tempdir().unwrap();
        let (catalog, first) = new_table(directory.path()).await;
        tokio::time::sleep(Duration::from_millis(5)).await;
        append(catalog.as_ref(), first.identifier(), "1").await;
        let second = catalog.load_table(first.identifier()).await.unwrap();
        check_later(first.metadata(), second.metadata()).unwrap();
        check_later(second.metadata(), first.metadata()).unwrap_err();
    }

    #[tokio::test]
    async fn branches_with_an_own_age() {
        const DAY: i64 = 24 * 60 * 60 * 1000;
        let now = Utc::now().timestamp_millis();
        // The main branch got its snapshots 50 and 40 days ago. `audit` started from the first one,
        // and got others the given numbers of days ago.
        let check = |audit: &[i64], settings: serde_json::Value, retain_last| {
            let mut ids = vec![now - 50 * DAY, now - 40 * DAY];
            ids.extend(audit.iter().map(|days| now - days * DAY));
            let table = table(&ids, &[(ids[0], ids[0]), (ids[1], ids[1])]);
            let mut metadata = serde_json::to_value(table.metadata()).unwrap();
            for snapshot in metadata["snapshots"].as_array_mut().unwrap() {
                let id = snapshot["snapshot-id"].as_i64().unwrap();
                let i = ids.iter().position(|other| *other == id).unwrap();
                match i {
                    0 => continue,
                    1 | 2 => snapshot["parent-snapshot-id"] = json!(ids[0]),
                    _ => snapshot["parent-snapshot-id"] = json!(ids[i - 1]),
                }
            }
            metadata["refs"]["audit"] = json!({ "snapshot-id": ids.last(), "type": "branch" });
            let branch = metadata["refs"]["audit"].as_object_mut().unwrap();
            branch.extend(settings.as_object().unwrap().clone());
            let metadata = serde_json::from_value(metadata).unwrap();
            check_branch_ages(&metadata, now - 7 * DAY, retain_last)
        };
        let age = |days: i64| json!({ "max-snapshot-age-ms": days * DAY });

        // The one of 35 days ago was replaced 3 days ago.
        check(&[35, 3], json!({}), None).unwrap();
        check(&[35, 3], age(36), None).unwrap();
        let error = check(&[35, 3], age(30), None).unwrap_err();
        assert!(error.to_string().contains("branch audit"), "{}", error);
        // It stays because of the number of snapshots to keep.
        check(&[35, 3], age(30), Some(2)).unwrap();
        let mut settings = age(30);
        settings["min-snapshots-to-keep"] = json!(2);
        check(&[35, 3], settings, None).unwrap();

        // It was replaced before the retention, however old the current one of the main branch is.
        check(&[35, 10], age(30), None).unwrap();
        check(&[35, 10], age(7), None).unwrap();
        check(&[35, 10], age(1), None).unwrap();
    }
}
