use crate::iceberg::maintenance::files::{metadata_files, FileSet, Snapshots};
use crate::iceberg::maintenance::options::ExpireOptions;
use crate::iceberg::maintenance::{delete_files, Maintenance, Metrics};
use chrono::Utc;
use iceberg::spec::{SnapshotRef, TableMetadata};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::Result;

impl Maintenance {
    /// Removes old snapshots from the table, then the files that only they needed.
    pub async fn expire_snapshots(&self, options: ExpireOptions) -> Result<Metrics> {
        let before = self.load_table().await?;
        let cutoff = Utc::now()
            .timestamp_millis()
            .saturating_sub(options.retention.as_millis() as i64);
        let older_than = replaced_before(before.metadata(), cutoff);
        let has_old = before
            .metadata()
            .snapshots()
            .any(|snapshot| snapshot.timestamp_ms() < older_than);
        if !has_old {
            return Ok(Expired::default().metrics());
        }
        // Before the commit, because the table shouldn't change if this fails.
        let candidates = self.list_metadata_files(&before).await?;
        let mut others = FileSet::default();
        self.add_files_of_others(&before, candidates, &mut others)
            .await?;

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
        let expired = Expired::find(&before, &after, &others).await?;
        let metrics = expired.metrics();
        delete_files(before.file_io(), expired.into_paths()).await?;
        Ok(metrics)
    }
}

/// The time from which on snapshots are needed to read the table as of `cutoff` or later. The
/// snapshot that was the current one at `cutoff` can be much older, but queries that started then
/// may still read it.
fn replaced_before(metadata: &TableMetadata, cutoff: i64) -> i64 {
    let history = metadata.history().iter();
    history
        .filter(|entry| entry.timestamp_ms() <= cutoff)
        .max_by_key(|entry| entry.timestamp_ms())
        .and_then(|entry| metadata.snapshot_by_id(entry.snapshot_id))
        .map_or(cutoff, |snapshot| snapshot.timestamp_ms().min(cutoff))
}

/// Files that no snapshot needs anymore.
#[derive(Default)]
struct Expired {
    snapshots: usize,
    manifest_lists: Vec<String>,
    manifests: Vec<String>,
    data_files: Vec<String>,
    statistics: Vec<String>,
}

impl Expired {
    /// Compares the table with what it was, except for files that `others` need.
    async fn find(before: &Table, after: &Table, others: &FileSet) -> Result<Self> {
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

        let mut found = Self {
            snapshots: expired.len(),
            ..Self::default()
        };
        let mut take = |paths: &mut Vec<String>, path: &str| {
            // Also keeps the same file from being taken twice.
            if !others.contains(path) && needed.insert(path) {
                paths.push(path.to_string());
            }
        };
        for statistics in before.metadata().statistics_iter() {
            take(&mut found.statistics, &statistics.statistics_path);
        }
        for statistics in before.metadata().partition_statistics_iter() {
            take(&mut found.statistics, &statistics.statistics_path);
        }
        let snapshots = Snapshots::new(before);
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
        Ok(found)
    }

    fn metrics(&self) -> Metrics {
        vec![
            ("expired_snapshots_count", self.snapshots),
            ("deleted_data_files_count", self.data_files.len()),
            ("deleted_manifests_count", self.manifests.len()),
            ("deleted_manifest_lists_count", self.manifest_lists.len()),
            ("deleted_statistics_files_count", self.statistics.len()),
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
