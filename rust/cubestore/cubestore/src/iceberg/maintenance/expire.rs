use crate::iceberg::maintenance::files::{metadata_files, FileSet, Snapshots};
use crate::iceberg::maintenance::options::ExpireOptions;
use crate::iceberg::maintenance::{cutoff, delete_files, files_are_left, Maintenance, Metrics};
use iceberg::spec::{SnapshotRef, TableMetadata};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::Result;

impl Maintenance {
    /// Removes old snapshots from the table, then the files that only they needed.
    pub async fn expire_snapshots(&self, options: ExpireOptions) -> Result<Metrics> {
        let before = self.load_table().await?;
        let cutoff = cutoff(options.retention);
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
        let expired = Expired::find(&before, &after, &others)
            .await
            .map_err(files_are_left)?;
        let metrics = expired.metrics();
        delete_files(before.file_io(), expired.into_paths()).await?;
        Ok(metrics)
    }
}

/// The time from which on snapshots are needed to read the table as of `cutoff` or later. Those
/// that were the current one since then can be much older, also because the table was rolled back,
/// but queries that started then may still read them.
fn replaced_before(metadata: &TableMetadata, cutoff: i64) -> i64 {
    let history = metadata.history().iter();
    let (before, since): (Vec<_>, Vec<_>) =
        history.partition(|entry| entry.timestamp_ms() <= cutoff);
    let at_cutoff = before.into_iter().max_by_key(|entry| entry.timestamp_ms());
    since
        .into_iter()
        .chain(at_cutoff)
        .filter_map(|entry| metadata.snapshot_by_id(entry.snapshot_id))
        .map(|snapshot| snapshot.timestamp_ms())
        .fold(cutoff, i64::min)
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// A table with snapshots that were committed at the given times, which are their ids too.
    /// `history` has when each one became the current one.
    fn table(snapshots: &[i64], history: &[(i64, i64)]) -> TableMetadata {
        let current = history.last().unwrap();
        let metadata = json!({
            "format-version": 2,
            "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
            "location": "s3://bucket/t",
            "last-sequence-number": snapshots.len(),
            "last-updated-ms": current.0,
            "last-column-id": 1,
            "current-schema-id": 0,
            "schemas": [{
                "type": "struct",
                "schema-id": 0,
                "fields": [{ "id": 1, "name": "a", "required": false, "type": "long" }]
            }],
            "default-spec-id": 0,
            "partition-specs": [{ "spec-id": 0, "fields": [] }],
            "last-partition-id": 999,
            "default-sort-order-id": 0,
            "sort-orders": [{ "order-id": 0, "fields": [] }],
            "current-snapshot-id": current.1,
            "snapshots": snapshots.iter().enumerate().map(|(i, time)| json!({
                "snapshot-id": time,
                "sequence-number": i + 1,
                "timestamp-ms": time,
                "manifest-list": format!("s3://bucket/t/metadata/{}.avro", time),
                "summary": { "operation": "append" },
                "schema-id": 0
            })).collect::<Vec<_>>(),
            "snapshot-log": history.iter().map(|(time, id)| json!({
                "timestamp-ms": time,
                "snapshot-id": id
            })).collect::<Vec<_>>(),
        });
        serde_json::from_value(metadata).unwrap()
    }

    #[test]
    fn age_counts_from_when_a_snapshot_was_replaced() {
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
            let found = replaced_before(&metadata, cutoff * DAY);
            assert_eq!(found, expected * DAY, "{:?} at {}", snapshots, cutoff);
        }
    }
}
