//! Merges small manifests of a table, and puts files of the same partitions next to each other in
//! them. A query then reads fewer manifests to find its files. Data files stay as they are.

use crate::iceberg::commit::{
    commit, current_manifests, read_manifests, CommitError, NewSnapshot, Result, SnapshotChange,
    SnapshotWriter,
};
use crate::iceberg::maintenance::optimize::check_table;
use crate::iceberg::maintenance::{Maintenance, Metrics};
use async_trait::async_trait;
use futures::TryStreamExt;
use iceberg::spec::{
    Literal, ManifestContentType, ManifestEntryRef, ManifestFile, ManifestMetadata, Operation,
    Struct,
};
use iceberg::table::Table;
use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex};

/// The size that a manifest should have, as in other engines.
const TARGET_SIZE: &str = "commit.manifest.target-size-bytes";
const DEFAULT_TARGET_SIZE: u64 = 8 * 1024 * 1024;
/// Manifests whose entries are in memory at the same time, in new manifests of the target size.
const MAX_MERGED: u64 = 8;

impl Maintenance {
    pub async fn optimize_manifests(&self) -> Result<Metrics> {
        let table = self.catalog.load_table(&self.ident).await?;
        check_table(&table)?;
        let done = Arc::new(Mutex::new((0, 0)));
        let manifests = current_manifests(&table).await?;
        let has_empty = manifests.iter().any(|m| !has_live_files(m));
        if has_empty || !groups(manifests, target_size(&table)).is_empty() {
            let merge = MergeManifests {
                merged: Vec::new(),
                done: done.clone(),
            };
            commit(self.catalog.as_ref(), &table, merge).await?;
        }
        let (rewritten, added) = *done.lock().unwrap();
        Ok(vec![
            ("rewritten_manifests_count", rewritten),
            ("added_manifests_count", added),
        ])
    }
}

/// Manifests that were replaced by others with the same files.
struct Merged {
    old: Vec<ManifestFile>,
    new: Vec<ManifestFile>,
}

struct MergeManifests {
    /// What earlier attempts wrote.
    merged: Vec<Merged>,
    /// Counts of old and new manifests.
    done: Arc<Mutex<(usize, usize)>>,
}

#[async_trait]
impl SnapshotChange for MergeManifests {
    async fn apply(
        &mut self,
        table: &Table,
        writer: &mut SnapshotWriter,
    ) -> Result<Option<NewSnapshot>> {
        check_table(table)?;
        let mut manifests = current_manifests(table).await?;
        // Those that only tell which files earlier snapshots removed.
        let all = manifests.len();
        manifests.retain(has_live_files);
        let empty = all - manifests.len();

        // Others may have replaced some of the manifests since the last attempt.
        // Or given ids to their rows, which are not in the new ones then.
        let version = |m: &ManifestFile| (m.manifest_path.clone(), m.first_row_id);
        let versions = manifests.iter().map(version).collect::<HashSet<_>>();
        let is_there = |m: &ManifestFile| versions.contains(&version(m));
        self.merged.retain(|merged| merged.old.iter().all(is_there));
        if self.merged.is_empty() {
            for group in groups(manifests.clone(), target_size(table)) {
                self.merged.extend(merge(table, group, writer).await?);
            }
        }
        if self.merged.is_empty() && empty == 0 {
            *self.done.lock().unwrap() = (0, 0);
            return Ok(None);
        }

        let old = self.merged.iter().flat_map(|m| &m.old);
        let old = old.map(|m| m.manifest_path.as_str());
        let old = old.collect::<HashSet<_>>();
        manifests.retain(|m| !old.contains(m.manifest_path.as_str()));
        let kept = manifests.len();
        manifests.extend(self.merged.iter().flat_map(|m| m.new.iter().cloned()));
        let added = manifests.len() - kept;
        let replaced = old.len() + empty;
        *self.done.lock().unwrap() = (replaced, added);
        let changes = [
            ("manifests-created", added),
            ("manifests-kept", kept),
            ("manifests-replaced", replaced),
        ];
        Ok(Some(NewSnapshot {
            operation: Operation::Replace,
            changes: HashMap::from(changes.map(|(k, v)| (k.to_string(), v.to_string()))),
            manifests,
        }))
    }
}

fn has_live_files(manifest: &ManifestFile) -> bool {
    manifest.has_added_files() || manifest.has_existing_files()
}

fn target_size(table: &Table) -> u64 {
    let size = table.metadata().properties().get(TARGET_SIZE);
    let size = size.and_then(|size| size.parse().ok());
    size.filter(|size| *size > 0).unwrap_or(DEFAULT_TARGET_SIZE)
}

/// New manifests that a number of bytes in old ones needs.
fn needed(size: u64, target_size: u64) -> usize {
    size.div_ceil(target_size).max(1) as usize
}

/// Finds manifests that fit into fewer ones. Those of a group can be read at the same time.
fn groups(manifests: Vec<ManifestFile>, target_size: u64) -> Vec<Vec<ManifestFile>> {
    let length = |m: &ManifestFile| m.manifest_length.max(0) as u64;
    let mut by_spec = BTreeMap::<(bool, i32), Vec<ManifestFile>>::new();
    for manifest in manifests {
        if has_live_files(&manifest) && length(&manifest) < target_size {
            let is_data = manifest.content == ManifestContentType::Data;
            let key = (is_data, manifest.partition_spec_id);
            by_spec.entry(key).or_default().push(manifest);
        }
    }
    let mut groups = Vec::new();
    for mut manifests in by_spec.into_values() {
        // Files that were added at about the same time are often of the same partitions.
        manifests.sort_by_key(|m| m.min_sequence_number);
        let (mut group, mut size) = (Vec::new(), 0);
        for manifest in manifests {
            if size + length(&manifest) > target_size.saturating_mul(MAX_MERGED) {
                groups.push((std::mem::take(&mut group), size));
                size = 0;
            }
            size += length(&manifest);
            group.push(manifest);
        }
        groups.push((group, size));
    }
    groups.retain(|(group, size)| group.len() > needed(*size, target_size));
    groups.into_iter().map(|(group, _)| group).collect()
}

/// Entries of manifests that have the same schema, as the values in them are of its types.
struct Entries {
    metadata: ManifestMetadata,
    old: Vec<ManifestFile>,
    size: u64,
    entries: Vec<ManifestEntryRef>,
}

async fn merge(
    table: &Table,
    group: Vec<ManifestFile>,
    writer: &mut SnapshotWriter,
) -> Result<Vec<Merged>> {
    let target_size = target_size(table);
    let mut by_schema = BTreeMap::<i32, Entries>::new();
    let mut manifests = read_manifests(table, group);
    while let Some((file, manifest)) = manifests.try_next().await? {
        let (entries, metadata) = manifest.into_parts();
        let schema_id = metadata.schema().schema_id();
        let merged = by_schema.entry(schema_id).or_insert_with(|| Entries {
            metadata,
            old: Vec::new(),
            size: 0,
            entries: Vec::new(),
        });
        merged.size += file.manifest_length.max(0) as u64;
        merged.old.push(file);
        let live = entries.into_iter().filter(|e| e.is_alive());
        merged.entries.extend(live);
    }

    let mut result = Vec::new();
    for mut merged in by_schema.into_values() {
        let count = needed(merged.size, target_size);
        if merged.old.len() <= count || merged.entries.is_empty() {
            continue;
        }
        merged.entries.sort_by(|a, b| {
            let by_partition =
                compare_partitions(a.data_file().partition(), b.data_file().partition());
            by_partition.then_with(|| a.sequence_number().cmp(&b.sequence_number()))
        });
        let entries_per_file = merged.entries.len().div_ceil(count);
        let mut new = Vec::with_capacity(count);
        for entries in merged.entries.chunks(entries_per_file) {
            let mut manifest = writer.manifest(
                table,
                *merged.metadata.content(),
                merged.metadata.schema().clone(),
                merged.metadata.partition_spec().clone(),
            )?;
            for entry in entries {
                manifest.add_existing_entry(entry.as_ref().clone())?;
            }
            new.push(manifest.write_manifest_file().await?);
        }
        result.push(Merged {
            old: merged.old,
            new,
        });
    }
    Ok(result)
}

/// Orders partitions by their values, nulls first.
fn compare_partitions(a: &Struct, b: &Struct) -> Ordering {
    let values = a.iter().zip(b.iter());
    let compared = values.map(|values| match values {
        (Some(Literal::Primitive(a)), Some(Literal::Primitive(b))) => {
            a.partial_cmp(b).unwrap_or(Ordering::Equal)
        }
        (a, b) => a.is_some().cmp(&b.is_some()),
    });
    compared.fold(Ordering::Equal, Ordering::then)
}

#[cfg(test)]
mod tests {
    use super::*;

    const TARGET_SIZE: u64 = 100;

    fn manifest(sequence_number: i64, size: i64) -> ManifestFile {
        ManifestFile {
            manifest_path: sequence_number.to_string(),
            manifest_length: size,
            partition_spec_id: 0,
            content: ManifestContentType::Data,
            sequence_number,
            min_sequence_number: sequence_number,
            added_snapshot_id: 1,
            added_files_count: Some(1),
            existing_files_count: Some(0),
            deleted_files_count: Some(0),
            added_rows_count: Some(1),
            existing_rows_count: Some(0),
            deleted_rows_count: Some(0),
            partitions: None,
            key_metadata: None,
            first_row_id: None,
        }
    }

    fn numbers(groups: Vec<Vec<ManifestFile>>) -> Vec<Vec<i64>> {
        let numbers = |group: &Vec<ManifestFile>| group.iter().map(|m| m.sequence_number).collect();
        groups.iter().map(numbers).collect()
    }

    #[test]
    fn only_groups_that_get_smaller() {
        for (sizes, expected) in [
            (vec![], vec![]),
            (vec![10], vec![]),
            (vec![10, 10], vec![vec![0, 1]]),
            // They would be two again.
            (vec![60, 60], vec![]),
            (vec![60, 60, 60], vec![vec![0, 1, 2]]),
            (vec![10, 100, 10, 200], vec![vec![0, 2]]),
        ] {
            let manifests = sizes.iter().enumerate();
            let manifests = manifests.map(|(i, size)| manifest(i as i64, *size));
            // In the order of their age, not that of the list.
            let manifests = manifests.rev().collect();
            assert_eq!(
                numbers(groups(manifests, TARGET_SIZE)),
                expected,
                "{:?}",
                sizes
            );
        }
    }

    #[test]
    fn groups_have_one_kind_of_manifests() {
        let deletes = |n| ManifestFile {
            content: ManifestContentType::Deletes,
            ..manifest(n, 1)
        };
        let other_spec = |n| ManifestFile {
            partition_spec_id: 1,
            ..manifest(n, 1)
        };
        let empty = |n| ManifestFile {
            added_files_count: Some(0),
            deleted_files_count: Some(1),
            ..manifest(n, 1)
        };
        let manifests = vec![
            manifest(1, 1),
            deletes(2),
            other_spec(3),
            empty(4),
            manifest(5, 1),
            deletes(6),
            other_spec(7),
        ];
        let found = numbers(groups(manifests, TARGET_SIZE));
        assert_eq!(found, [vec![2, 6], vec![1, 5], vec![3, 7]]);
    }

    #[test]
    fn groups_fit_in_memory() {
        let manifests = (0..100).map(|n| manifest(n, 20)).collect();
        let groups = groups(manifests, TARGET_SIZE);
        let sizes = groups.iter().map(|group| group.len()).collect::<Vec<_>>();
        assert_eq!(sizes, [40, 40, 20]);
    }

    #[test]
    fn order_of_partitions() {
        let partition = |values: [Option<i64>; 2]| {
            Struct::from_iter(values.map(|value| value.map(Literal::long)))
        };
        let ordered = [
            [None, Some(5)],
            [Some(-1), Some(9)],
            [Some(2), None],
            [Some(2), Some(1)],
            [Some(10), Some(0)],
        ];
        for (i, a) in ordered.iter().enumerate() {
            for (j, b) in ordered.iter().enumerate() {
                let compared = compare_partitions(&partition(*a), &partition(*b));
                assert_eq!(compared, i.cmp(&j), "{:?} {:?}", a, b);
            }
        }
    }
}
