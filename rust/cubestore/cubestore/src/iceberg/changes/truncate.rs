//! `TRUNCATE` removes all rows of a table. Earlier snapshots keep them.

use crate::iceberg::commit::{
    commit, current_manifests, partition_summary_limit, read_manifests, schema_of_spec,
    CommitError, NewSnapshot, Result, SnapshotChange, SnapshotWriter, TOTALS,
};
use crate::CubeError;
use async_trait::async_trait;
use futures::TryStreamExt;
use iceberg::spec::{
    FormatVersion, ManifestFile, Operation, SnapshotSummaryCollector, TableMetadata,
    TableMetadataRef,
};
use iceberg::table::Table;
use iceberg::{Catalog, Error, ErrorKind};
use sqlparser::ast::{ObjectName, Truncate};
use std::collections::{BTreeMap, HashMap};

const PARTITION_PREFIX: &str = "partitions.";

/// The table of a statement, and whether it may be missing.
pub fn truncated_table(truncate: &Truncate) -> std::result::Result<(&ObjectName, bool), CubeError> {
    let has_options = truncate.partitions.is_some()
        || truncate.identity.is_some()
        || truncate.cascade.is_some()
        || truncate.on_cluster.is_some();
    match truncate.table_names.as_slice() {
        [table] if !has_options && !table.only && !table.has_asterisk => {
            Ok((&table.name, truncate.if_exists))
        }
        _ => Err(CubeError::user(
            "TRUNCATE takes one table and no options, as in 'TRUNCATE TABLE source.namespace.table'. Use DELETE to remove some of the rows.".to_string(),
        )),
    }
}

/// Removes the rows that the table has when this is committed, also those that others have added
/// since `table` was read.
pub async fn truncate_table(catalog: &dyn Catalog, table: &Table) -> Result<Table> {
    if table.encryption_manager().is_some() {
        return Err(CommitError::Failed(Error::new(
            ErrorKind::FeatureUnsupported,
            "Rows of encrypted tables can't be changed",
        )));
    }
    let change = RemoveAllFiles {
        found: table.metadata_ref(),
        format_version: None,
        emptied: HashMap::new(),
    };
    commit(catalog, table, change).await
}

struct RemoveAllFiles {
    /// The table that the statement found.
    found: TableMetadataRef,
    /// The one that the manifests in `emptied` have.
    format_version: Option<FormatVersion>,
    /// What earlier attempts wrote for the manifests of the table, by their paths. Then only those
    /// that others have added since are read again.
    emptied: HashMap<String, EmptiedManifest>,
}

struct EmptiedManifest {
    replacement: ManifestFile,
    /// The summary of the files that were in it, with all partitions.
    changes: HashMap<String, String>,
}

#[async_trait]
impl SnapshotChange for RemoveAllFiles {
    async fn apply(
        &mut self,
        table: &Table,
        writer: &mut SnapshotWriter,
    ) -> Result<Option<NewSnapshot>> {
        let metadata = table.metadata();
        if metadata.uuid() != self.found.uuid() {
            return Err(CommitError::Conflict(
                "the table was replaced by another one with the same name".to_string(),
            ));
        }
        let mut current = current_manifests(table).await?;
        current.retain(|m| m.has_added_files() || m.has_existing_files());
        if current.is_empty() {
            return Ok(None);
        }
        if self.format_version != Some(metadata.format_version()) {
            self.format_version = Some(metadata.format_version());
            self.emptied.clear();
        }
        let mut to_read = current.clone();
        to_read.retain(|m| !self.emptied.contains_key(&m.manifest_path));
        let mut read = read_manifests(table, to_read);
        while let Some((file, manifest)) = read.try_next().await? {
            // Values in the manifest are of the types that its own schema has.
            let (schema, spec) = (
                manifest.metadata().schema().clone(),
                manifest.metadata().partition_spec().clone(),
            );
            let spec_in_table = metadata
                .partition_spec_by_id(file.partition_spec_id)
                .ok_or_else(|| Error::new(ErrorKind::DataInvalid, "Unknown partition spec"))?;
            let summary_schema = schema_of_spec(metadata, spec_in_table);
            let mut summary = SnapshotSummaryCollector::default();
            summary.set_partition_summary_limit(u64::MAX);
            // The snapshot lists what it removes, so that its files are found when it expires.
            let mut removed = writer.manifest(table, file.content, schema, spec)?;
            for entry in manifest.entries().iter().filter(|e| e.is_alive()) {
                summary.remove_file(
                    entry.data_file(),
                    summary_schema.clone(),
                    spec_in_table.clone(),
                );
                removed.add_delete_entry(entry.as_ref().clone())?;
            }
            let emptied = EmptiedManifest {
                replacement: removed.write_manifest_file().await?,
                changes: summary.build(),
            };
            self.emptied.insert(file.manifest_path, emptied);
        }
        let emptied = current.iter().map(|m| &self.emptied[&m.manifest_path]);
        let emptied = emptied.collect::<Vec<_>>();
        let mut changes = sum_changes(metadata, emptied.iter().map(|m| &m.changes));
        // Known now, even if the snapshot before didn't tell them.
        for (total, _, _) in TOTALS {
            changes.insert(total.to_string(), "0".to_string());
        }
        Ok(Some(NewSnapshot {
            operation: Operation::Delete,
            changes,
            manifests: emptied.iter().map(|m| m.replacement.clone()).collect(),
        }))
    }
}

/// The library can't add up summaries with partitions.
fn sum_changes<'a>(
    metadata: &TableMetadata,
    summaries: impl Iterator<Item = &'a HashMap<String, String>>,
) -> HashMap<String, String> {
    type Counts<'a> = BTreeMap<&'a str, u64>;
    fn add<'a>(counts: &mut Counts<'a>, name: &'a str, value: &str) {
        *counts.entry(name).or_default() += value.parse::<u64>().unwrap_or(0);
    }
    let mut totals = Counts::new();
    let mut partitions = BTreeMap::<&str, Counts>::new();
    for (name, value) in summaries.flatten() {
        if name.starts_with(PARTITION_PREFIX) {
            let counts = partitions.entry(name).or_default();
            for (name, value) in value.split(',').filter_map(|count| count.split_once('=')) {
                add(counts, name, value);
            }
        } else {
            add(&mut totals, name, value);
        }
    }
    if !partitions.is_empty() {
        totals.insert("changed-partition-count", partitions.len() as u64);
    }
    let totals = totals
        .into_iter()
        .map(|(name, n)| (name.to_string(), n.to_string()));
    let mut changes = totals.collect::<HashMap<_, _>>();
    if partitions.len() as u64 <= partition_summary_limit(metadata) {
        for (name, counts) in partitions {
            let counts = counts.iter().map(|(name, n)| format!("{}={}", name, n));
            changes.insert(name.to_string(), counts.collect::<Vec<_>>().join(","));
        }
    }
    changes
}
