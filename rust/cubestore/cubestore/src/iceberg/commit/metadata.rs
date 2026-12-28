//! Commits that change what the metadata of a table says about it, and none of its files.

use super::{CommitError, Retries};
use crate::iceberg::metastore_catalog::is_metastore_error;
use crate::CubeError;
use iceberg::spec::{PartitionSpec, SchemaRef, TableMetadata, TableMetadataRef, TableProperties};
use iceberg::table::Table;
use iceberg::{Catalog, ErrorKind, TableCommit, TableRequirement, TableUpdate};
use std::time::{Duration, Instant};

pub struct MetadataChange {
    pub updates: Vec<TableUpdate>,
    /// What the change relies on, apart from the table still being the same one.
    pub requirements: Vec<TableRequirement>,
}

/// Commits what `change` makes of the table, again if others commit at the same time. With nothing
/// from `change` the table stays as it is.
pub async fn commit_metadata(
    catalog: &dyn Catalog,
    mut table: Table,
    change: impl Fn(&TableMetadata) -> Result<Option<MetadataChange>, CubeError>,
) -> Result<Table, CubeError> {
    let ident = table.identifier().clone();
    // With properties that make no sense, this may be the change that corrects them.
    let retries = Retries::new(table.metadata()).unwrap_or_else(|_| Retries::with_defaults());
    let mut attempt = 0;
    let mut sent: Option<Sent> = None;
    loop {
        // An earlier request can have been carried out after it was looked for.
        if sent
            .as_ref()
            .is_some_and(|sent| sent.is_made(table.metadata()))
        {
            return Ok(table);
        }
        let base = table.metadata_ref();
        let Some(MetadataChange {
            updates,
            mut requirements,
        }) = change(&base)?
        else {
            return Ok(table);
        };
        let changed = apply(&base, &updates)
            .map_err(|e| CubeError::user(format!("The iceberg table can't be changed: {}", e)))?;
        requirements.insert(0, TableRequirement::UuidMatch { uuid: base.uuid() });
        let commit = TableCommit::builder()
            .ident(ident.clone())
            .updates(updates.clone())
            .requirements(requirements)
            .build();
        let request = sent.insert(Sent {
            updates,
            base,
            changed,
        });
        let error = match catalog.update_table(commit).await {
            Ok(table) => return Ok(table),
            Err(e) => e,
        };
        // Catalogs refuse a commit with `PreconditionFailed` before they send it.
        if error.kind() == ErrorKind::PreconditionFailed {
            return Err(commit_error(CommitError::Failed(error)));
        }
        if is_metastore_error(&error) {
            return Err(commit_error(CommitError::Unknown(error)));
        }
        // A conflict can come from a repeated request after the first one was committed.
        let now = match catalog.load_table(&ident).await {
            Ok(now) => now,
            Err(_) => return Err(commit_error(CommitError::Unknown(error))),
        };
        if request.is_made(now.metadata()) {
            return Ok(now);
        }
        let is_conflict = error.kind() == ErrorKind::CatalogCommitConflicts;
        if !is_conflict && !error.retryable() {
            return Err(commit_error(CommitError::Unknown(error)));
        }
        if request.base.uuid() != now.metadata().uuid() {
            let reason = "the table was replaced by another one with the same name";
            return Err(commit_error(CommitError::Conflict(reason.to_string())));
        }
        let Some(delay) = retries.delay(attempt) else {
            return Err(commit_error(if is_conflict {
                CommitError::Conflict("too many other commits".to_string())
            } else {
                CommitError::Failed(error)
            }));
        };
        attempt += 1;
        tokio::time::sleep(delay).await;
        let loaded = catalog.load_table(&ident).await;
        table = loaded.map_err(|e| commit_error(CommitError::Failed(e)))?;
    }
}

fn commit_error(error: CommitError) -> CubeError {
    CubeError::user(error.to_string())
}

fn apply(base: &TableMetadata, updates: &[TableUpdate]) -> iceberg::Result<TableMetadata> {
    let mut builder = base.clone().into_builder(None);
    for update in updates {
        builder = update.clone().apply(builder)?;
    }
    Ok(builder.build()?.metadata)
}

/// A change that was sent to the catalog.
struct Sent {
    updates: Vec<TableUpdate>,
    base: TableMetadataRef,
    /// What the change makes of `base`.
    changed: TableMetadata,
}

impl Sent {
    /// Whether the table has the change, which others may have added to since.
    fn is_made(&self, now: &TableMetadata) -> bool {
        let (base, changed) = (&self.base, &self.changed);
        base.uuid() == now.uuid()
            && self.updates.iter().all(|update| match update {
                TableUpdate::AddSchema { .. } | TableUpdate::SetCurrentSchema { .. } => {
                    let expected = changed.current_schema();
                    let is_expected = |schema: &SchemaRef| {
                        schema.as_struct() == expected.as_struct()
                            && schema
                                .identifier_field_ids()
                                .all(|id| expected.identifier_field_ids().any(|other| id == other))
                    };
                    is_expected(now.current_schema())
                        || !base.schemas_iter().any(is_expected)
                            && now.schemas_iter().any(is_expected)
                }
                TableUpdate::AddSpec { .. } | TableUpdate::SetDefaultSpec { .. } => {
                    let expected = changed.default_partition_spec();
                    let is_expected = |spec: &PartitionSpec| spec.fields() == expected.fields();
                    is_expected(now.default_partition_spec())
                        || !base.partition_specs_iter().any(|s| is_expected(s))
                            && now.partition_specs_iter().any(|s| is_expected(s))
                }
                TableUpdate::SetProperties { updates } => updates
                    .iter()
                    .all(|(name, value)| now.properties().get(name) == Some(value)),
                TableUpdate::RemoveProperties { removals } => removals
                    .iter()
                    .all(|name| !now.properties().contains_key(name)),
                TableUpdate::UpgradeFormatVersion { format_version } => {
                    now.format_version() >= *format_version
                }
                _ => false,
            })
    }
}

impl Retries {
    pub fn with_defaults() -> Self {
        let total = TableProperties::PROPERTY_COMMIT_TOTAL_RETRY_TIME_MS_DEFAULT;
        Self {
            max_retries: TableProperties::PROPERTY_COMMIT_NUM_RETRIES_DEFAULT,
            min_wait: Duration::from_millis(
                TableProperties::PROPERTY_COMMIT_MIN_RETRY_WAIT_MS_DEFAULT,
            ),
            max_wait: Duration::from_millis(
                TableProperties::PROPERTY_COMMIT_MAX_RETRY_WAIT_MS_DEFAULT,
            ),
            deadline: Instant::now() + Duration::from_millis(total),
        }
    }
}
