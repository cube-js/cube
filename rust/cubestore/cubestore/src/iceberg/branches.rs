//! Branches and tags of Iceberg tables: statements that create, move and remove them, and the table
//! as a branch has it, which writes to the branch start from.

use crate::iceberg::commit::{
    conflict, descends_from, head_of, other_branches, outdated, CommitError, Result, Retries,
    SnapshotWriter,
};
use crate::iceberg::maintenance::parse_duration;
use crate::iceberg::metastore_catalog::is_metastore_error;
use crate::sql::branches::{ReferenceKind, ReferenceSource, ReferenceStatement};
use iceberg::spec::{
    FormatVersion, Operation, SnapshotReference, SnapshotRetention, TableMetadata, MAIN_BRANCH,
};
use iceberg::table::Table;
use iceberg::{
    Catalog, Error, ErrorKind, Runtime, TableCommit, TableIdent, TableRequirement, TableUpdate,
};
use sqlparser::ast::{Ident, Value};
use std::collections::{BTreeMap, HashMap, HashSet};

/// The table with the latest snapshot of a branch as the current one. It has the columns that the
/// table has now, as all writes do. Only commits to the same branch can be made from it.
pub fn on_branch(table: &Table, branch: &str, runtime: Runtime) -> iceberg::Result<Table> {
    let metadata = table.metadata();
    let ident = table.identifier();
    if branch == MAIN_BRANCH {
        return Ok(table.clone());
    }
    let snapshot_id = match reference(metadata, branch) {
        Some(found) if found.is_branch() => found.snapshot_id,
        Some(_) => {
            return Err(refused(format!(
                "'{branch}' is a tag of iceberg table '{ident}'. The rows of a tag can't be changed"
            )))
        }
        None => {
            return Err(refused(format!(
                "Iceberg table '{ident}' has no branch '{branch}'"
            )))
        }
    };
    if table.encryption_manager().is_some() {
        return Err(refused(format!(
            "Iceberg table '{ident}' is encrypted, so its branches can't be changed"
        )));
    }
    let main = SnapshotReference::new(snapshot_id, SnapshotRetention::branch(None, None, None));
    let metadata = metadata.clone().into_builder(None);
    let metadata = metadata.set_ref(MAIN_BRANCH, main)?.build()?.metadata;
    let view = Table::builder()
        .identifier(ident.clone())
        .file_io(table.file_io().clone())
        .metadata(metadata)
        .runtime(runtime);
    match table.metadata_location() {
        Some(location) => view.metadata_location(location).build(),
        None => view.build(),
    }
}

/// Runs a statement that changes the branches or tags of a table.
pub async fn change_reference(
    catalog: &dyn Catalog,
    ident: &TableIdent,
    statement: &ReferenceStatement,
) -> Result<()> {
    let mut table = catalog.load_table(ident).await?;
    let retries = Retries::new(table.metadata())?;
    let mut sent = Vec::new();
    let mut attempt = 0;
    loop {
        // An earlier request can have been carried out after it was looked for.
        if is_any_made(&sent, table.metadata()) {
            discard_unused(sent, &table).await;
            return Ok(());
        }
        let planned = ReferenceChange::plan(&table, statement);
        let (change, (updates, writer)) = match planned {
            Ok(Some(change)) => {
                let updates = change.updates(&table).await?;
                (change, updates)
            }
            unchanged => {
                discard_unused(sent, &table).await;
                return unchanged.map(|_| ()).map_err(Into::into);
            }
        };
        let commit = TableCommit::builder()
            .ident(ident.clone())
            .updates(updates)
            .requirements(change.requirements(&table)?)
            .build();
        let error = match catalog.update_table(commit).await {
            Ok(table) => {
                discard_unused(sent, &table).await;
                return Ok(());
            }
            Err(e) => e,
        };
        if is_metastore_error(&error) {
            return Err(CommitError::Unknown(error));
        }
        // The answer to a commit that was made can be lost, or be wrong after a retry on the way.
        let now = match catalog.load_table(ident).await {
            Ok(now) => now,
            Err(_) => return Err(CommitError::Unknown(error)),
        };
        let is_outdated = writer
            .as_ref()
            .is_some_and(|w| w.is_outdated(now.metadata()));
        let error = if is_outdated { outdated(error) } else { error };
        sent.push((change, writer));
        if is_any_made(&sent, now.metadata()) {
            discard_unused(sent, &now).await;
            return Ok(());
        }
        let is_refused = error.retryable()
            || matches!(
                error.kind(),
                ErrorKind::CatalogCommitConflicts | ErrorKind::PreconditionFailed
            );
        if !is_refused {
            return Err(CommitError::Unknown(error));
        }
        let Some(delay) = retries.delay(attempt).filter(|_| error.retryable()) else {
            discard_unused(sent, &now).await;
            return match error.kind() {
                ErrorKind::CatalogCommitConflicts => conflict("too many other commits"),
                _ => Err(CommitError::Failed(error)),
            };
        };
        attempt += 1;
        tokio::time::sleep(delay).await;
        table = match catalog.load_table(ident).await {
            Ok(table) => table,
            Err(e) => return Err(CommitError::Unknown(e)),
        };
    }
}

/// A change that was sent to the catalog, with the writer of its snapshot if it has one.
type Sent = (ReferenceChange, Option<SnapshotWriter>);

fn is_any_made(sent: &[Sent], metadata: &TableMetadata) -> bool {
    sent.iter()
        .any(|(change, writer)| change.is_made(metadata, writer.as_ref()))
}

/// Deletes the files of the snapshots that aren't in the table.
async fn discard_unused(sent: Vec<Sent>, table: &Table) {
    for writer in sent.into_iter().filter_map(|(_, writer)| writer) {
        if !writer.is_committed(table.metadata()) {
            writer.discard_except(table, &HashSet::new()).await;
        }
    }
}

/// A change of one branch or tag, as it was planned for one version of a table.
struct ReferenceChange {
    name: String,
    /// The snapshot it has before the change.
    before: Option<i64>,
    after: After,
}

enum After {
    Removed,
    At(SnapshotReference),
    /// At a new snapshot without rows, because the table has none.
    Empty(SnapshotRetention),
}

impl ReferenceChange {
    /// Returns nothing if everything is as the statement wants it.
    fn plan(table: &Table, statement: &ReferenceStatement) -> iceberg::Result<Option<Self>> {
        let metadata = table.metadata();
        let ident = table.identifier();
        let (name, after) = match statement {
            ReferenceStatement::Create {
                kind,
                name,
                or_replace,
                if_not_exists,
                retention,
                from,
            } => {
                if metadata.format_version() < FormatVersion::V2 {
                    return Err(refused(format!(
                        "Iceberg table '{ident}' can't have branches and tags, because it has format version 1. Upgrade it to version 2."
                    )));
                }
                let name = name.value.as_str();
                let found = find(table, *kind, name)?;
                // The main branch is there also before it has a snapshot.
                if found.is_some() || name == MAIN_BRANCH {
                    if *if_not_exists {
                        return Ok(None);
                    }
                    if !or_replace {
                        return Err(refused(format!(
                            "Iceberg table '{ident}' already has the {kind} '{name}'"
                        )));
                    }
                }
                let before = found.as_ref().map(|found| &found.retention);
                let properties = retention;
                let retention = parse_retention(*kind, name, properties, before)?;
                match source(table, from.as_ref())? {
                    Some(snapshot_id) => {
                        let after = SnapshotReference::new(snapshot_id, retention);
                        if found.as_ref() == Some(&after) {
                            return Ok(None);
                        }
                        (name, After::At(after))
                    }
                    None if name == MAIN_BRANCH && !properties.is_empty() => {
                        return Err(refused(format!(
                            "Iceberg table '{ident}' has no snapshot yet, and its main branch can't have properties before"
                        )))
                    }
                    None if name == MAIN_BRANCH => return Ok(None),
                    None if *kind == ReferenceKind::Branch => (name, After::Empty(retention)),
                    None => {
                        return Err(refused(format!(
                            "Iceberg table '{ident}' has no snapshot for a tag yet"
                        )))
                    }
                }
            }
            ReferenceStatement::Drop {
                kind,
                name,
                if_exists,
            } => {
                let name = name.value.as_str();
                if name == MAIN_BRANCH {
                    return Err(refused("The main branch can't be dropped".to_string()));
                }
                if find(table, *kind, name)?.is_none() {
                    return match if_exists {
                        true => Ok(None),
                        false => Err(refused(format!(
                            "Iceberg table '{ident}' has no {kind} '{name}'"
                        ))),
                    };
                }
                (name, After::Removed)
            }
            ReferenceStatement::FastForward { branch, to } => {
                let name = branch.value.as_str();
                let found = find(table, ReferenceKind::Branch, name)?;
                if found.is_none() && name != MAIN_BRANCH {
                    return Err(refused(format!(
                        "Iceberg table '{ident}' has no branch '{name}'"
                    )));
                }
                let before = found.as_ref().map(|found| found.snapshot_id);
                let to_id = source(table, Some(&ReferenceSource::Name(to.clone())))?;
                if to_id == before {
                    return Ok(None);
                }
                let to_id = to_id
                    .filter(|id| descends_from(metadata.snapshot_by_id(*id), before, metadata));
                let Some(to_id) = to_id else {
                    return Err(refused(format!(
                        "The branch '{name}' of iceberg table '{ident}' can't be fast-forwarded to '{}', which doesn't have the latest snapshot of '{name}'",
                        to.value
                    )));
                };
                let retention = found.map(|found| found.retention);
                let retention = retention.unwrap_or(SnapshotRetention::branch(None, None, None));
                let after = SnapshotReference::new(to_id, retention);
                (name, After::At(after))
            }
        };
        Ok(Some(Self {
            name: name.to_string(),
            before: head_of(metadata, name),
            after,
        }))
    }

    /// Returns the updates with the writer of the new snapshot, if there is one.
    async fn updates(
        &self,
        table: &Table,
    ) -> iceberg::Result<(Vec<TableUpdate>, Option<SnapshotWriter>)> {
        let ref_name = self.name.clone();
        let retention = match &self.after {
            After::Removed => return Ok((vec![TableUpdate::RemoveSnapshotRef { ref_name }], None)),
            After::At(reference) => {
                let reference = reference.clone();
                let update = TableUpdate::SetSnapshotRef {
                    ref_name,
                    reference,
                };
                return Ok((vec![update], None));
            }
            After::Empty(retention) => retention,
        };
        let mut writer = SnapshotWriter::new(table, &ref_name);
        let written = writer
            .write_snapshot(table, Operation::Append, HashMap::new(), Vec::new())
            .await?;
        let mut updates = written.updates;
        for update in &mut updates {
            if let TableUpdate::SetSnapshotRef { reference, .. } = update {
                reference.retention = retention.clone();
            }
        }
        Ok((updates, Some(writer)))
    }

    fn requirements(&self, table: &Table) -> Result<Vec<TableRequirement>> {
        let metadata = table.metadata();
        let mut requirements = match self.after {
            After::Empty(_) => other_branches(metadata, &self.name)?,
            After::Removed | After::At(_) => Vec::new(),
        };
        requirements.extend([
            TableRequirement::UuidMatch {
                uuid: metadata.uuid(),
            },
            TableRequirement::RefSnapshotIdMatch {
                r#ref: self.name.clone(),
                snapshot_id: self.before,
            },
        ]);
        Ok(requirements)
    }

    fn is_made(&self, metadata: &TableMetadata, writer: Option<&SnapshotWriter>) -> bool {
        let now = reference(metadata, &self.name);
        match &self.after {
            After::Removed => now.is_none(),
            After::At(after) => now.as_ref() == Some(after),
            After::Empty(_) => writer.is_some_and(|writer| writer.is_committed(metadata)),
        }
    }
}

/// All branches and tags of a table by their names.
pub fn references(
    metadata: &TableMetadata,
) -> iceberg::Result<BTreeMap<String, SnapshotReference>> {
    // The library has no other way to list them.
    let mut json = serde_json::to_value(metadata)?;
    let mut references = match json.get_mut("refs") {
        Some(references) => serde_json::from_value(references.take())?,
        None => BTreeMap::new(),
    };
    // Tables of the first format version have only this one, and don't store it.
    if let (true, Some(current)) = (references.is_empty(), metadata.current_snapshot_id()) {
        let main = SnapshotReference::new(current, SnapshotRetention::branch(None, None, None));
        references.insert(MAIN_BRANCH.to_string(), main);
    }
    Ok(references)
}

fn reference(metadata: &TableMetadata, name: &str) -> Option<SnapshotReference> {
    let retention = metadata.retention_for_ref(name)?.clone();
    let snapshot = metadata.snapshot_for_ref(name)?;
    Some(SnapshotReference::new(snapshot.snapshot_id(), retention))
}

/// Finds a branch or tag. Both share their names, so one of the other kind is an error.
fn find(
    table: &Table,
    kind: ReferenceKind,
    name: &str,
) -> iceberg::Result<Option<SnapshotReference>> {
    let found = reference(table.metadata(), name);
    let is_branch = match &found {
        Some(found) => found.is_branch(),
        None if name == MAIN_BRANCH => true,
        None => return Ok(None),
    };
    let other = match (kind, is_branch) {
        (ReferenceKind::Branch, false) => ReferenceKind::Tag,
        (ReferenceKind::Tag, true) => ReferenceKind::Branch,
        _ => return Ok(found),
    };
    Err(refused(format!(
        "'{name}' is a {other} of iceberg table '{}', not a {kind}",
        table.identifier()
    )))
}

/// The snapshot that a statement names, by default that of the main branch. `None` if the main
/// branch has none yet.
fn source(table: &Table, from: Option<&ReferenceSource>) -> iceberg::Result<Option<i64>> {
    let metadata = table.metadata();
    let (found, what) = match from {
        None => return Ok(metadata.current_snapshot_id()),
        Some(ReferenceSource::Name(name)) if name.value == MAIN_BRANCH => {
            return Ok(metadata.current_snapshot_id())
        }
        Some(ReferenceSource::Name(name)) => (
            metadata.snapshot_for_ref(&name.value),
            format!("branch or tag '{}'", name.value),
        ),
        Some(ReferenceSource::Snapshot(id)) => {
            (metadata.snapshot_by_id(*id), format!("snapshot {id}"))
        }
    };
    match found {
        Some(snapshot) => Ok(Some(snapshot.snapshot_id())),
        None => Err(refused(format!(
            "Iceberg table '{}' has no {what}, or it has expired",
            table.identifier()
        ))),
    }
}

/// Reads the properties of a branch or tag. Those that aren't given stay as they were `before`.
fn parse_retention(
    kind: ReferenceKind,
    name: &str,
    properties: &[(Ident, Value)],
    before: Option<&SnapshotRetention>,
) -> iceberg::Result<SnapshotRetention> {
    let (mut kept, mut snapshot_age, mut age) = match before {
        Some(SnapshotRetention::Branch {
            min_snapshots_to_keep,
            max_snapshot_age_ms,
            max_ref_age_ms,
        }) => (
            *min_snapshots_to_keep,
            *max_snapshot_age_ms,
            *max_ref_age_ms,
        ),
        Some(SnapshotRetention::Tag { max_ref_age_ms }) => (None, None, *max_ref_age_ms),
        None => (None, None, None),
    };
    let mut seen = HashSet::new();
    for (property, value) in properties {
        let property = property.value.to_ascii_lowercase();
        if !seen.insert(property.clone()) {
            return Err(refused(format!("'{property}' is set twice")));
        }
        match (property.as_str(), kind) {
            ("max_reference_age", _) if name == MAIN_BRANCH => {
                return Err(refused(
                    "The main branch never expires, so it has no max_reference_age".to_string(),
                ))
            }
            ("max_reference_age", _) => age = Some(parse_age(&property, value)?),
            ("max_snapshot_age", ReferenceKind::Branch) => {
                snapshot_age = Some(parse_age(&property, value)?)
            }
            ("min_snapshots_to_keep", ReferenceKind::Branch) => {
                let count = match value {
                    Value::Number(n, _) => n.parse::<i32>().ok().filter(|n| *n > 0),
                    _ => None,
                };
                let count = count
                    .ok_or_else(|| refused(format!("{property} has to be a number from 1")))?;
                kept = Some(count);
            }
            _ => return Err(refused(format!("A {kind} has no property '{property}'"))),
        }
    }
    Ok(match kind {
        ReferenceKind::Branch => SnapshotRetention::branch(kept, snapshot_age, age),
        ReferenceKind::Tag => SnapshotRetention::Tag {
            max_ref_age_ms: age,
        },
    })
}

fn parse_age(property: &str, value: &Value) -> iceberg::Result<i64> {
    let age = match value {
        Value::SingleQuotedString(text) => parse_duration(text),
        _ => None,
    };
    let millis = age.and_then(|age| i64::try_from(age.as_millis()).ok());
    millis.filter(|millis| *millis > 0).ok_or_else(|| {
        refused(format!(
            "{property} has to be a duration, such as '7d' or '12h'"
        ))
    })
}

fn refused(message: String) -> Error {
    Error::new(ErrorKind::PreconditionFailed, message)
}
