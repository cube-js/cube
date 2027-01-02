use super::metadata::{commit_metadata, MetadataChange};
use super::*;
use crate::iceberg::alter::rename_table;
use crate::iceberg::branches::change_reference;
use crate::iceberg::changes::truncate_table;
use crate::sql::branches::{ReferenceKind, ReferenceStatement};
use crate::CubeError;
use async_trait::async_trait;
use iceberg::expr::Reference;
use iceberg::memory::{MemoryCatalogBuilder, MEMORY_CATALOG_WAREHOUSE};
use iceberg::spec::{
    DataFileBuilder, Datum, Literal, NestedField, PrimitiveType, Schema, Struct, Transform, Type,
    UnboundPartitionField, UnboundPartitionSpec,
};
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::{CatalogBuilder, Namespace, NamespaceIdent, TableCreation, TableIdent};
use pretty_assertions::assert_eq;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;

/// What happens to a commit on its way to the catalog.
#[derive(Debug)]
enum Trouble {
    /// Somebody else commits a file just before.
    Append(&'static str),
    /// Somebody else commits a file to the branch `audit` just before.
    AppendToBranch(&'static str),
    /// Somebody else creates the branch `audit` and commits a file to it just before.
    AppendToNewBranch(&'static str),
    /// The catalog commits and the answer is lost.
    LostAnswer,
    /// The answer is lost, and the request is repeated on the way.
    LateConflict,
    /// As before, and then the catalog can't be reached.
    LateConflictAndDown,
    /// The request is lost.
    LostRequest,
    /// Another commit came first.
    Conflict,
    /// The answer is an error, and the catalog commits after the table was looked at once more.
    LateCommit,
    /// The catalog refuses the commit before it is sent.
    Refused,
}

#[derive(Debug)]
pub struct TestCatalog {
    inner: Arc<dyn Catalog>,
    troubles: Mutex<Vec<Trouble>>,
    is_down: AtomicBool,
    late: Mutex<Option<TableCommit>>,
    /// The manifest list of a refused commit.
    refused: Mutex<Option<String>>,
    /// How often a rename was tried.
    renames: AtomicUsize,
}

impl TestCatalog {
    pub async fn new() -> Self {
        let warehouse = "memory:/lake".to_string();
        let catalog = MemoryCatalogBuilder::default().load(
            "lake",
            HashMap::from([(MEMORY_CATALOG_WAREHOUSE.to_string(), warehouse)]),
        );
        let inner: Arc<dyn Catalog> = Arc::new(catalog.await.unwrap());
        inner
            .create_namespace(ident().namespace(), HashMap::new())
            .await
            .unwrap();
        Self {
            inner,
            troubles: Mutex::new(Vec::new()),
            is_down: AtomicBool::new(false),
            late: Mutex::new(None),
            refused: Mutex::new(None),
            renames: AtomicUsize::new(0),
        }
    }

    fn make_trouble(&self, troubles: impl IntoIterator<Item = Trouble>) {
        self.troubles.lock().unwrap().extend(troubles);
    }

    /// Creates `t(id, part)`, partitioned by `part`.
    pub async fn create(&self, format_version: FormatVersion) -> Table {
        let long = || Type::Primitive(PrimitiveType::Long);
        let schema = Schema::builder()
            .with_fields([
                Arc::new(NestedField::optional(1, "id", long())),
                Arc::new(NestedField::optional(2, "part", long())),
            ])
            .build()
            .unwrap();
        let field = UnboundPartitionField::builder()
            .source_ids(vec![2])
            .name("part".to_string())
            .transform(Transform::Identity)
            .build()
            .unwrap();
        let spec = UnboundPartitionSpec::builder()
            .add_partition_field(field)
            .unwrap()
            .build();
        let properties = [("commit.retry.min-wait-ms", "1")];
        let properties = properties.map(|(k, v)| (k.to_string(), v.to_string()));
        let creation = TableCreation::builder()
            .name(ident().name().to_string())
            .schema(schema)
            .partition_spec(spec)
            .format_version(format_version)
            .properties(HashMap::from(properties))
            .build();
        self.inner
            .create_table(ident().namespace(), creation)
            .await
            .unwrap()
    }

    async fn table(&self) -> Table {
        self.inner.load_table(&ident()).await.unwrap()
    }

    /// Adds data files to the newest snapshot, as other writers do.
    pub async fn append(&self, files: impl IntoIterator<Item = DataFile>) -> Table {
        let change = TableChange::new(self.table().await, Operation::Append);
        let change = change.add_data_files(files);
        change.commit(self.inner.as_ref()).await.unwrap()
    }

    async fn upgrade(&self, table: &Table) -> Table {
        let transaction = Transaction::new(table);
        let upgrade = transaction
            .upgrade_table_version()
            .set_format_version(FormatVersion::V3);
        let transaction = upgrade.apply(transaction).unwrap();
        transaction.commit(self.inner.as_ref()).await.unwrap()
    }

    async fn delete(&self, deletes: DataFile, from: &DataFile) -> Table {
        delete(self.table().await, deletes, from)
            .commit(self)
            .await
            .unwrap()
    }
}

#[async_trait]
impl Catalog for TestCatalog {
    async fn load_table(&self, table: &TableIdent) -> iceberg::Result<Table> {
        if self.is_down.load(Ordering::Relaxed) {
            return Err(Error::new(ErrorKind::Unexpected, "connection refused"));
        }
        let loaded = self.inner.load_table(table).await;
        let late = self.late.lock().unwrap().take();
        if let Some(commit) = late {
            self.inner.update_table(commit).await?;
        }
        loaded
    }

    async fn update_table(&self, commit: TableCommit) -> iceberg::Result<Table> {
        let trouble = self.troubles.lock().unwrap().pop();
        let lost = Error::new(ErrorKind::Unexpected, "connection reset");
        match trouble {
            None => self.inner.update_table(commit).await,
            Some(Trouble::Append(path)) => {
                self.append([data(path, 0)]).await;
                self.inner.update_table(commit).await
            }
            Some(trouble @ (Trouble::AppendToBranch(path) | Trouble::AppendToNewBranch(path))) => {
                if matches!(trouble, Trouble::AppendToNewBranch(_)) {
                    match self.table().await.metadata().current_snapshot() {
                        Some(_) => drop(create_branch(self).await),
                        None => change_reference(self.inner.as_ref(), &ident(), &create("audit"))
                            .await
                            .unwrap(),
                    }
                }
                TableChange::new(of_branch(&self.table().await), Operation::Append)
                    .on_branch("audit")
                    .add_data_files([data(path, 0)])
                    .commit(self.inner.as_ref())
                    .await
                    .unwrap();
                self.inner.update_table(commit).await
            }
            Some(Trouble::LostAnswer) => {
                self.inner.update_table(commit).await?;
                Err(lost)
            }
            Some(trouble @ (Trouble::LateConflict | Trouble::LateConflictAndDown)) => {
                self.inner.update_table(commit).await?;
                let is_down = matches!(trouble, Trouble::LateConflictAndDown);
                self.is_down.store(is_down, Ordering::Relaxed);
                let conflict = Error::new(ErrorKind::CatalogCommitConflicts, "conflict");
                Err(conflict.with_retryable(true))
            }
            Some(Trouble::LostRequest) => Err(lost),
            Some(Trouble::LateCommit) => {
                *self.late.lock().unwrap() = Some(commit);
                Err(lost.with_retryable(true))
            }
            Some(trouble @ (Trouble::Refused | Trouble::Conflict)) => {
                let change = commit.apply(self.table().await)?;
                let snapshot = change.metadata().current_snapshot().unwrap();
                *self.refused.lock().unwrap() = Some(snapshot.manifest_list().to_string());
                Err(match trouble {
                    Trouble::Conflict => {
                        let conflict = Error::new(ErrorKind::CatalogCommitConflicts, "conflict");
                        conflict.with_retryable(true)
                    }
                    _ => Error::new(ErrorKind::PreconditionFailed, "refused"),
                })
            }
        }
    }

    async fn list_namespaces(
        &self,
        _: Option<&NamespaceIdent>,
    ) -> iceberg::Result<Vec<NamespaceIdent>> {
        unimplemented!()
    }

    async fn create_namespace(
        &self,
        _: &NamespaceIdent,
        _: HashMap<String, String>,
    ) -> iceberg::Result<Namespace> {
        unimplemented!()
    }

    async fn get_namespace(&self, _: &NamespaceIdent) -> iceberg::Result<Namespace> {
        unimplemented!()
    }

    async fn namespace_exists(&self, _: &NamespaceIdent) -> iceberg::Result<bool> {
        unimplemented!()
    }

    async fn update_namespace(
        &self,
        _: &NamespaceIdent,
        _: HashMap<String, String>,
    ) -> iceberg::Result<()> {
        unimplemented!()
    }

    async fn drop_namespace(&self, _: &NamespaceIdent) -> iceberg::Result<()> {
        unimplemented!()
    }

    async fn list_tables(&self, _: &NamespaceIdent) -> iceberg::Result<Vec<TableIdent>> {
        unimplemented!()
    }

    async fn create_table(&self, _: &NamespaceIdent, _: TableCreation) -> iceberg::Result<Table> {
        unimplemented!()
    }

    async fn drop_table(&self, _: &TableIdent) -> iceberg::Result<()> {
        unimplemented!()
    }

    async fn purge_table(&self, _: &TableIdent) -> iceberg::Result<()> {
        unimplemented!()
    }

    async fn table_exists(&self, table: &TableIdent) -> iceberg::Result<bool> {
        self.inner.table_exists(table).await
    }

    async fn rename_table(&self, _: &TableIdent, _: &TableIdent) -> iceberg::Result<()> {
        self.renames.fetch_add(1, Ordering::Relaxed);
        let conflict = Error::new(ErrorKind::CatalogCommitConflicts, "conflict");
        Err(conflict.with_retryable(true))
    }

    async fn register_table(&self, _: &TableIdent, _: String) -> iceberg::Result<Table> {
        unimplemented!()
    }
}

pub fn ident() -> TableIdent {
    TableIdent::from_strs(["db", "t"]).unwrap()
}

/// A file with 10 rows, whose `id` is from 0 to 9. Only its metadata is there.
fn file(content: DataContentType, path: &str, part: i64) -> DataFileBuilder {
    let mut file = DataFileBuilder::default();
    file.content(content)
        .file_path(path.to_string())
        .file_format(DataFileFormat::Parquet)
        .partition_spec_id(0)
        .partition(Struct::from_iter([Some(Literal::long(part))]))
        .record_count(10)
        .file_size_in_bytes(100);
    file
}

pub fn data(path: &str, part: i64) -> DataFile {
    file(DataContentType::Data, path, part)
        .lower_bounds(HashMap::from([(1, Datum::long(0))]))
        .upper_bounds(HashMap::from([(1, Datum::long(9))]))
        .build()
        .unwrap()
}

/// Deletes rows of all files with paths from `first` to `last`.
fn position_deletes(path: &str, part: i64, first: &str, last: &str) -> DataFile {
    let bound = |path| HashMap::from([(RESERVED_FIELD_ID_DELETE_FILE_PATH, Datum::string(path))]);
    file(DataContentType::PositionDeletes, path, part)
        .lower_bounds(bound(first))
        .upper_bounds(bound(last))
        .build()
        .unwrap()
}

fn equality_deletes(path: &str, part: i64) -> DataFile {
    file(DataContentType::EqualityDeletes, path, part)
        .equality_ids(Some(vec![1]))
        .build()
        .unwrap()
}

pub fn deletion_vector(path: &str, offset: i64, data: &DataFile) -> DataFile {
    let mut file = file(DataContentType::PositionDeletes, path, 0);
    file.file_format(DataFileFormat::Puffin)
        .partition(data.partition().clone())
        .referenced_data_file(Some(data.file_path().to_string()))
        .content_offset(Some(offset))
        .content_size_in_bytes(Some(50));
    file.build().unwrap()
}

fn delete(base: Table, deletes: DataFile, from: &DataFile) -> TableChange {
    TableChange::new(base, Operation::Delete).add_delete_files([deletes], [from.clone()])
}

fn replace(base: Table, old: &DataFile, new: DataFile) -> TableChange {
    TableChange::new(base, Operation::Replace)
        .remove_data_files([old.clone()])
        .add_data_files([new])
}

/// Files of the table with their data sequence numbers.
pub async fn files(table: &Table) -> Vec<(String, i64)> {
    let manifests = current_manifests(table).await.unwrap();
    let read = read_manifests(table, manifests).try_collect::<Vec<_>>();
    let read = read.await.unwrap();
    let entries = read.iter().flat_map(|(_, manifest)| manifest.entries());
    let mut files = entries
        .filter(|e| e.is_alive())
        .map(|e| (e.file_path().to_string(), e.sequence_number().unwrap()))
        .collect::<Vec<_>>();
    files.sort();
    files
}

pub fn named(files: &[(&str, i64)]) -> Vec<(String, i64)> {
    let named = files.iter().map(|(path, n)| (path.to_string(), *n));
    named.collect()
}

fn total(table: &Table, name: &str) -> String {
    let summary = table.metadata().current_snapshot().unwrap().summary();
    summary.additional_properties[name].clone()
}

async fn conflict_reason(change: TableChange, catalog: &TestCatalog) -> String {
    let before = catalog.table().await;
    let reason = match change.commit(catalog).await {
        Err(CommitError::Conflict(reason)) => reason,
        x => panic!(
            "Expected a conflict, got {:?}",
            x.map(|t| t.identifier().clone())
        ),
    };
    let after = catalog.table().await;
    assert_eq!(before.metadata(), after.metadata());
    reason
}

#[tokio::test]
async fn files_are_replaced() {
    for version in [FormatVersion::V1, FormatVersion::V2, FormatVersion::V3] {
        let catalog = TestCatalog::new().await;
        catalog.create(version).await;
        catalog.append([data("a", 0), data("b", 1)]).await;
        let base = catalog.append([data("c", 0)]).await;
        let untouched = current_manifests(&base).await.unwrap();

        let change = replace(base, &data("a", 0), data("a2", 0));
        let table = change.commit(&catalog).await.unwrap();
        let paths = files(&table).await.into_iter().map(|(path, _)| path);
        assert_eq!(paths.collect::<Vec<_>>(), ["a2", "b", "c"]);
        assert_eq!(total(&table, "total-data-files"), "3");
        assert_eq!(total(&table, "total-records"), "30");
        assert_eq!(total(&table, "deleted-records"), "10");
        if version != FormatVersion::V1 {
            assert_eq!(files(&table).await, named(&[("a2", 3), ("b", 1), ("c", 2)]));
        }

        // A manifest without removed files is carried over, and the removed file is only in the
        // manifests of the snapshot that removed it.
        let now = current_manifests(&table).await.unwrap();
        let kept = untouched.iter().filter(|m| now.contains(m)).count();
        assert_eq!(kept, 1);
        let table = catalog.append([data("d", 0)]).await;
        assert_eq!(files(&table).await.len(), 4);
        assert_eq!(total(&table, "total-data-files"), "4");
    }
}

#[tokio::test]
async fn row_ids_stay_when_a_manifest_is_rewritten() {
    let catalog = TestCatalog::new().await;
    catalog.create(FormatVersion::V3).await;
    let base = catalog.append([data("a", 0), data("b", 1)]).await;
    let row_ids = |table: Table| async move {
        let manifests = current_manifests(&table).await.unwrap();
        let read = read_manifests(&table, manifests).try_collect::<Vec<_>>();
        let entries = read.await.unwrap();
        let entries = entries.iter().flat_map(|(_, m)| m.entries().to_vec());
        entries
            .filter(|e| e.is_alive())
            .map(|e| {
                (
                    e.file_path().to_string(),
                    e.data_file().first_row_id().unwrap(),
                )
            })
            .collect::<HashMap<_, _>>()
    };
    let before = row_ids(base.clone()).await;
    let change = replace(base, &data("a", 0), data("a2", 0));
    let after = row_ids(change.commit(&catalog).await.unwrap()).await;
    assert_eq!(after["b"], before["b"]);
    assert!(after["a2"] >= 20, "{:?}", after);
}

#[tokio::test]
async fn all_files_are_removed() {
    let catalog = TestCatalog::new().await;
    catalog.create(FormatVersion::V2).await;
    let base = catalog.append([data("a", 0), data("b", 1)]).await;
    let change = TableChange::new(base, Operation::Delete);
    let change = change.remove_data_files([data("a", 0), data("b", 1)]);
    let table = change.commit(&catalog).await.unwrap();
    assert_eq!(files(&table).await, []);
    assert_eq!(total(&table, "total-records"), "0");
    let table = catalog.append([data("c", 0)]).await;
    assert_eq!(files(&table).await, named(&[("c", 3)]));
}

#[tokio::test]
async fn truncated_tables_are_empty() {
    for version in [FormatVersion::V1, FormatVersion::V2, FormatVersion::V3] {
        let catalog = TestCatalog::new().await;
        let empty = catalog.create(version).await;
        let table = truncate_table(&catalog, &empty).await.unwrap();
        assert!(table.metadata().current_snapshot().is_none());

        let a = data("a", 0);
        let base = catalog.append([a.clone(), data("b", 1)]).await;
        match version {
            FormatVersion::V1 => {}
            FormatVersion::V2 => {
                let deletes = position_deletes("a-deletes", 0, "a", "a");
                catalog.delete(deletes, &a).await;
            }
            FormatVersion::V3 => {
                catalog.delete(deletion_vector("dv", 0, &a), &a).await;
            }
        }
        let limit = ("write.summary.partition-limit", "2");
        let updates = HashMap::from([(limit.0.to_string(), limit.1.to_string())]);
        let set_limit = |_: &TableMetadata| {
            let updates = updates.clone();
            Ok(Some(MetadataChange {
                updates: vec![TableUpdate::SetProperties { updates }],
                requirements: vec![],
            }))
        };
        let table = catalog.table().await;
        commit_metadata(&catalog, table, set_limit).await.unwrap();
        // Rows that others add until the commit go too.
        catalog.make_trouble([Trouble::Append("c")]);
        let table = truncate_table(&catalog, &base).await.unwrap();
        assert_eq!(files(&table).await, []);
        for (name, _, _) in TOTALS {
            assert_eq!(total(&table, name), "0", "{}", name);
        }
        assert_eq!(total(&table, "deleted-records"), "30");
        let snapshot = table.metadata().current_snapshot().unwrap();
        assert_eq!(snapshot.summary().operation, Operation::Delete);

        assert_eq!(total(&table, "changed-partition-count"), "2");
        let partition = total(&table, "partitions.part=1");
        assert!(partition.contains("deleted-records=10"), "{}", partition);
        let partition = total(&table, "partitions.part=0");
        assert!(partition.contains("deleted-records=20"), "{}", partition);

        // The snapshot tells which files it removed.
        let manifests = current_manifests(&table).await.unwrap();
        // The second attempt wrote only the manifest of "c", after a manifest list.
        let last = format!("-m{}.avro", manifests.len());
        let written = manifests
            .iter()
            .filter(|m| m.manifest_path.ends_with(&last));
        assert_eq!(written.count(), 1);
        let read = read_manifests(&table, manifests).try_collect::<Vec<_>>();
        let read = read.await.unwrap();
        let entries = read.iter().flat_map(|(_, manifest)| manifest.entries());
        let is_v1 = version == FormatVersion::V1;
        assert_eq!(entries.count(), if is_v1 { 3 } else { 4 });

        let again = truncate_table(&catalog, &table).await.unwrap();
        assert_eq!(again.metadata(), table.metadata());
        let table = catalog.append([data("d", 0)]).await;
        assert_eq!(files(&table).await.len(), 1);
        assert_eq!(total(&table, "total-records"), "10");

        catalog.inner.drop_table(&ident()).await.unwrap();
        catalog.create(version).await;
        catalog.append([data("e", 0)]).await;
        let error = truncate_table(&catalog, &table).await.unwrap_err();
        assert!(matches!(error, CommitError::Conflict(_)), "{:?}", error);
    }
}

#[tokio::test]
async fn rows_are_deleted() {
    let catalog = TestCatalog::new().await;
    catalog.create(FormatVersion::V2).await;
    let a = data("a", 0);
    catalog.append([a.clone()]).await;
    let table = catalog
        .delete(position_deletes("a-deletes", 0, "a", "a"), &a)
        .await;
    assert_eq!(files(&table).await, named(&[("a", 1), ("a-deletes", 2)]));
    assert_eq!(total(&table, "total-delete-files"), "1");
    assert_eq!(total(&table, "total-position-deletes"), "10");

    let catalog = TestCatalog::new().await;
    catalog.create(FormatVersion::V1).await;
    let base = catalog.append([a.clone()]).await;
    let change = delete(base, position_deletes("a-deletes", 0, "a", "a"), &a);
    let error = change.commit(&catalog).await.unwrap_err().to_string();
    assert!(error.contains("format version 1"), "{}", error);
}

#[tokio::test]
async fn appends_in_the_meantime_are_kept() {
    let catalog = TestCatalog::new().await;
    catalog.create(FormatVersion::V2).await;
    let base = catalog.append([data("a", 0), data("b", 0)]).await;
    catalog.append([data("early", 0)]).await;
    // Taken from the end.
    catalog.make_trouble([Trouble::Append("late 2"), Trouble::Append("late 1")]);
    let change = replace(base.clone(), &data("a", 0), data("a2", 0));
    let table = change.commit(&catalog).await.unwrap();
    let expected = [
        ("a2", 5),
        ("b", 1),
        ("early", 2),
        ("late 1", 3),
        ("late 2", 4),
    ];
    assert_eq!(files(&table).await, named(&expected));
    assert_eq!(total(&table, "total-data-files"), "5");

    // Later attempts use the manifests of the first one, which must not be cleaned up with it.
    let io = table.file_io();
    let manifests = current_manifests(&table).await.unwrap();
    for manifest in manifests {
        assert!(io.exists(&manifest.manifest_path).await.unwrap());
    }
}

#[tokio::test]
async fn too_many_conflicts_fail() {
    let catalog = TestCatalog::new().await;
    catalog.create(FormatVersion::V2).await;
    let base = catalog.append([data("a", 0)]).await;
    catalog.make_trouble((0..5).map(|_| Trouble::Append("other")));
    let change = replace(base.clone(), &data("a", 0), data("a2", 0));
    let error = change.commit(&catalog).await.unwrap_err();
    assert!(matches!(error, CommitError::Conflict(_)), "{:?}", error);
    let table = catalog.table().await;
    assert_eq!(files(&table).await.len(), 6);
    assert_eq!(files(&base).await, named(&[("a", 1)]));
}

#[tokio::test]
async fn renames_are_not_tried_again_after_the_deadline() {
    let catalog = TestCatalog::new().await;
    let table = catalog.create(FormatVersion::V2).await;
    let new = TableIdent::from_strs(["db", "u"]).unwrap();
    let now = Instant::now();
    for (deadline, attempts) in [(now, 1), (now + Duration::from_secs(60), 5)] {
        catalog.renames.store(0, Ordering::Relaxed);
        let renamed = rename_table(&catalog, &table, &new, deadline).await;
        let message = renamed.unwrap_err().message;
        assert!(message.contains("Unable to rename"), "{}", message);
        assert_eq!(catalog.renames.load(Ordering::Relaxed), attempts);
    }
}

#[tokio::test]
async fn removed_files_are_not_changed_again() {
    let catalog = TestCatalog::new().await;
    catalog.create(FormatVersion::V2).await;
    let a = data("a", 0);
    let base = catalog.append([a.clone(), data("b", 0)]).await;
    let first = replace(base.clone(), &a, data("a2", 0));
    first.commit(&catalog).await.unwrap();

    let second = replace(base.clone(), &a, data("a3", 0));
    let reason = conflict_reason(second, &catalog).await;
    assert_eq!(reason, "it removed or replaced a");
    // The rows are in another file now, where these deletes don't apply.
    let deletes = position_deletes("a-deletes", 0, "a", "a");
    let reason = conflict_reason(delete(base.clone(), deletes, &a), &catalog).await;
    assert_eq!(reason, "it removed or replaced a");
    let other = replace(base, &data("b", 0), data("b2", 0));
    let table = other.commit(&catalog).await.unwrap();
    assert_eq!(files(&table).await, named(&[("a2", 2), ("b2", 3)]));
}

#[tokio::test]
async fn deletes_of_others_are_not_undone() {
    let catalog = TestCatalog::new().await;
    catalog.create(FormatVersion::V2).await;
    let (a, b) = (data("a", 0), data("b", 1));
    let base = catalog.append([a.clone(), b.clone()]).await;
    let deletes = position_deletes("a-deletes", 0, "a", "a");
    catalog.delete(deletes.clone(), &a).await;

    let rewrite = replace(base.clone(), &a, data("a2", 0));
    let reason = conflict_reason(rewrite, &catalog).await;
    assert_eq!(reason, "it deleted rows of a");
    let update = |file: &DataFile| {
        let deletes = position_deletes("more-deletes", 0, file.file_path(), file.file_path());
        delete(base.clone(), deletes, file)
            .add_data_files([data("moved", 0)])
            .moves_rows()
    };
    let reason = conflict_reason(update(&a), &catalog).await;
    assert_eq!(reason, "it deleted rows of a");

    // Changes of other files, and deleting more rows, fit.
    update(&b).commit(&catalog).await.unwrap();
    let more = position_deletes("a-deletes-2", 0, "a", "a");
    let table = delete(base, more, &a).commit(&catalog).await.unwrap();
    let paths = files(&table).await.into_iter().map(|(path, _)| path);
    let expected = [
        "a",
        "a-deletes",
        "a-deletes-2",
        "b",
        "more-deletes",
        "moved",
    ];
    assert_eq!(paths.collect::<Vec<_>>(), expected);
}

#[tokio::test]
async fn equality_deletes_of_others_apply_to_replaced_files() {
    let catalog = TestCatalog::new().await;
    catalog.create(FormatVersion::V2).await;
    let (a, b) = (data("a", 0), data("b", 1));
    let base = catalog.append([a.clone(), b.clone()]).await;
    let read = base.metadata().last_sequence_number();
    catalog.delete(equality_deletes("equal", 0), &a).await;

    let rewrite = |old: &DataFile, new: &str| {
        let part = if old == &a { 0 } else { 1 };
        replace(base.clone(), old, data(new, part))
    };
    // The new file would be newer than the deletes.
    let reason = conflict_reason(rewrite(&a, "a2"), &catalog).await;
    assert_eq!(reason, "it deleted rows of a");
    // The deletes are for another partition.
    rewrite(&b, "b2").commit(&catalog).await.unwrap();
    let kept = rewrite(&a, "a2").with_data_sequence_number(read);
    let table = kept.commit(&catalog).await.unwrap();
    let expected = [("a2", 1), ("b2", 3), ("equal", 2)];
    assert_eq!(files(&table).await, named(&expected));
}

#[tokio::test]
async fn equality_deletes_of_others_and_a_new_partitioning() {
    // The old file is in spec 0, the new one in spec 2. Spec 1 has no partitions.
    for (deletes_spec, is_conflict) in [(0, true), (1, false), (2, true)] {
        let catalog = TestCatalog::new().await;
        catalog.create(FormatVersion::V2).await;
        let a = data("a", 0);
        catalog.append([a.clone()]).await;
        let by_ten = UnboundPartitionField::builder()
            .source_ids(vec![2])
            .name("ten".to_string())
            .transform(Transform::Truncate(10))
            .build()
            .unwrap();
        let by_ten = UnboundPartitionSpec::builder().add_partition_field(by_ten);
        for spec in [
            UnboundPartitionSpec::builder().build(),
            by_ten.unwrap().build(),
        ] {
            let updates = vec![
                TableUpdate::AddSpec { spec },
                TableUpdate::SetDefaultSpec { spec_id: -1 },
            ];
            let commit = TableCommit::builder()
                .ident(ident())
                .updates(updates)
                .requirements(vec![])
                .build();
            catalog.inner.update_table(commit).await.unwrap();
        }
        let base = catalog.table().await;
        let read = base.metadata().last_sequence_number();
        assert_eq!(base.metadata().default_partition_spec_id(), 2);
        let mut deletes = file(DataContentType::EqualityDeletes, "equal", 0);
        deletes
            .equality_ids(Some(vec![1]))
            .partition_spec_id(deletes_spec);
        if deletes_spec == 1 {
            deletes.partition(Struct::empty());
        }
        catalog.delete(deletes.build().unwrap(), &a).await;

        let new = file(DataContentType::Data, "a2", 0)
            .partition_spec_id(2)
            .build();
        let change = replace(base, &a, new.unwrap()).with_data_sequence_number(read);
        if is_conflict {
            let reason = conflict_reason(change, &catalog).await;
            assert!(reason.contains("rows of a partition"), "{}", reason);
        } else {
            let table = change.commit(&catalog).await.unwrap();
            assert_eq!(files(&table).await, named(&[("a2", 1), ("equal", 2)]));
        }
    }
}

#[tokio::test]
async fn deletion_vectors_are_replaced() {
    let catalog = TestCatalog::new().await;
    catalog.create(FormatVersion::V3).await;
    let (a, b) = (data("a", 0), data("b", 0));
    let base = catalog.append([a.clone(), b.clone()]).await;
    // One file has the vectors of both.
    let vectors = [deletion_vector("v", 4, &a), deletion_vector("v", 54, &b)];
    let change = TableChange::new(base.clone(), Operation::Delete)
        .add_delete_files(vectors.clone(), [a.clone(), b.clone()]);
    let deleted = change.commit(&catalog).await.unwrap();
    assert_eq!(files(&deleted).await.len(), 4);

    // This one doesn't have the rows that were deleted since.
    let stale = delete(base, deletion_vector("v2", 4, &a), &a);
    let reason = conflict_reason(stale, &catalog).await;
    assert_eq!(reason, "it deleted rows of a");

    let change = delete(deleted, deletion_vector("v2", 4, &a), &a);
    let table = change.remove_delete_files([vectors[0].clone()]);
    let table = table.commit(&catalog).await.unwrap();
    let expected = [("a", 1), ("b", 1), ("v", 2), ("v2", 3)];
    assert_eq!(files(&table).await, named(&expected));
    assert_eq!(total(&table, "total-delete-files"), "2");

    // The vector goes with its data file.
    let change = TableChange::new(table, Operation::Delete).remove_data_files([a]);
    let table = change.commit(&catalog).await.unwrap();
    assert_eq!(files(&table).await, named(&[("b", 1), ("v", 2)]));
    assert_eq!(total(&table, "total-delete-files"), "1");
}

#[tokio::test]
async fn new_rows_that_would_have_changed_conflict() {
    let catalog = TestCatalog::new().await;
    catalog.create(FormatVersion::V2).await;
    let a = data("a", 0);
    let base = catalog.append([a.clone()]).await;
    let change = |id: i64| {
        let deletes = position_deletes("a-deletes", 0, "a", "a");
        let rows = Reference::new("id").equal_to(Datum::long(id));
        delete(base.clone(), deletes, &a).read_rows(rows)
    };
    catalog.append([data("b", 0)]).await;
    let reason = conflict_reason(change(5), &catalog).await;
    assert_eq!(reason, "it added rows that this one may have to change");
    let table = change(50).commit(&catalog).await.unwrap();
    assert_eq!(files(&table).await.len(), 3);
}

#[tokio::test]
async fn retention_of_the_branch_is_kept() {
    let catalog = TestCatalog::new().await;
    catalog.create(FormatVersion::V2).await;
    let a = data("a", 0);
    let table = catalog.append([a.clone()]).await;
    let retention = SnapshotRetention::branch(Some(7), Some(1000), None);
    let id = table.metadata().current_snapshot_id().unwrap();
    let update = TableUpdate::SetSnapshotRef {
        ref_name: MAIN_BRANCH.to_string(),
        reference: SnapshotReference::new(id, retention.clone()),
    };
    let commit = TableCommit::builder()
        .ident(ident())
        .updates(vec![update])
        .requirements(Vec::new())
        .build();
    catalog.inner.update_table(commit).await.unwrap();

    let deletes = position_deletes("a-deletes", 0, "a", "a");
    let table = catalog.delete(deletes, &a).await;
    assert_ne!(table.metadata().current_snapshot_id(), Some(id));
    let kept = table.metadata().retention_for_ref(MAIN_BRANCH);
    assert_eq!(kept, Some(&retention));
}

#[tokio::test]
async fn rows_are_not_changed_after_an_upgrade() {
    let catalog = TestCatalog::new().await;
    catalog.create(FormatVersion::V2).await;
    let a = data("a", 0);
    let base = catalog.append([a.clone()]).await;
    let upgraded = catalog.upgrade(&base).await;

    for change in [
        delete(base.clone(), position_deletes("a-deletes", 0, "a", "a"), &a),
        replace(base, &a, data("a2", 0)),
    ] {
        let reason = conflict_reason(change, &catalog).await;
        assert_eq!(reason, "the format version of the table changed");
    }

    // The next snapshot gives ids to the rows, which these changes would lose.
    catalog.append([data("b", 0)]).await;
    let moved = delete(upgraded.clone(), deletion_vector("v", 4, &a), &a)
        .add_data_files([data("a2", 0)])
        .moves_rows();
    for change in [moved, replace(upgraded, &a, data("a2", 0))] {
        let reason = conflict_reason(change, &catalog).await;
        assert_eq!(reason, "the rows of the table got ids");
    }
}

#[tokio::test]
async fn a_table_of_the_same_name_is_not_changed() {
    let catalog = TestCatalog::new().await;
    catalog.create(FormatVersion::V2).await;
    let base = catalog.append([data("a", 0)]).await;
    catalog.inner.drop_table(&ident()).await.unwrap();
    catalog.create(FormatVersion::V2).await;
    let reason = conflict_reason(replace(base, &data("a", 0), data("a2", 0)), &catalog).await;
    assert!(reason.contains("the table was replaced"), "{}", reason);
}

#[tokio::test]
async fn lost_answers_are_looked_up() {
    for trouble in [Trouble::LostAnswer, Trouble::LateConflict] {
        let catalog = TestCatalog::new().await;
        catalog.create(FormatVersion::V2).await;
        let base = catalog.append([data("a", 0)]).await;
        catalog.make_trouble([trouble]);
        let change = TableChange::new(base, Operation::Append).add_data_files([data("b", 0)]);
        let table = change.commit(&catalog).await.unwrap();
        assert_eq!(files(&table).await, named(&[("a", 1), ("b", 2)]));
    }

    let catalog = TestCatalog::new().await;
    catalog.create(FormatVersion::V2).await;
    let base = catalog.append([data("a", 0)]).await;
    catalog.make_trouble([Trouble::LostRequest]);
    let error = replace(base, &data("a", 0), data("a2", 0)).commit(&catalog);
    let error = error.await.unwrap_err();
    assert!(matches!(error, CommitError::Unknown(_)), "{:?}", error);
}

#[tokio::test]
async fn earlier_attempts_leave_no_files() {
    let catalog = TestCatalog::new().await;
    catalog.create(FormatVersion::V2).await;
    let base = catalog.append([data("a", 0)]).await;
    let file_io = base.file_io().clone();
    // The last one comes first.
    catalog.make_trouble([Trouble::LateConflict, Trouble::Conflict]);
    let change = TableChange::new(base, Operation::Append).add_data_files([data("b", 0)]);
    let table = change.commit(&catalog).await.unwrap();
    assert_eq!(files(&table).await, named(&[("a", 1), ("b", 2)]));
    let refused = catalog.refused.lock().unwrap().take().unwrap();
    assert!(!file_io.exists(&refused).await.unwrap());
}

#[tokio::test]
async fn refused_commits_leave_no_files() {
    let catalog = TestCatalog::new().await;
    catalog.create(FormatVersion::V2).await;
    let base = catalog.append([data("a", 0)]).await;
    let file_io = base.file_io().clone();
    let list = base.metadata().current_snapshot().unwrap().manifest_list();
    let list = list.to_string();
    catalog.make_trouble([Trouble::Refused]);
    let error = replace(base, &data("a", 0), data("a2", 0)).commit(&catalog);
    let error = error.await.unwrap_err();
    assert!(matches!(error, CommitError::Failed(_)), "{:?}", error);
    let refused = catalog.refused.lock().unwrap().take().unwrap();
    assert!(!file_io.exists(&refused).await.unwrap());
    assert!(file_io.exists(&list).await.unwrap());
}

#[tokio::test]
async fn late_conflicts_keep_the_files_of_the_commit() {
    for retries in ["0", "1"] {
        let catalog = TestCatalog::new().await;
        let table = catalog.create(FormatVersion::V2).await;
        let transaction = Transaction::new(&table);
        let set = transaction.update_table_properties();
        let set = set.set("commit.retry.num-retries".to_string(), retries.to_string());
        let transaction = set.apply(transaction).unwrap();
        transaction.commit(catalog.inner.as_ref()).await.unwrap();
        let add =
            |base, path| TableChange::new(base, Operation::Append).add_data_files([data(path, 0)]);

        catalog.make_trouble([Trouble::LateConflict]);
        let change = add(catalog.table().await, "a");
        let table = change.commit(&catalog).await.unwrap();
        assert_eq!(files(&table).await, named(&[("a", 1)]));

        catalog.make_trouble([Trouble::LateConflictAndDown]);
        let result = add(table, "b").commit(&catalog).await;
        assert!(matches!(result, Err(CommitError::Unknown(_))));
        // It was committed, and can be read.
        let table = catalog.table().await;
        assert_eq!(files(&table).await, named(&[("a", 1), ("b", 2)]));
    }
}

#[tokio::test]
async fn changes_that_read_the_table_conflict_with_all_others() {
    let catalog = TestCatalog::new().await;
    catalog.create(FormatVersion::V2).await;
    let base = catalog.append([data("a", 0), data("b", 1)]).await;
    let change =
        |base| delete(base, position_deletes("d", 1, "b", "b"), &data("b", 1)).reads_table();
    // The same rows in another file.
    let rewrite = replace(base.clone(), &data("a", 0), data("a2", 0)).with_data_sequence_number(1);
    rewrite.commit(&catalog).await.unwrap();
    let table = change(base).commit(&catalog).await.unwrap();

    catalog
        .delete(position_deletes("e", 0, "a2", "a2"), &data("a2", 0))
        .await;
    let reason = conflict_reason(change(table), &catalog).await;
    assert!(reason.contains("has read"), "{}", reason);
}

#[test]
fn unknown_totals_stay_out() {
    let summary = |properties: &[(&str, &str)]| Summary {
        operation: Operation::Append,
        additional_properties: properties
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect(),
    };
    let previous = summary(&[("total-records", "5"), ("total-files-size", "x")]);
    let changes = summary(&[("deleted-records", "6"), ("added-files-size", "1")]);
    let changes = changes.additional_properties;
    assert_eq!(with_totals(changes.clone(), Some(&previous)), changes);
    let all = with_totals(HashMap::new(), None);
    assert_eq!(all.len(), TOTALS.len());
}

type MetadataResult = std::result::Result<Option<MetadataChange>, CubeError>;

/// Adds a column with the next free id, which fails if the table has it.
fn add_column(name: &str) -> impl Fn(&TableMetadata) -> MetadataResult {
    let name = name.to_string();
    move |table| {
        let schema = table.current_schema();
        if schema.field_by_name(&name).is_some() {
            return Err(CubeError::user("already exists".to_string()));
        }
        let int = Type::Primitive(PrimitiveType::Int);
        let field = NestedField::optional(table.last_column_id() + 1, &name, int);
        let builder = schema.as_ref().clone().into_builder();
        let schema = builder.with_fields([field.into()]).build().unwrap();
        Ok(Some(MetadataChange {
            updates: vec![
                TableUpdate::AddSchema { schema },
                TableUpdate::SetCurrentSchema { schema_id: -1 },
            ],
            requirements: vec![TableRequirement::CurrentSchemaIdMatch {
                current_schema_id: table.current_schema_id(),
            }],
        }))
    }
}

fn set_property(name: &str, value: &str) -> impl Fn(&TableMetadata) -> MetadataResult {
    let updates = HashMap::from([(name.to_string(), value.to_string())]);
    move |_| {
        let updates = updates.clone();
        Ok(Some(MetadataChange {
            updates: vec![TableUpdate::SetProperties { updates }],
            requirements: Vec::new(),
        }))
    }
}

#[tokio::test]
async fn metadata_changes_are_made_once() {
    for trouble in [
        Trouble::Append("other"),
        Trouble::LostAnswer,
        Trouble::LateConflict,
        Trouble::LateCommit,
    ] {
        let catalog = TestCatalog::new().await;
        let base = catalog.create(FormatVersion::V2).await;
        catalog.make_trouble([trouble]);
        let changed = commit_metadata(&catalog, base, add_column("new")).await;
        let changed = changed.unwrap();
        assert_eq!(changed.metadata(), catalog.table().await.metadata());
        let schema = changed.metadata().current_schema();
        assert!(schema.field_by_name("new").is_some());
    }
}

#[tokio::test]
async fn metadata_changes_start_from_the_newest_table() {
    let catalog = TestCatalog::new().await;
    let base = catalog.create(FormatVersion::V2).await;
    let other = commit_metadata(&catalog, base.clone(), add_column("other"));
    let ids = other.await.unwrap().metadata().last_column_id();
    let changed = commit_metadata(&catalog, base.clone(), add_column("new")).await;
    let changed = changed.unwrap();
    let schema = changed.metadata().current_schema();
    assert_eq!(schema.field_by_name("other").unwrap().id, ids);
    assert_eq!(schema.field_by_name("new").unwrap().id, ids + 1);
    // Somebody else has made the same change, and this one can't be told from it.
    let same = commit_metadata(&catalog, base, add_column("other")).await;
    let version = same.unwrap().metadata().current_schema_id();
    assert_eq!(version, 2);
    let table = catalog.table().await;
    let again = commit_metadata(&catalog, table, add_column("other")).await;
    assert!(again.err().unwrap().message.contains("already exists"));
}

#[tokio::test]
async fn failed_metadata_changes() {
    let catalog = TestCatalog::new().await;
    let base = catalog.create(FormatVersion::V2).await;
    for (trouble, expected) in [
        (Trouble::LostRequest, "may have been made"),
        (Trouble::LateConflictAndDown, "may have been made"),
    ] {
        catalog.make_trouble([trouble]);
        let changed = commit_metadata(&catalog, base.clone(), set_property("a", "1")).await;
        let message = changed.err().unwrap().message;
        assert!(message.contains(expected), "{}", message);
    }
    catalog.is_down.store(false, Ordering::Relaxed);

    // Nothing else can be committed to a table with this.
    let table = catalog.table().await;
    let broken = set_property("commit.retry.num-retries", "many");
    let table = commit_metadata(&catalog, table, broken).await.unwrap();
    let change = TableChange::new(table.clone(), Operation::Append);
    let change = change.add_data_files([data("a", 0)]);
    assert!(change.commit(&catalog).await.is_err());
    let mended = set_property("commit.retry.num-retries", "2");
    commit_metadata(&catalog, table, mended).await.unwrap();
    catalog.append([data("a", 0)]).await;
}

fn audit() -> iceberg::spec::SnapshotRetention {
    SnapshotRetention::branch(Some(3), None, None)
}

async fn create_branch(catalog: &TestCatalog) -> Table {
    let table = catalog.table().await;
    let reference =
        SnapshotReference::new(table.metadata().current_snapshot_id().unwrap(), audit());
    let commit = TableCommit::builder()
        .ident(ident())
        .updates(vec![TableUpdate::SetSnapshotRef {
            ref_name: "audit".to_string(),
            reference,
        }])
        .requirements(Vec::new())
        .build();
    let table = catalog.inner.update_table(commit).await.unwrap();
    of_branch(&table)
}

fn create(name: &str) -> ReferenceStatement {
    ReferenceStatement::Create {
        kind: ReferenceKind::Branch,
        name: name.into(),
        or_replace: false,
        if_not_exists: false,
        retention: Vec::new(),
        from: None,
    }
}

fn of_branch(table: &Table) -> Table {
    on_branch(table, "audit", Runtime::try_current().unwrap()).unwrap()
}

#[tokio::test]
async fn branches_are_changed_apart_from_the_main_one() {
    for version in [FormatVersion::V2, FormatVersion::V3] {
        let catalog = TestCatalog::new().await;
        catalog.create(version).await;
        let a = data("a", 0);
        catalog.append([a.clone()]).await;
        let base = create_branch(&catalog).await;
        catalog.append([data("b", 0)]).await;

        // Another commit to the main branch at the same time only makes it try again.
        catalog.make_trouble([Trouble::Append("c")]);
        let change = TableChange::new(base, Operation::Overwrite)
            .on_branch("audit")
            .remove_data_files([a])
            .add_data_files([data("a2", 0)])
            .read_rows(Predicate::AlwaysTrue)
            .moves_rows();
        let table = change.commit(&catalog).await.unwrap();
        let names =
            |files: Vec<(String, i64)>| files.into_iter().map(|(name, _)| name).collect::<Vec<_>>();
        assert_eq!(names(files(&table).await), ["a", "b", "c"]);
        let branch = of_branch(&table);
        assert_eq!(names(files(&branch).await), ["a2"]);
        assert_eq!(total(&branch, "total-data-files"), "1");
        let metadata = table.metadata();
        assert_eq!(metadata.retention_for_ref("audit"), Some(&audit()));
        // The branch started before `b`.
        let snapshot = branch.metadata().current_snapshot().unwrap();
        let parent = snapshot.parent_snapshot_id().unwrap();
        let parent = metadata.snapshot_by_id(parent).unwrap();
        assert_eq!(parent.parent_snapshot_id(), None);

        catalog.make_trouble([Trouble::AppendToBranch("e")]);
        let change =
            TableChange::new(table.clone(), Operation::Append).add_data_files([data("d", 0)]);
        let table = change.commit(&catalog).await.unwrap();
        assert_eq!(names(files(&table).await), ["a", "b", "c", "d"]);
        assert_eq!(names(files(&of_branch(&table)).await), ["a2", "e"]);

        // So does an insert, also if the main branch goes back to an earlier snapshot meanwhile.
        catalog.make_trouble([Trouble::AppendToBranch("f")]);
        let first = SnapshotReference::new(parent.snapshot_id(), audit());
        let commit = TableCommit::builder()
            .ident(ident())
            .updates(vec![TableUpdate::SetSnapshotRef {
                ref_name: MAIN_BRANCH.to_string(),
                reference: first,
            }])
            .requirements(Vec::new())
            .build();
        catalog.inner.update_table(commit).await.unwrap();
        let insert = TableChange::new(table, Operation::Append).add_data_files([data("g", 0)]);
        let table = insert.commit(&catalog).await.unwrap();
        assert_eq!(names(files(&table).await), ["a", "g"]);
        assert_eq!(names(files(&of_branch(&table)).await), ["a2", "e", "f"]);
    }
}

#[tokio::test]
async fn new_branches_do_not_disturb_commits() {
    let catalog = TestCatalog::new().await;
    catalog.create(FormatVersion::V2).await;
    let base = catalog.append([data("a", 0)]).await;
    catalog.make_trouble([Trouble::AppendToNewBranch("x")]);
    let change = TableChange::new(base, Operation::Append).add_data_files([data("b", 0)]);
    let table = change.commit(&catalog).await.unwrap();
    assert_eq!(files(&table).await.len(), 2);
    assert_eq!(files(&of_branch(&table)).await.len(), 2);
}

#[tokio::test]
async fn new_branches_do_not_disturb_other_new_ones() {
    let catalog = TestCatalog::new().await;
    catalog.create(FormatVersion::V2).await;
    catalog.make_trouble([Trouble::AppendToNewBranch("x")]);
    change_reference(&catalog, &ident(), &create("empty"))
        .await
        .unwrap();
    let table = catalog.table().await;
    assert!(head_of(table.metadata(), "empty").is_some());
    assert_eq!(files(&of_branch(&table)).await.len(), 1);
}

#[tokio::test]
async fn changes_of_the_same_branch_conflict() {
    let catalog = TestCatalog::new().await;
    catalog.create(FormatVersion::V2).await;
    let a = data("a", 0);
    catalog.append([a.clone()]).await;
    let base = create_branch(&catalog).await;
    let change = || replace(base.clone(), &a, data("a2", 0)).on_branch("audit");
    change().commit(&catalog).await.unwrap();
    let reason = conflict_reason(change(), &catalog).await;
    assert!(reason.contains("removed or replaced a"), "{}", reason);

    let add = TableChange::new(base, Operation::Append).on_branch("audit");
    let add = add.add_data_files([data("b", 0)]);
    let removal = TableCommit::builder()
        .ident(ident())
        .updates(vec![TableUpdate::RemoveSnapshotRef {
            ref_name: "audit".to_string(),
        }])
        .requirements(Vec::new())
        .build();
    catalog.inner.update_table(removal).await.unwrap();
    let error = add.commit(&catalog).await.unwrap_err().to_string();
    assert!(error.contains("no branch 'audit'"), "{}", error);
}

#[tokio::test]
async fn statements_for_branches_survive_lost_answers() {
    let catalog = TestCatalog::new().await;
    catalog.create(FormatVersion::V2).await;
    let id = |table: &Table, name: &str| head_of(table.metadata(), name);
    // The first one has no snapshot to start from.
    for trouble in [
        Trouble::LostAnswer,
        Trouble::LateConflict,
        Trouble::LateCommit,
    ] {
        let is_late = matches!(trouble, Trouble::LateCommit);
        catalog.make_trouble([trouble]);
        let empty = create("empty");
        change_reference(&catalog, &ident(), &empty).await.unwrap();
        let table = catalog.table().await;
        assert!(id(&table, "empty").is_some());
        // The files of its snapshot are there.
        let view = on_branch(&table, "empty", Runtime::try_current().unwrap()).unwrap();
        assert!(files(&view).await.is_empty());
        let drop = ReferenceStatement::Drop {
            kind: ReferenceKind::Branch,
            name: "empty".into(),
            if_exists: false,
        };
        catalog.make_trouble([if is_late {
            Trouble::LateCommit
        } else {
            Trouble::LostAnswer
        }]);
        change_reference(&catalog, &ident(), &drop).await.unwrap();
        assert!(id(&catalog.table().await, "empty").is_none());
    }
    catalog.append([data("a", 0)]).await;
    catalog.make_trouble([Trouble::LostRequest]);
    let error = change_reference(&catalog, &ident(), &create("x")).await;
    assert!(matches!(error, Err(CommitError::Unknown(_))));
    // The rows that others add meanwhile don't stop it.
    catalog.make_trouble([Trouble::Append("b")]);
    change_reference(&catalog, &ident(), &create("x"))
        .await
        .unwrap();
    let forward = ReferenceStatement::FastForward {
        branch: "x".into(),
        to: "main".into(),
    };
    catalog.make_trouble([Trouble::LateConflict]);
    change_reference(&catalog, &ident(), &forward)
        .await
        .unwrap();
    let table = catalog.table().await;
    assert_eq!(id(&table, "x"), table.metadata().current_snapshot_id());
}
