use crate::iceberg::hive_connection::{connect, is_metastore_option, Connection};
use crate::iceberg::hive_tables::refusal;
use crate::iceberg::maintenance::purge;
use crate::iceberg::staged_commit::{
    discard_metadata, new_table_location, path_part, write_new_metadata, StagedCommit,
};
use crate::iceberg::views::{dialect_of, read_metadata, write_metadata, NewView, ViewCatalog};
use async_trait::async_trait;
use futures::future::{BoxFuture, FutureExt};
use futures::{StreamExt, TryStreamExt};
use hive_metastore::lock::{
    CheckLockRequest, LockComponent, LockLevel, LockRequest, LockState, LockType, UnlockRequest,
};
use hive_metastore::model::{
    AlterTableRequest, Database, EnvironmentContext, FieldSchema, Partition, SerDeInfo,
    StorageDescriptor, Table as HiveTable,
};
use hive_metastore::txn::ShowLocksRequest;
use hive_metastore::{Client, DropDatabaseOptions};
use iceberg::io::{FileIO, FileIOBuilder, StorageConfig, StorageFactory};
use iceberg::spec::{PrimitiveType, Schema, TableMetadata, Type, ViewMetadata};
use iceberg::table::Table;
use iceberg::{
    Catalog, Error, ErrorKind, Namespace, NamespaceIdent, Result, Runtime, TableCommit,
    TableCreation, TableIdent,
};
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;
use tokio::runtime::Handle;
use tokio::time::Instant;
use url::Url;
use uuid::Uuid;

const WAREHOUSE: &str = "warehouse";
const LOCK_ENABLED: &str = "iceberg.engine.hive.lock-enabled";

/// As other engines wait. A lock that nobody renews is released after 5 minutes.
const LOCK_TIMEOUT: Duration = Duration::from_secs(180);
const MIN_LOCK_POLL: Duration = Duration::from_millis(50);
const MAX_LOCK_POLL: Duration = Duration::from_secs(5);
const TABLES_PER_REQUEST: usize = 300;
const PARTITIONS_PER_REQUEST: usize = 500;
const CONCURRENT_REQUESTS: usize = 8;

// Parameters of a Hive table that all engines agree on.
const TABLE_TYPE: &str = "table_type";
const ICEBERG: &str = "ICEBERG";
const ICEBERG_VIEW: &str = "ICEBERG-VIEW";
const METADATA_LOCATION: &str = "metadata_location";
const PREVIOUS_METADATA_LOCATION: &str = "previous_metadata_location";
const DO_NOT_UPDATE_STATS: &str = "DO_NOT_UPDATE_STATS";
const TABLE_LOCK_ENABLED: &str = "engine.hive.lock-enabled";

/// Whether files in directories inside of that of a partition, or of a table without partitions,
/// belong to it.
const RECURSIVE_DIRECTORIES: &str = "hive.recursive-directories";

const LOCATION: &str = "location";
const COMMENT: &str = "comment";

/// A Hive Metastore. It knows which metadata file of a table is the current one, like the built-in
/// catalog. Commits follow the protocol of the other engines, which write to the same tables.
#[derive(Clone)]
pub struct HiveCatalog {
    metastore: Metastore,
    warehouse: Option<String>,
    file_io: FileIO,
    recursive_directories: bool,
    runtime: Runtime,
    /// Threads that opened the catalog, which are not those of queries.
    service_runtime: Handle,
}

impl fmt::Debug for HiveCatalog {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HiveCatalog")
            .field("warehouse", &self.warehouse)
            .finish_non_exhaustive()
    }
}

fn is_disabled(properties: &BTreeMap<String, String>, name: &str) -> bool {
    properties
        .get(name)
        .is_some_and(|value| value.eq_ignore_ascii_case("false"))
}

impl HiveCatalog {
    pub fn open(
        properties: &BTreeMap<String, String>,
        storage: Arc<dyn StorageFactory>,
        runtime: Runtime,
    ) -> Result<Self> {
        let Connection { client, user } =
            connect(properties).map_err(|e| Error::new(ErrorKind::DataInvalid, e.message))?;
        let storage_properties = properties
            .iter()
            .filter(|(name, _)| {
                !is_metastore_option(name)
                    && ![LOCK_ENABLED, RECURSIVE_DIRECTORIES].contains(&name.as_str())
            })
            .map(|(name, value)| (name.clone(), value.clone()));
        let file_io = FileIOBuilder::new(storage)
            .with_props(storage_properties)
            .build();
        Ok(Self {
            metastore: Metastore {
                file_io: file_io.clone(),
                client,
                user,
                locks: !is_disabled(properties, LOCK_ENABLED),
            },
            warehouse: properties
                .get(WAREHOUSE)
                .map(|w| w.trim_end_matches('/').to_string()),
            file_io,
            recursive_directories: properties
                .get(RECURSIVE_DIRECTORIES)
                .is_some_and(|value| value.eq_ignore_ascii_case("true")),
            runtime,
            service_runtime: Handle::current(),
        })
    }

    pub fn storage_settings(&self) -> &StorageConfig {
        self.file_io.config()
    }

    pub fn file_io(&self) -> &FileIO {
        &self.file_io
    }

    pub fn runtime(&self) -> &Runtime {
        &self.runtime
    }

    pub fn has_recursive_directories(&self) -> bool {
        self.recursive_directories
    }

    /// Finds a table in any format.
    pub async fn load_any_table(&self, ident: &TableIdent) -> Result<AnyTable> {
        let (database, name) = names(ident)?;
        let found = self.metastore.any_table(database, name).await?;
        if is_iceberg_view(&found) {
            check_kind(&found, false)?;
        }
        if is_iceberg(&found) {
            return Ok(AnyTable::Iceberg(self.load_metadata(ident, &found).await?));
        }
        Ok(AnyTable::Other(Box::new(found)))
    }

    async fn load_metadata(&self, ident: &TableIdent, found: &HiveTable) -> Result<Table> {
        let (database, name) = names(ident)?;
        let location = metadata_location(found)
            .cloned()
            .ok_or_else(|| no_metadata_location(database, name))?;
        let metadata = TableMetadata::read_from(&self.file_io, &location).await?;
        self.table(ident.clone(), location, metadata)
    }

    /// Names of all partitions of a table that isn't in the Iceberg format.
    pub async fn partition_names(&self, database: &str, name: &str) -> Result<Vec<String>> {
        let client = &self.metastore.client;
        let names = client.get_partition_names(database, name, -1).await;
        names.map_err(hive_error)
    }

    /// The partitions with these names that are still there.
    pub async fn partitions(
        &self,
        database: &str,
        name: &str,
        partitions: &[&str],
    ) -> Result<Vec<Partition>> {
        let client = &self.metastore.client;
        let requests = partitions
            .chunks(PARTITIONS_PER_REQUEST)
            .map(|names| client.get_partitions_by_names(database, name, names));
        // Not `map` of the stream, whose futures the compiler can't tell are `Send`.
        let found = futures::stream::iter(requests.collect::<Vec<_>>())
            .buffered(CONCURRENT_REQUESTS)
            .try_collect::<Vec<_>>()
            .await;
        Ok(found.map_err(hive_error)?.into_iter().flatten().collect())
    }

    fn table(
        &self,
        ident: TableIdent,
        metadata_location: String,
        metadata: TableMetadata,
    ) -> Result<Table> {
        Table::builder()
            .file_io(self.file_io.clone())
            .metadata_location(metadata_location)
            .metadata(metadata)
            .identifier(ident)
            .runtime(self.runtime.clone())
            .build()
    }

    fn database_location(&self, database: &str) -> Option<String> {
        let warehouse = self.warehouse.as_ref()?;
        Some(format!("{}/{}.db", warehouse, path_part(database)))
    }

    fn new_table_location(&self, namespace: &Namespace, name: &str) -> Result<String> {
        let own = namespace.properties().get(LOCATION).cloned();
        let default = self.database_location(database(namespace.name())?);
        let base = base_location(own, default).ok_or_else(|| {
            Error::new(
                ErrorKind::DataInvalid,
                format!("Namespace {} has no location", namespace.name()),
            )
        })?;
        Ok(new_table_location(&base, name))
    }

    /// The names of the tables and views in a namespace that queries can read, with whether each is
    /// a view. If `only_iceberg`, without tables in other formats.
    async fn list(
        &self,
        namespace: &NamespaceIdent,
        only_iceberg: bool,
    ) -> Result<Vec<(TableIdent, bool)>> {
        // The metastore has no tables for a database that doesn't exist.
        self.get_namespace(namespace).await?;
        let name = database(namespace)?;
        let client = &self.metastore.client;
        let names = client.get_all_tables(name).await.map_err(hive_error)?;
        let mut idents = Vec::new();
        for names in names.chunks(TABLES_PER_REQUEST) {
            let tables = client.get_table_objects_by_name(name, names).await;
            let tables = tables.map_err(hive_error)?.into_iter();
            idents.extend(tables.filter_map(|table| {
                let is_view = is_iceberg_view(&table);
                if only_iceberg || refusal(&table).is_some() {
                    check_kind(&table, is_view).ok()?;
                }
                let ident = TableIdent::new(namespace.clone(), table.table_name);
                Some((ident, is_view))
            }));
        }
        Ok(idents)
    }

    async fn list_only(
        &self,
        namespace: &NamespaceIdent,
        are_views: bool,
    ) -> Result<Vec<TableIdent>> {
        let listed = self.list(namespace, true).await?.into_iter();
        let listed = listed.filter(|(_, is_view)| *is_view == are_views);
        Ok(listed.map(|(ident, _)| ident).collect())
    }

    /// Runs a change to its end, even if the query that made it is cancelled: it can hold a lock.
    async fn run<T: Send + 'static>(
        &self,
        change: impl std::future::Future<Output = T> + Send + 'static,
    ) -> Result<T> {
        self.service_runtime.spawn(change).await.map_err(|e| {
            Error::new(
                ErrorKind::Unexpected,
                "A change in the Hive Metastore was interrupted",
            )
            .with_source(e)
        })
    }

    /// Adds a table for metadata that is already written, by this call if `is_new`.
    async fn add_table(
        &self,
        ident: &TableIdent,
        metadata: &TableMetadata,
        metadata_location: &str,
        is_new: bool,
    ) -> std::result::Result<(), Refused> {
        let (database, name) = names(ident)?;
        let owner = &self.metastore.user;
        let table = hive_table(database, name, owner, metadata, metadata_location);
        let metastore = self.metastore.clone();
        self.run(async move { metastore.create(table, is_new).await })
            .await
            .map_err(Refused::Unknown)?
    }
}

impl HiveCatalog {
    /// Removes the new metadata file of a view if the metastore didn't take it.
    async fn settle_view(
        &self,
        changed: Result<std::result::Result<(), Refused>>,
        location: &str,
    ) -> Result<()> {
        let refused = match changed {
            Ok(Ok(())) => return Ok(()),
            Ok(Err(refused)) => refused,
            Err(e) => Refused::Unknown(e),
        };
        if matches!(refused, Refused::Surely(_)) {
            discard_metadata(&self.file_io, location).await;
        }
        Err(refused.into())
    }
}

/// A table as `load_any_table` finds it.
pub enum AnyTable {
    Iceberg(Table),
    Other(Box<HiveTable>),
}

fn names(ident: &TableIdent) -> Result<(&str, &str)> {
    Ok((database(ident.namespace())?, ident.name()))
}

fn database(namespace: &NamespaceIdent) -> Result<&str> {
    match namespace.as_ref().as_slice() {
        [database] => Ok(database),
        _ => Err(Error::new(
            // Hive can't have it, so it doesn't exist.
            ErrorKind::NamespaceNotFound,
            format!(
                "Namespace {} does not exist: Hive has no namespaces inside others",
                namespace
            ),
        )),
    }
}

fn hive_error(error: hive_metastore::Error) -> Error {
    Error::new(ErrorKind::Unexpected, format!("Hive Metastore: {}", error))
}

/// The error for a request about something that has to exist.
fn missing(error: hive_metastore::Error, kind: ErrorKind, name: impl fmt::Display) -> Error {
    if error.is_not_found() {
        return Error::new(kind, format!("{} does not exist", name));
    }
    hive_error(error)
}

fn is_iceberg(table: &HiveTable) -> bool {
    table
        .parameters
        .get(TABLE_TYPE)
        .is_some_and(|table_type| table_type.eq_ignore_ascii_case(ICEBERG))
}

/// What a table says about locks, if it does.
fn table_locks(metadata: &TableMetadata) -> Option<bool> {
    let enabled = metadata.properties().get(TABLE_LOCK_ENABLED);
    enabled.map(|v| v.eq_ignore_ascii_case("true"))
}

fn metadata_location(table: &HiveTable) -> Option<&String> {
    table.parameters.get(METADATA_LOCATION)
}

fn is_iceberg_view(table: &HiveTable) -> bool {
    let table_type = table.parameters.get(TABLE_TYPE);
    table_type.is_some_and(|t| t.eq_ignore_ascii_case(ICEBERG_VIEW))
}

/// Refuses everything but Iceberg tables, or Iceberg views if `is_view`.
fn check_kind(table: &HiveTable, is_view: bool) -> Result<()> {
    let (database, name) = (&table.db_name, &table.table_name);
    if is_iceberg_view(table) != is_view {
        let kind = if is_view {
            "not an Iceberg view"
        } else {
            "a view"
        };
        return Err(Error::new(
            ErrorKind::TableNotFound,
            format!("{}.{} is {}", database, name, kind),
        ));
    }
    if !is_view && !is_iceberg(table) {
        return Err(Error::new(
            ErrorKind::FeatureUnsupported,
            format!("Table {}.{} is not an Iceberg table", database, name),
        ));
    }
    Ok(())
}

/// Whether a change that failed can still have been made.
enum Refused {
    /// It was not.
    Surely(Error),
    Unknown(Error),
}

impl From<Error> for Refused {
    fn from(error: Error) -> Self {
        Self::Surely(error)
    }
}

impl From<Refused> for Error {
    fn from(refused: Refused) -> Self {
        match refused {
            Refused::Surely(e) | Refused::Unknown(e) => e,
        }
    }
}

fn conflict(database: &str, name: &str, reason: &str) -> Error {
    let message = format!("Table {}.{} {}", database, name, reason);
    Error::new(ErrorKind::CatalogCommitConflicts, message).with_retryable(true)
}

fn changed_by_another(database: &str, name: &str) -> Error {
    conflict(database, name, "was changed by another commit")
}

#[derive(Clone)]
struct Metastore {
    client: Client,
    file_io: FileIO,
    user: String,
    locks: bool,
}

impl Metastore {
    async fn any_table(&self, database: &str, name: &str) -> Result<HiveTable> {
        self.client.get_table(database, name).await.map_err(|e| {
            let ident = format!("Table {}.{}", database, name);
            missing(e, ErrorKind::TableNotFound, ident)
        })
    }

    async fn find(&self, database: &str, name: &str, is_view: bool) -> Result<HiveTable> {
        let table = self.any_table(database, name).await?;
        check_kind(&table, is_view)?;
        Ok(table)
    }

    async fn create(&self, table: HiveTable, is_new: bool) -> std::result::Result<(), Refused> {
        let Err(error) = self.client.create_table(&table).await else {
            return Ok(());
        };
        let (database, name) = (&table.db_name, &table.table_name);
        let is_uncertain = error.is_uncertain();
        let refused = if error.is_already_exists() {
            let exists = Error::new(
                ErrorKind::TableAlreadyExists,
                format!("Table {}.{} already exists", database, name),
            );
            if !is_new {
                return Err(Refused::Surely(exists));
            }
            exists
        } else {
            hive_error(error)
        };
        self.settle(&table, is_uncertain, refused).await
    }

    /// Looks if a change was made in spite of an error. Its answer can get lost, and metastores
    /// repeat what failed in their database, so that they refuse what they have already done.
    async fn settle(
        &self,
        changed: &HiveTable,
        is_uncertain: bool,
        refused: Error,
    ) -> std::result::Result<(), Refused> {
        match self.has_change(changed).await {
            Ok(true) => Ok(()),
            // A request without an answer can still be under way.
            Ok(false) if !is_uncertain => Err(Refused::Surely(refused)),
            Ok(false) => Err(Refused::Unknown(refused)),
            // Not one that can be retried, because the change can be there.
            Err(e) => {
                log::warn!("Can't look up a change in the Hive Metastore: {}", e);
                Err(Refused::Unknown(refused.with_retryable(false)))
            }
        }
    }

    /// Whether a table has the metadata of `changed`, or newer one that is based on it.
    async fn has_change(&self, changed: &HiveTable) -> Result<bool> {
        let (database, name) = (&changed.db_name, &changed.table_name);
        let table = match self.client.get_table(database, name).await {
            Ok(table) => table,
            Err(e) if e.is_not_found() => return Ok(false),
            Err(e) => return Err(hive_error(e)),
        };
        let (Some(current), Some(new)) = (metadata_location(&table), metadata_location(changed))
        else {
            return Ok(false);
        };
        let base = changed.parameters.get(PREVIOUS_METADATA_LOCATION);
        if current == new || Some(current) == base {
            return Ok(current == new);
        }
        if is_iceberg_view(&table) {
            // The metadata of views has no log. This finds only the change right before the current.
            return Ok(table.parameters.get(PREVIOUS_METADATA_LOCATION) == Some(new));
        }
        let metadata = TableMetadata::read_from(&self.file_io, current).await?;
        let mut log = metadata.metadata_log().iter();
        Ok(log.any(|entry| entry.metadata_file == *new))
    }

    /// Makes `new` the metadata of a table, if `base` still is.
    async fn commit(
        &self,
        database: String,
        name: String,
        base: String,
        new: String,
        columns: Vec<FieldSchema>,
        table_locks: Option<bool>,
    ) -> std::result::Result<(), Refused> {
        let change = |table: &mut HiveTable| {
            let parameters = &mut table.parameters;
            parameters.insert(METADATA_LOCATION.to_string(), new.clone());
            parameters.insert(PREVIOUS_METADATA_LOCATION.to_string(), base.clone());
            table.sd.columns = columns.clone();
        };
        self.alter(&database, &name, &base, false, table_locks, change)
            .await
    }

    /// Changes a table, or a view if `is_view`, while no other engine does.
    async fn alter(
        &self,
        database: &str,
        name: &str,
        base: &str,
        is_view: bool,
        table_locks: Option<bool>,
        change: impl FnOnce(&mut HiveTable),
    ) -> std::result::Result<(), Refused> {
        // As in Iceberg's own client, the setting of the table wins.
        if !table_locks.unwrap_or(self.locks) {
            let altered = self.alter_locked(database, name, base, is_view, false, change);
            return altered.await;
        }
        let lock_id = self.lock(database, name).await?;
        let altered = self.alter_locked(database, name, base, is_view, true, change);
        let altered = altered.await;
        match &altered {
            // If the change is still under way, it would undo the next one. The metastore releases
            // a lock that nobody renews.
            Err(Refused::Unknown(_)) => log::warn!(
                "Table {}.{} stays locked in Hive Metastore, because it's not known if a change was made",
                database,
                name
            ),
            _ => self.unlock(lock_id).await,
        }
        altered
    }

    async fn alter_locked(
        &self,
        database: &str,
        name: &str,
        base: &str,
        is_view: bool,
        is_locked: bool,
        change: impl FnOnce(&mut HiveTable),
    ) -> std::result::Result<(), Refused> {
        let mut table = self.find(database, name, is_view).await?;
        let Some(current) = metadata_location(&table).cloned() else {
            return Err(no_metadata_location(database, name).into());
        };
        if base != current {
            return Err(changed_by_another(database, name).into());
        }
        change(&mut table);
        let mut context = EnvironmentContext::default();
        // Otherwise the metastore lists all files of the table.
        context
            .properties
            .insert(DO_NOT_UPDATE_STATS.to_string(), "true".to_string());
        let mut request =
            AlterTableRequest::builder(database, name, table.clone()).environment_context(context);
        // Not all databases of a metastore can check it, so it's not sent if the lock is enough.
        if !is_locked {
            request = request.expected_parameter(METADATA_LOCATION, current);
        }
        let mut altered = self.client.alter_table_req(&request.build()).await;
        if altered.as_ref().is_err_and(|e| e.is_unsupported()) {
            // Before Hive 4 only the lock keeps two commits apart.
            if !is_locked {
                return Err(Refused::Surely(Error::new(
                    ErrorKind::FeatureUnsupported,
                    format!(
                        "Table {}.{} can't be changed without a lock, because the Hive Metastore is older than version 4",
                        database, name
                    ),
                )));
            }
            // The client's older call has no context. Hive 3 takes this from the table too, and
            // removes it there.
            table
                .parameters
                .insert(DO_NOT_UPDATE_STATS.to_string(), "true".to_string());
            altered = self.client.alter_table(database, name, &table).await;
        }
        let Err(error) = altered else {
            return Ok(());
        };
        let is_uncertain = error.is_uncertain();
        let message = error.server_error().map_or("", |e| e.message());
        let refused = if message.contains("The table has been modified") {
            changed_by_another(database, name)
        } else {
            hive_error(error)
        };
        self.settle(&table, is_uncertain, refused).await
    }

    /// Waits for the lock that all engines take to change a table.
    async fn lock(&self, database: &str, name: &str) -> std::result::Result<i64, Refused> {
        let component = LockComponent::builder(LockType::EXCLUSIVE, LockLevel::TABLE, database)
            .table_name(name)
            .build();
        let agent = format!("Cube Store {}", Uuid::new_v4().to_simple());
        let host = std::env::var("HOSTNAME").unwrap_or_else(|_| "cubestore".to_string());
        let request = LockRequest::builder([component], &self.user, host)
            .agent_info(&agent)
            .build();
        let (lock_id, mut state) = match self.client.lock(&request).await {
            Ok(lock) => (lock.lock_id, lock.state),
            Err(e) => {
                let lost = match e.is_uncertain() {
                    true => self.lost_lock(database, name, &agent).await,
                    false => None,
                };
                lost.ok_or_else(|| hive_error(e))?
            }
        };
        let started = Instant::now();
        let mut pause = MIN_LOCK_POLL;
        loop {
            match state {
                LockState::ACQUIRED => return Ok(lock_id),
                LockState::WAITING => {}
                other => {
                    let reason = format!("can't be locked, the lock is {:?}", other);
                    return Err(conflict(database, name, &reason).into());
                }
            }
            if started.elapsed() >= LOCK_TIMEOUT {
                self.unlock(lock_id).await;
                // Not a conflict, because a rename would then wait as long again.
                let message = format!("Table {}.{} is locked by another commit", database, name);
                let error = Error::new(ErrorKind::Unexpected, message);
                return Err(error.with_retryable(true).into());
            }
            tokio::time::sleep(pause).await;
            pause = (pause * 2).min(MAX_LOCK_POLL);
            let check = CheckLockRequest::builder(lock_id).build();
            state = match self.client.check_lock(&check).await {
                Ok(lock) => lock.state,
                Err(e) => {
                    self.unlock(lock_id).await;
                    return Err(hive_error(e).into());
                }
            };
        }
    }

    /// A lock that the metastore has given in an answer that got lost. Nobody would release it.
    async fn lost_lock(&self, database: &str, name: &str, agent: &str) -> Option<(i64, LockState)> {
        // The metastore keeps names in lower case.
        let request = ShowLocksRequest::builder()
            .db_name(database.to_lowercase())
            .table_name(name.to_lowercase())
            .build();
        let shown = self.client.show_locks(&request).await;
        let shown = shown
            .map_err(|e| log::warn!("Can't look for a lock in Hive Metastore: {}", e))
            .ok()?;
        let mut locks = shown.locks.into_iter();
        let own = locks.find(|lock| lock.agent_info.as_deref() == Some(agent))?;
        Some((own.lock_id, own.state))
    }

    /// If this fails, the metastore releases the lock after some minutes.
    async fn unlock(&self, lock_id: i64) {
        if let Err(e) = self.client.unlock(&UnlockRequest::new(lock_id)).await {
            if !e.is_not_found() {
                log::warn!("Can't release lock {} in Hive Metastore: {}", lock_id, e);
            }
        }
    }
}

fn no_metadata_location(database: &str, name: &str) -> Error {
    Error::new(
        ErrorKind::DataInvalid,
        format!(
            "Table {}.{} has no {} in Hive Metastore",
            database, name, METADATA_LOCATION
        ),
    )
}

fn hive_table(
    database: &str,
    name: &str,
    owner: &str,
    metadata: &TableMetadata,
    metadata_location: &str,
) -> HiveTable {
    let columns = hive_columns(metadata.current_schema());
    let mut table = new_hive_table(database, name, owner, columns, metadata.location());
    table.table_type = "EXTERNAL_TABLE".to_string();
    table.parameters = [
        ("EXTERNAL", "TRUE".to_string()),
        (TABLE_TYPE, ICEBERG.to_string()),
        (METADATA_LOCATION, metadata_location.to_string()),
        ("uuid", metadata.uuid().to_string()),
    ]
    .into_iter()
    .map(|(name, value)| (name.to_string(), value))
    .collect();
    table
}

fn new_hive_table(
    database: &str,
    name: &str,
    owner: &str,
    columns: Vec<FieldSchema>,
    location: &str,
) -> HiveTable {
    let serde = "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe";
    let mut serde_info = SerDeInfo::default();
    serde_info.serialization_lib = serde.to_string();
    let storage = StorageDescriptor::builder()
        .columns(columns)
        .location(location)
        .input_format("org.apache.hadoop.mapred.FileInputFormat")
        .output_format("org.apache.hadoop.mapred.FileOutputFormat")
        .serde_info(serde_info)
        .build();
    let mut table = HiveTable::builder(database, name).sd(storage).build();
    table.owner = owner.to_string();
    table.create_time = i32::try_from(chrono::Utc::now().timestamp()).unwrap_or_default();
    table
}

/// Sets everything that the metastore keeps about a view, as Iceberg's own client does.
fn describe_view(table: &mut HiveTable, metadata: &ViewMetadata, location: &str) {
    let previous = metadata_location(table).cloned();
    table.sd.columns = hive_columns(metadata.current_schema());
    table.table_type = "VIRTUAL_VIEW".to_string();
    // Iceberg's client takes any dialect if there is no `hive`.
    let representations = metadata.current_version().representations().iter();
    let sql = representations.map(dialect_of).next().map(|(_, sql)| sql);
    table.view_original_text = sql.map(str::to_string);
    table.view_expanded_text = sql.map(str::to_string);
    let parameters = &mut table.parameters;
    parameters.remove(COMMENT);
    let properties = metadata.properties().iter();
    parameters.extend(properties.map(|(name, value)| (name.clone(), value.clone())));
    parameters.extend(
        [
            (TABLE_TYPE, ICEBERG_VIEW.to_string()),
            (METADATA_LOCATION, location.to_string()),
            ("uuid", metadata.uuid().to_string()),
        ]
        .map(|(name, value)| (name.to_string(), value)),
    );
    if let Some(previous) = previous {
        parameters.insert(PREVIOUS_METADATA_LOCATION.to_string(), previous);
    }
}

/// Columns as Hive shows them. Engines read the real ones from the metadata file.
fn hive_columns(schema: &Schema) -> Vec<FieldSchema> {
    let fields = schema.as_struct().fields().iter();
    fields
        .map(|field| {
            let mut column = FieldSchema::default();
            column.name = field.name.clone();
            column.field_type = hive_type(&field.field_type);
            column.comment = field.doc.clone();
            column
        })
        .collect()
}

fn hive_type(iceberg: &Type) -> String {
    let primitive = match iceberg {
        Type::Primitive(primitive) => primitive,
        Type::Struct(fields) => {
            let fields = fields.fields().iter();
            let fields = fields.map(|f| format!("{}:{}", f.name, hive_type(&f.field_type)));
            return format!("struct<{}>", fields.collect::<Vec<_>>().join(","));
        }
        Type::List(list) => return format!("array<{}>", hive_type(&list.element_field.field_type)),
        Type::Map(map) => {
            let key = hive_type(&map.key_field.field_type);
            return format!("map<{},{}>", key, hive_type(&map.value_field.field_type));
        }
        // Not known to Hive.
        _ => return "binary".to_string(),
    };
    match primitive {
        PrimitiveType::Boolean => "boolean",
        PrimitiveType::Int => "int",
        PrimitiveType::Long => "bigint",
        PrimitiveType::Float => "float",
        PrimitiveType::Double => "double",
        PrimitiveType::Date => "date",
        PrimitiveType::Timestamp | PrimitiveType::TimestampNs => "timestamp",
        PrimitiveType::Timestamptz | PrimitiveType::TimestamptzNs => {
            "timestamp with local time zone"
        }
        PrimitiveType::Decimal { precision, scale } => {
            return format!("decimal({},{})", precision, scale)
        }
        PrimitiveType::String | PrimitiveType::Uuid | PrimitiveType::Time => "string",
        _ => "binary",
    }
    .to_string()
}

fn namespace_properties(database: &Database) -> HashMap<String, String> {
    let mut properties: HashMap<_, _> = database.parameters.clone().into_iter().collect();
    for (name, value) in [
        (LOCATION, &database.location_uri),
        (COMMENT, &database.description),
    ] {
        if let Some(value) = value.as_ref().filter(|value| !value.is_empty()) {
            properties.insert(name.to_string(), value.clone());
        }
    }
    properties
}

fn set_namespace_properties(database: &mut Database, mut properties: HashMap<String, String>) {
    if let Some(location) = properties.remove(LOCATION) {
        database.location_uri = Some(location);
    }
    database.description = properties.remove(COMMENT);
    database.parameters = properties.into_iter().collect();
}

/// Databases can be in the local file system of the metastore.
fn is_shared_storage(location: &str) -> bool {
    Url::parse(location).is_ok_and(|url| {
        matches!(
            url.scheme(),
            "s3" | "s3a" | "s3n" | "gs" | "gcs" | "abfs" | "abfss" | "wasb" | "wasbs" | "hdfs"
        )
    })
}

/// Where the tables of a database go. `default` is the place for it in the warehouse of the source.
fn base_location(own: Option<String>, default: Option<String>) -> Option<String> {
    match own {
        Some(own) if is_shared_storage(&own) => Some(own),
        own => default.or(own),
    }
}

#[async_trait]
impl Catalog for HiveCatalog {
    async fn list_namespaces(
        &self,
        parent: Option<&NamespaceIdent>,
    ) -> Result<Vec<NamespaceIdent>> {
        if let Some(parent) = parent {
            self.get_namespace(parent).await?;
            return Ok(Vec::new());
        }
        let databases = self.metastore.client.get_all_databases().await;
        let databases = databases.map_err(hive_error)?;
        Ok(databases.into_iter().map(NamespaceIdent::new).collect())
    }

    async fn create_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> Result<Namespace> {
        let [name] = namespace.as_ref().as_slice() else {
            return Err(Error::new(
                ErrorKind::FeatureUnsupported,
                "Hive has no namespaces inside others",
            ));
        };
        let mut database = Database::builder(name).build();
        database.location_uri = self.database_location(name);
        set_namespace_properties(&mut database, properties);
        let created = self.metastore.client.create_database(&database).await;
        created.map_err(|e| match e.is_already_exists() {
            true => Error::new(
                ErrorKind::NamespaceAlreadyExists,
                format!("Namespace {} already exists", namespace),
            ),
            false => hive_error(e),
        })?;
        Ok(Namespace::with_properties(
            namespace.clone(),
            namespace_properties(&database),
        ))
    }

    async fn get_namespace(&self, namespace: &NamespaceIdent) -> Result<Namespace> {
        let name = database(namespace)?;
        let database = self.metastore.client.get_database(name).await;
        let database = database.map_err(|e| missing(e, ErrorKind::NamespaceNotFound, namespace))?;
        Ok(Namespace::with_properties(
            namespace.clone(),
            namespace_properties(&database),
        ))
    }

    async fn namespace_exists(&self, namespace: &NamespaceIdent) -> Result<bool> {
        match self.get_namespace(namespace).await {
            Err(e) if e.kind() == ErrorKind::NamespaceNotFound => Ok(false),
            found => found.map(|_| true),
        }
    }

    async fn update_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> Result<()> {
        let name = database(namespace)?;
        let client = &self.metastore.client;
        let not_found = |e| missing(e, ErrorKind::NamespaceNotFound, namespace);
        let mut database = client.get_database(name).await.map_err(not_found)?;
        set_namespace_properties(&mut database, properties);
        client
            .alter_database(name, &database)
            .await
            .map_err(not_found)
    }

    async fn drop_namespace(&self, namespace: &NamespaceIdent) -> Result<()> {
        let name = database(namespace)?;
        let options = DropDatabaseOptions::new();
        let dropped = self.metastore.client.drop_database(name, options).await;
        dropped.map_err(|e| {
            let is_used = e
                .server_error()
                .is_some_and(|e| e.name() == "InvalidOperationException");
            if is_used {
                return Error::new(ErrorKind::PreconditionFailed, hive_error(e).to_string());
            }
            missing(e, ErrorKind::NamespaceNotFound, namespace)
        })
    }

    async fn list_tables(&self, namespace: &NamespaceIdent) -> Result<Vec<TableIdent>> {
        self.list_only(namespace, false).await
    }

    async fn create_table(
        &self,
        namespace: &NamespaceIdent,
        mut creation: TableCreation,
    ) -> Result<Table> {
        let ident = TableIdent::new(namespace.clone(), creation.name.clone());
        let parent = self.get_namespace(namespace).await?;
        // Known before the file is written in most cases. The metastore checks it again.
        if self.table_exists(&ident).await? || self.view_exists(&ident).await? {
            return Err(Error::new(
                ErrorKind::TableAlreadyExists,
                format!("Table {} already exists", ident),
            ));
        }
        if creation.location.is_none() {
            creation.location = Some(self.new_table_location(&parent, &creation.name)?);
        }
        let (metadata, location) = write_new_metadata(&self.file_io, creation).await?;
        if let Err(refused) = self.add_table(&ident, &metadata, &location, true).await {
            if matches!(refused, Refused::Surely(_)) {
                discard_metadata(&self.file_io, &location).await;
            }
            return Err(refused.into());
        }
        self.table(ident, location, metadata)
    }

    async fn load_table(&self, table: &TableIdent) -> Result<Table> {
        let (database, name) = names(table)?;
        let found = self.metastore.find(database, name, false).await?;
        self.load_metadata(table, &found).await
    }

    async fn drop_table(&self, table: &TableIdent) -> Result<()> {
        let (database, name) = names(table)?;
        // Other tables of Hive are not Cube Store's to drop.
        self.metastore.find(database, name, false).await?;
        let client = &self.metastore.client;
        let dropped = client.drop_table(database, name, false).await;
        dropped.map_err(|e| missing(e, ErrorKind::TableNotFound, table))
    }

    async fn purge_table(&self, table: &TableIdent) -> Result<()> {
        purge(Arc::new(self.clone()), table).await
    }

    async fn table_exists(&self, table: &TableIdent) -> Result<bool> {
        let Ok((database, name)) = names(table) else {
            return Ok(false);
        };
        // Tables of other kinds have the name too, but Iceberg views are not tables.
        match self.metastore.client.get_table(database, name).await {
            Err(e) if e.is_not_found() => Ok(false),
            Err(e) => Err(hive_error(e)),
            Ok(table) => Ok(!is_iceberg_view(&table)),
        }
    }

    /// The files stay where they are, as the metastore doesn't move those of external tables.
    async fn rename_table(&self, src: &TableIdent, dest: &TableIdent) -> Result<()> {
        let (database, name) = names(src)?;
        let (new_database, new_name) = names(dest)?;
        self.get_namespace(dest.namespace()).await?;
        if self.table_exists(dest).await? {
            return Err(Error::new(
                ErrorKind::TableAlreadyExists,
                format!("Table {} already exists", dest),
            ));
        }
        let table = self.load_table(src).await?;
        let table_locks = table_locks(table.metadata());
        let base = table.metadata_location_result()?.to_string();
        let metastore = self.metastore.clone();
        let (database, name) = (database.to_string(), name.to_string());
        let (new_database, new_name) = (new_database.to_string(), new_name.to_string());
        let rename = async move {
            let change = |table: &mut HiveTable| {
                table.db_name = new_database;
                table.table_name = new_name;
            };
            metastore
                .alter(&database, &name, &base, false, table_locks, change)
                .await
        };
        self.run(rename).await?.map_err(Error::from)
    }

    async fn register_table(&self, table: &TableIdent, metadata_location: String) -> Result<Table> {
        let metadata = TableMetadata::read_from(&self.file_io, &metadata_location).await?;
        self.add_table(table, &metadata, &metadata_location, false)
            .await?;
        self.table(table.clone(), metadata_location, metadata)
    }

    async fn update_table(&self, commit: TableCommit) -> Result<Table> {
        let ident = commit.identifier().clone();
        let (database, name) = names(&ident)?;
        let current = self.load_table(&ident).await?;
        let staged = StagedCommit::write(commit, current, self.runtime.clone()).await?;
        let table_locks = table_locks(staged.metadata());
        let metastore = self.metastore.clone();
        let (database, name) = (database.to_string(), name.to_string());
        let (base, new) = (
            staged.base_location().to_string(),
            staged.location()?.to_string(),
        );
        let columns = hive_columns(staged.metadata().current_schema());
        let change = async move {
            let change = metastore.commit(database, name, base, new, columns, table_locks);
            change.await
        };
        let committed = match self.run(change).await {
            Ok(committed) => committed,
            Err(e) => Err(Refused::Unknown(e)),
        };
        match committed {
            Ok(()) => Ok(staged.finish().await),
            Err(refused) => {
                if matches!(refused, Refused::Surely(_)) {
                    staged.discard().await;
                }
                Err(refused.into())
            }
        }
    }
}

#[async_trait]
impl ViewCatalog for HiveCatalog {
    async fn list_views(&self, namespace: &NamespaceIdent) -> Result<Vec<TableIdent>> {
        self.list_only(namespace, true).await
    }

    fn list_with_tables<'a>(
        &'a self,
        namespace: &'a NamespaceIdent,
    ) -> Option<BoxFuture<'a, Result<Vec<(TableIdent, bool)>>>> {
        Some(self.list(namespace, false).boxed())
    }

    async fn load_view(&self, view: &TableIdent) -> Result<Option<ViewMetadata>> {
        let Ok((database, name)) = names(view) else {
            return Ok(None);
        };
        let found = match self.metastore.find(database, name, true).await {
            Err(e) if e.kind() == ErrorKind::TableNotFound => return Ok(None),
            found => found?,
        };
        let location =
            metadata_location(&found).ok_or_else(|| no_metadata_location(database, name))?;
        read_metadata(&self.file_io, location).await.map(Some)
    }

    async fn view_exists(&self, view: &TableIdent) -> Result<bool> {
        let Ok((database, name)) = names(view) else {
            return Ok(false);
        };
        match self.metastore.find(database, name, true).await {
            Err(e) if e.kind() == ErrorKind::TableNotFound => Ok(false),
            found => found.map(|_| true),
        }
    }

    async fn create_view(&self, view: &TableIdent, new: &NewView) -> Result<()> {
        let (database, name) = names(view)?;
        let parent = self.get_namespace(view.namespace()).await?;
        let metadata = new.create(view, self.new_table_location(&parent, name)?)?;
        let location = write_metadata(&self.file_io, &metadata, None).await?;
        let owner = &self.metastore.user;
        let mut table = new_hive_table(database, name, owner, Vec::new(), metadata.location());
        describe_view(&mut table, &metadata, &location);
        let metastore = self.metastore.clone();
        let created = self.run(async move { metastore.create(table, true).await });
        self.settle_view(created.await, &location).await
    }

    async fn replace_view(&self, view: &TableIdent, new: &NewView) -> Result<()> {
        let (database, name) = names(view)?;
        let found = self.metastore.find(database, name, true).await?;
        let base = metadata_location(&found)
            .cloned()
            .ok_or_else(|| no_metadata_location(database, name))?;
        let current = read_metadata(&self.file_io, &base).await?;
        let metadata = new.replace(view, current)?.0;
        let location = write_metadata(&self.file_io, &metadata, Some(&base)).await?;
        let metastore = self.metastore.clone();
        let (database, name, new) = (database.to_string(), name.to_string(), location.clone());
        let altered = self.run(async move {
            let change = |table: &mut HiveTable| describe_view(table, &metadata, &new);
            metastore
                .alter(&database, &name, &base, true, None, change)
                .await
        });
        self.settle_view(altered.await, &location).await
    }

    /// Keeps the files. The entry names the metadata file, and whoever wrote it could name one of
    /// another view without having the access to storage that this node has.
    async fn drop_view(&self, view: &TableIdent) -> Result<()> {
        let (database, name) = names(view)?;
        self.metastore.find(database, name, true).await?;
        let dropped = self.metastore.client.drop_table(database, name, false);
        let dropped = dropped.await;
        dropped.map_err(|e| missing(e, ErrorKind::TableNotFound, view))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use iceberg::spec::{ListType, MapType, NestedField, StructType};

    #[test]
    fn tables_go_to_the_location_of_the_database() {
        let default = "s3a://bucket/warehouse/x.db";
        for (own, expected) in [
            (Some("hdfs://nn:8020/x.db"), "hdfs://nn:8020/x.db"),
            (Some("s3a://other/x.db"), "s3a://other/x.db"),
            (Some("file:/hive/x.db"), default),
            (None, default),
        ] {
            let base = base_location(own.map(str::to_string), Some(default.to_string()));
            assert_eq!(base.as_deref(), Some(expected));
        }
        let local = Some("file:/hive/x.db".to_string());
        assert_eq!(base_location(local.clone(), None), local);
    }

    #[test]
    fn types_of_hive() {
        let decimal = Type::Primitive(PrimitiveType::Decimal {
            precision: 10,
            scale: 2,
        });
        let int = || Type::Primitive(PrimitiveType::Int);
        let list = Type::List(ListType::new(
            NestedField::list_element(4, int(), true).into(),
        ));
        let map = Type::Map(MapType::new(
            NestedField::map_key_element(5, Type::Primitive(PrimitiveType::String)).into(),
            NestedField::map_value_element(6, decimal.clone(), false).into(),
        ));
        let nested = Type::Struct(StructType::new(vec![
            NestedField::optional(1, "a", int()).into(),
            NestedField::optional(2, "b", list).into(),
            NestedField::optional(3, "c", map).into(),
        ]));
        assert_eq!(
            hive_type(&nested),
            "struct<a:int,b:array<int>,c:map<string,decimal(10,2)>>"
        );
        assert_eq!(hive_type(&decimal), "decimal(10,2)");
        for (primitive, expected) in [
            (PrimitiveType::Boolean, "boolean"),
            (PrimitiveType::Long, "bigint"),
            (PrimitiveType::Float, "float"),
            (PrimitiveType::Double, "double"),
            (PrimitiveType::Date, "date"),
            (PrimitiveType::Time, "string"),
            (PrimitiveType::Timestamp, "timestamp"),
            (PrimitiveType::TimestampNs, "timestamp"),
            (PrimitiveType::Timestamptz, "timestamp with local time zone"),
            (
                PrimitiveType::TimestamptzNs,
                "timestamp with local time zone",
            ),
            (PrimitiveType::Uuid, "string"),
            (PrimitiveType::Fixed(4), "binary"),
            (PrimitiveType::Binary, "binary"),
        ] {
            assert_eq!(hive_type(&Type::Primitive(primitive)), expected);
        }
    }
}
