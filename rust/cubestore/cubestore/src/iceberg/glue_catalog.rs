use crate::iceberg::maintenance::{check_metadata_directory, is_earlier_metadata, purge};
use crate::iceberg::staged_commit::{discard_metadata, new_table_location};
use crate::iceberg::storage::with_outputs;
use async_trait::async_trait;
use iceberg::spec::TableMetadata;
use iceberg::table::Table;
use iceberg::{
    Catalog, Error, ErrorKind, Namespace, NamespaceIdent, Result, TableCommit, TableCreation,
    TableIdent,
};
use iceberg_catalog_glue::GlueCatalog;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// The library's client of AWS Glue, except that it writes and deletes files only where those of
/// the table belong.
#[derive(Debug, Clone)]
pub struct CubeGlueCatalog {
    pub catalog: Arc<GlueCatalog>,
    pub warehouse: String,
}

fn glue_location(database: Option<&str>, warehouse: &str, table: &TableIdent) -> String {
    let database = match database {
        Some(location) => location.to_string(),
        None => format!(
            "{}/{}.db",
            warehouse.trim_end_matches('/'),
            table.namespace().to_url_string()
        ),
    };
    new_table_location(&database, table.name())
}

/// After a commit that makes `new` of `metadata`, the library deletes the metadata files that the
/// table doesn't list anymore, wherever they are.
fn check_commit(metadata: &TableMetadata, current: &str, new: &TableMetadata) -> Result<()> {
    check_metadata_directory(metadata, current)?;
    let properties = new.table_properties();
    // With an invalid value, the library deletes nothing.
    if !matches!(properties.metadata_delete_after_commit_enabled(), Ok(true)) {
        return Ok(());
    }
    let kept = new.metadata_log().iter().map(|v| &v.metadata_file);
    let kept = kept.collect::<HashSet<_>>();
    let old = metadata.metadata_log().iter().map(|v| &v.metadata_file);
    let mut removed = old.filter(|path| !kept.contains(path));
    match removed.find(|path| !is_earlier_metadata(path, current)) {
        Some(path) => Err(Error::new(
            ErrorKind::PreconditionFailed,
            format!(
                "The table property write.metadata.delete-after-commit.enabled would delete {}, \
                 which is not a metadata file next to {}. Set the property to false",
                path, current
            ),
        )),
        None => Ok(()),
    }
}

impl CubeGlueCatalog {
    /// The library doesn't tell a missing table from other failures.
    async fn explain_missing<T>(&self, result: Result<T>, table: &TableIdent) -> Result<T> {
        match result {
            Err(e)
                if e.kind() == ErrorKind::Unexpected
                    && matches!(self.catalog.table_exists(table).await, Ok(false)) =>
            {
                Err(Error::new(
                    ErrorKind::TableNotFound,
                    format!("Table {} does not exist", table),
                ))
            }
            result => result,
        }
    }

    /// Deletes the metadata files of a refused commit, which the library leaves. A commit can also
    /// be refused because its request was repeated after the first one had succeeded.
    async fn discard_unused(&self, table: &TableIdent, written: Vec<String>) {
        let current = match self.load_table(table).await {
            Ok(current) => current,
            Err(e) => {
                log::warn!(
                    "Metadata files {:?} of {} can be unused: {}",
                    written,
                    table,
                    e
                );
                return;
            }
        };
        let log = current.metadata().metadata_log().iter();
        let used = log.map(|version| version.metadata_file.as_str());
        let used = used.chain(current.metadata_location());
        let used = used.collect::<HashSet<_>>();
        for path in written.iter().filter(|path| !used.contains(path.as_str())) {
            discard_metadata(current.file_io(), path).await;
        }
    }
}

#[async_trait]
impl Catalog for CubeGlueCatalog {
    async fn list_namespaces(
        &self,
        parent: Option<&NamespaceIdent>,
    ) -> Result<Vec<NamespaceIdent>> {
        self.catalog.list_namespaces(parent).await
    }

    async fn create_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> Result<Namespace> {
        self.catalog.create_namespace(namespace, properties).await
    }

    async fn get_namespace(&self, namespace: &NamespaceIdent) -> Result<Namespace> {
        self.catalog.get_namespace(namespace).await
    }

    async fn namespace_exists(&self, namespace: &NamespaceIdent) -> Result<bool> {
        self.catalog.namespace_exists(namespace).await
    }

    async fn update_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> Result<()> {
        self.catalog.update_namespace(namespace, properties).await
    }

    async fn drop_namespace(&self, namespace: &NamespaceIdent) -> Result<()> {
        self.catalog.drop_namespace(namespace).await
    }

    async fn list_tables(&self, namespace: &NamespaceIdent) -> Result<Vec<TableIdent>> {
        self.catalog.list_tables(namespace).await
    }

    async fn create_table(
        &self,
        namespace: &NamespaceIdent,
        mut creation: TableCreation,
    ) -> Result<Table> {
        // The library takes a directory that has just the name of the table, where others can have
        // files already.
        if creation.location.is_none() {
            let parent = self.get_namespace(namespace).await?;
            let database = parent.properties().get("location").map(String::as_str);
            let ident = TableIdent::new(namespace.clone(), creation.name.clone());
            creation.location = Some(glue_location(database, &self.warehouse, &ident));
        }
        self.catalog.create_table(namespace, creation).await
    }

    async fn load_table(&self, table: &TableIdent) -> Result<Table> {
        let loaded = self.catalog.load_table(table).await;
        self.explain_missing(loaded, table).await
    }

    async fn drop_table(&self, table: &TableIdent) -> Result<()> {
        let dropped = self.catalog.drop_table(table).await;
        self.explain_missing(dropped, table).await
    }

    async fn purge_table(&self, table: &TableIdent) -> Result<()> {
        purge(Arc::new(self.clone()), table).await
    }

    async fn table_exists(&self, table: &TableIdent) -> Result<bool> {
        self.catalog.table_exists(table).await
    }

    async fn rename_table(&self, src: &TableIdent, dest: &TableIdent) -> Result<()> {
        // The library removes the new name after any failure to remove the old one, also when only
        // the answer was lost. Then the table would have neither.
        let table = self.load_table(src).await?;
        let location = table.metadata_location_result()?.to_string();
        self.catalog.register_table(dest, location).await?;
        self.drop_table(src).await
    }

    async fn register_table(&self, table: &TableIdent, metadata_location: String) -> Result<Table> {
        self.catalog.register_table(table, metadata_location).await
    }

    async fn update_table(&self, mut commit: TableCommit) -> Result<Table> {
        let ident = commit.identifier().clone();
        let (updates, requirements) = (commit.take_updates(), commit.take_requirements());
        let commit = || {
            TableCommit::builder()
                .ident(ident.clone())
                .updates(updates.clone())
                .requirements(requirements.clone())
                .build()
        };
        let current = self.load_table(&ident).await?;
        // The commit itself can turn the deletion on, or off.
        let new = commit().apply(current.clone())?;
        check_commit(
            current.metadata(),
            current.metadata_location_result()?,
            new.metadata(),
        )?;
        let (updated, written) = with_outputs(self.catalog.update_table(commit())).await;
        if matches!(&updated, Err(e) if e.kind() == ErrorKind::CatalogCommitConflicts) {
            self.discard_unused(&ident, written).await;
        }
        updated
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::iceberg::alter::rename_table;
    use crate::iceberg::maintenance::tests::table;
    use crate::iceberg::storage::IcebergStorageFactory;
    use bytes::Bytes;
    use iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
    use iceberg::transaction::{ApplyTransactionAction, Transaction};
    use iceberg::CatalogBuilder;
    use iceberg_catalog_glue::GlueCatalogBuilder;
    use parking_lot::Mutex;
    use serde_json::{json, Value};
    use std::path::Path;
    use std::time::Duration;
    use tokio::time::Instant;
    use warp::http::{Response, StatusCode};
    use warp::Filter;

    /// What Glue answers to a change of a table.
    #[derive(Clone, Copy, PartialEq)]
    enum Update {
        Refused,
        /// The client sent it again after the first answer was lost.
        MadeAndRefused,
        Failed,
    }

    /// Has one database in a local directory.
    struct GlueServer {
        directory: String,
        tables: Mutex<HashMap<String, (Value, usize)>>,
        updates: Mutex<Vec<Update>>,
        deletes: Mutex<Vec<Update>>,
    }

    impl GlueServer {
        async fn start(directory: &Path) -> (Arc<Self>, CubeGlueCatalog) {
            let server = Arc::new(Self {
                directory: format!("file://{}", directory.display()),
                tables: Mutex::default(),
                updates: Mutex::default(),
                deletes: Mutex::default(),
            });
            let handler = server.clone();
            let route = warp::header::<String>("x-amz-target")
                .and(warp::body::bytes())
                .map(move |target: String, request: Bytes| {
                    let request = serde_json::from_slice(&request).unwrap();
                    let (status, body) = match handler.reply(&target, &request) {
                        Ok(body) => (StatusCode::OK, body),
                        Err(kind) => (StatusCode::BAD_REQUEST, json!({ "__type": kind })),
                    };
                    let response = Response::builder().status(status);
                    response.body(body.to_string()).unwrap()
                });
            let (address, serving) = warp::serve(route).bind_ephemeral(([127, 0, 0, 1], 0));
            tokio::spawn(serving);

            let uri = format!("http://{}", address);
            let properties = [
                ("uri", uri.as_str()),
                ("warehouse", &server.directory),
                ("region_name", "us-east-1"),
                ("aws_access_key_id", "key"),
                ("aws_secret_access_key", "secret"),
            ];
            let properties = properties.map(|(k, v)| (k.to_string(), v.to_string()));
            let storage = IcebergStorageFactory::new(true, vec!["*".to_string()], false);
            let catalog = GlueCatalogBuilder::default()
                .with_storage_factory(Arc::new(storage))
                .load("glue", HashMap::from(properties));
            let catalog = CubeGlueCatalog {
                catalog: Arc::new(catalog.await.unwrap()),
                warehouse: server.directory.clone(),
            };
            (server, catalog)
        }

        fn reply(&self, target: &str, request: &Value) -> std::result::Result<Value, &'static str> {
            let input = &request["TableInput"];
            let name = request["Name"].as_str().or(input["Name"].as_str());
            let name = name.unwrap_or_default().to_string();
            let mut tables = self.tables.lock();
            let version = tables.get(&name).map(|(_, version)| *version);
            match target.trim_start_matches("AWSGlue.") {
                "GetDatabase" => {
                    Ok(json!({ "Database": { "Name": "db", "LocationUri": self.directory } }))
                }
                "CreateTable" => {
                    tables.insert(name, (input.clone(), 0));
                    Ok(json!({}))
                }
                "GetTable" => {
                    let (table, version) = tables.get(&name).ok_or("EntityNotFoundException")?;
                    let mut table = table.clone();
                    table["VersionId"] = json!(version.to_string());
                    Ok(json!({ "Table": table }))
                }
                "DeleteTable" => {
                    match self.deletes.lock().pop() {
                        Some(Update::MadeAndRefused) => drop(tables.remove(&name)),
                        Some(_) => return Err("InvalidInputException"),
                        None => {}
                    }
                    tables.remove(&name).ok_or("EntityNotFoundException")?;
                    Ok(json!({}))
                }
                "UpdateTable" => {
                    let version = version.ok_or("EntityNotFoundException")?;
                    let update = self.updates.lock().pop();
                    match update {
                        Some(Update::Failed) => return Err("InternalServiceException"),
                        Some(Update::Refused) => return Err("ConcurrentModificationException"),
                        Some(Update::MadeAndRefused) | None => {}
                    }
                    tables.insert(name, (input.clone(), version + 1));
                    match update {
                        Some(_) => Err("ConcurrentModificationException"),
                        None => Ok(json!({})),
                    }
                }
                _ => Err("InvalidInputException"),
            }
        }
    }

    #[tokio::test]
    async fn missing_glue_tables_are_told_from_failures() {
        let directory = tempfile::tempdir().unwrap();
        let (_server, catalog) = GlueServer::start(directory.path()).await;
        let table = TableIdent::from_strs(["db", "missing"]).unwrap();
        for error in [
            catalog.load_table(&table).await.unwrap_err(),
            catalog.drop_table(&table).await.unwrap_err(),
            catalog.purge_table(&table).await.unwrap_err(),
        ] {
            assert_eq!(error.kind(), ErrorKind::TableNotFound, "{}", error);
            assert_eq!(error.message(), "Table db.missing does not exist");
        }
    }

    #[tokio::test]
    async fn refused_glue_commits_leave_no_metadata() {
        let directory = tempfile::tempdir().unwrap();
        let (server, catalog) = GlueServer::start(directory.path()).await;
        let name = TableIdent::from_strs(["db", "t"]).unwrap();
        let field = NestedField::optional(1, "n", Type::Primitive(PrimitiveType::Long));
        let schema = Schema::builder().with_fields([Arc::new(field)]).build();
        let creation = TableCreation::builder()
            .name("t".to_string())
            .schema(schema.unwrap())
            .build();
        let table = catalog.create_table(name.namespace(), creation).await;
        let location = table.unwrap().metadata().location().to_string();
        let metadata = format!("{}/metadata", location.trim_start_matches("file://"));
        let stored = || std::fs::read_dir(&metadata).unwrap().count();
        assert_eq!(stored(), 1);

        // How many versions of the metadata a commit adds that succeeds in the end.
        for (update, versions) in [(Update::Refused, 1), (Update::MadeAndRefused, 2)] {
            let before = stored();
            server.updates.lock().push(update);
            let table = catalog.load_table(&name).await.unwrap();
            let transaction = Transaction::new(&table);
            let set = transaction.update_table_properties();
            let set = set.set("commit.retry.min-wait-ms".to_string(), "1".to_string());
            let transaction = set.apply(transaction).unwrap();
            let table = transaction.commit(&catalog).await.unwrap();
            assert_eq!(stored(), before + versions);
            for version in table.metadata().metadata_log() {
                let file = &version.metadata_file;
                assert!(table.file_io().exists(file).await.unwrap(), "{}", file);
            }
        }

        // It may have been made, so its file stays.
        let before = stored();
        server.updates.lock().push(Update::Failed);
        let table = catalog.load_table(&name).await.unwrap();
        let transaction = Transaction::new(&table);
        let set = transaction.update_table_properties();
        let set = set.set("a".to_string(), "b".to_string());
        let transaction = set.apply(transaction).unwrap();
        transaction.commit(&catalog).await.unwrap_err();
        assert_eq!(stored(), before + 1);
    }

    #[tokio::test]
    async fn glue_tables_are_renamed() {
        let directory = tempfile::tempdir().unwrap();
        let (server, catalog) = GlueServer::start(directory.path()).await;
        let [old, new, third] =
            ["t", "u", "v"].map(|name| TableIdent::from_strs(["db", name]).unwrap());
        let field = NestedField::optional(1, "n", Type::Primitive(PrimitiveType::Long));
        let schema = Schema::builder().with_fields([Arc::new(field)]).build();
        let creation = TableCreation::builder()
            .name("t".to_string())
            .schema(schema.unwrap())
            .build();
        let created = catalog.create_table(old.namespace(), creation).await;
        let created = created.unwrap();
        let deadline = Instant::now() + Duration::from_secs(60);
        rename_table(&catalog, &created, &new, deadline)
            .await
            .unwrap();
        assert!(!catalog.table_exists(&old).await.unwrap());
        let renamed = catalog.load_table(&new).await.unwrap();
        assert_eq!(renamed.metadata(), created.metadata());
        assert_eq!(renamed.metadata_location(), created.metadata_location());
        let error = rename_table(&catalog, &renamed, &new, deadline)
            .await
            .unwrap_err();
        assert!(error.message.contains("already exists"), "{}", error);

        // The old name is gone, but the client only learns that it doesn't exist.
        server.deletes.lock().push(Update::MadeAndRefused);
        rename_table(&catalog, &renamed, &old, deadline)
            .await
            .unwrap();
        assert!(!catalog.table_exists(&new).await.unwrap());
        let renamed = catalog.load_table(&old).await.unwrap();
        assert_eq!(renamed.metadata_location(), created.metadata_location());

        // Without a clear answer both names stay.
        server.deletes.lock().push(Update::Failed);
        let error = rename_table(&catalog, &renamed, &third, deadline)
            .await
            .unwrap_err();
        assert!(error.message.contains("Check which"), "{}", error);
        for name in [&old, &third] {
            let table = catalog.load_table(name).await.unwrap();
            assert_eq!(table.metadata_location(), created.metadata_location());
        }
    }

    #[test]
    fn glue_tables_get_their_own_directory() {
        let table = TableIdent::from_strs(["sales", "orders"]).unwrap();
        for (database, directory) in [
            (None, "s3://b/warehouse/sales.db/orders-"),
            (Some("s3://b/other/"), "s3://b/other/orders-"),
        ] {
            let location = || glue_location(database, "s3://b/warehouse/", &table);
            assert!(location().starts_with(directory), "{}", location());
            assert_ne!(location(), location());
        }
    }

    #[tokio::test]
    async fn commits_stay_in_the_location_of_the_table() {
        let own = "s3://bucket/t/metadata/1.metadata.json";
        let other = "s3://other/t/metadata/1.metadata.json";
        let data = "s3://bucket/t/metadata/1-m0.avro";
        let table = table(&[1], &[(1, 1)]);
        // Lists `path` as an earlier file, and only as many of them as the properties keep.
        let changed = |metadata: &TableMetadata, path: &str, properties: &[(&str, &str)]| {
            let properties = properties
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()));
            let metadata = metadata.clone().into_builder(Some(path.to_string()));
            let metadata = metadata.set_properties(properties.collect()).unwrap();
            metadata.build().unwrap().metadata
        };
        let delete = ("write.metadata.delete-after-commit.enabled", "true");
        let invalid = ("write.metadata.delete-after-commit.enabled", "maybe");
        let keep_one = ("write.metadata.previous-versions-max", "1");
        let elsewhere = ("write.metadata.path", "s3://other/t/metadata");
        for (old, properties, current, expected) in [
            (own, &[delete, keep_one][..], own, true),
            (own, &[delete, keep_one], other, false),
            (other, &[delete, keep_one], own, false),
            (data, &[delete, keep_one], own, false),
            // The old file stays.
            (other, &[keep_one], own, true),
            (other, &[invalid, keep_one], own, true),
            (other, &[delete], own, true),
            (other, &[delete, keep_one, elsewhere], other, true),
            (own, &[delete, keep_one, elsewhere], other, false),
        ] {
            let metadata = changed(table.metadata(), old, properties);
            let new = changed(&metadata, current, &[]);
            let result = check_commit(&metadata, current, &new);
            assert_eq!(
                result.is_ok(),
                expected,
                "{} {:?} {}",
                old,
                properties,
                current
            );
        }

        // What counts are the properties that the commit leaves.
        let keep_all = ("write.metadata.previous-versions-max", "100");
        let keep = ("write.metadata.delete-after-commit.enabled", "false");
        for (before, change, expected) in [
            (&[][..], &[delete, keep_one][..], false),
            (&[delete, keep_all], &[keep_one], false),
            (&[delete], &[keep, keep_one], true),
        ] {
            let metadata = changed(table.metadata(), other, before);
            let new = changed(&metadata, own, change);
            let result = check_commit(&metadata, own, &new);
            assert_eq!(result.is_ok(), expected, "{:?} {:?}", before, change);
        }
    }
}
