//! An Iceberg REST catalog that keeps its tables in memory, for tests.

use iceberg::spec::{
    FormatVersion, TableMetadata, TableMetadataBuilder, UnboundPartitionSpec, ViewFormatVersion,
    ViewMetadata, ViewMetadataBuilder,
};
use iceberg::{TableCreation, TableRequirement, TableUpdate, ViewUpdate};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, Mutex};
use tokio::sync::{oneshot, Barrier};
use warp::http::{Method, StatusCode};
use warp::hyper::body::Bytes;
use warp::path::FullPath;
use warp::{Filter, Reply as _};

/// Separates the levels of a namespace in URLs.
const LEVEL_SEPARATOR: &str = "%1F";

struct Entry {
    metadata: TableMetadata,
    metadata_location: String,
}

type TableKey = (Vec<String>, String);

#[derive(Default)]
struct State {
    namespaces: BTreeMap<Vec<String>, HashMap<String, String>>,
    tables: BTreeMap<TableKey, Entry>,
    views: BTreeMap<TableKey, ViewMetadata>,
    /// Whether the list of tables has the views too, as in some catalogs.
    lists_views_as_tables: bool,
    /// Views that are sent with a version of the format that no client knows.
    unknown_views: HashSet<TableKey>,
    /// How many times each table was loaded.
    loads: HashMap<TableKey, usize>,
    /// How many of these found the table that the client has already.
    unchanged: usize,
    /// Commits to refuse with a conflict before accepting one.
    conflicts: usize,
    /// Refuse to drop tables.
    keep_tables: bool,
    /// Tells that the next commit is here, and when it can go on.
    held_commit: Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>,
    /// Where the next commits wait for each other, and how many of them still have to come.
    gathering: Option<(Arc<Barrier>, usize)>,
    /// Tables dropped with a request to delete their files, which stay here.
    purged: Vec<TableKey>,
    /// Statuses to refuse requests with, by path and query.
    refused: HashMap<String, StatusCode>,
    /// The next rename works, but its answer is an error.
    loses_rename: bool,
}

/// A commit that waits until this is dropped, see `hold_commit`.
pub struct HeldCommit {
    arrived: oneshot::Receiver<()>,
    _release: oneshot::Sender<()>,
}

impl HeldCommit {
    /// Waits until the statement read the table and sends its commit.
    pub async fn arrived(&mut self) {
        (&mut self.arrived).await.unwrap();
    }
}

struct Failure(StatusCode, &'static str, String);

impl Failure {
    fn no_table(key: &TableKey) -> Self {
        Failure(
            StatusCode::NOT_FOUND,
            "NoSuchTableException",
            format!("Table does not exist: {}.{}", key.0.join("."), key.1),
        )
    }

    fn table_exists(key: &TableKey) -> Self {
        Failure(
            StatusCode::CONFLICT,
            "AlreadyExistsException",
            format!("Table already exists: {}.{}", key.0.join("."), key.1),
        )
    }
}

impl<E: std::error::Error> From<E> for Failure {
    fn from(e: E) -> Self {
        Failure(
            StatusCode::INTERNAL_SERVER_ERROR,
            "TestCatalogFailure",
            e.to_string(),
        )
    }
}

type Reply = Result<Value, Failure>;

#[derive(Clone)]
pub struct CatalogServer {
    state: Arc<Mutex<State>>,
    warehouse: String,
}

impl CatalogServer {
    /// Serves on a free local port until the runtime stops. Returns the URL.
    pub fn start(warehouse: &Path) -> (Self, String) {
        let server = Self {
            state: Arc::new(Mutex::new(State::default())),
            warehouse: format!("file://{}", warehouse.display()),
        };
        let handler = server.clone();
        let route = warp::method()
            .and(warp::path::full())
            .and(warp::query::raw().or(warp::any().map(String::new)).unify())
            .and(warp::header::optional::<String>("if-none-match"))
            .and(warp::body::bytes())
            .then(
                move |method: Method,
                      path: FullPath,
                      query: String,
                      etag: Option<String>,
                      body: Bytes| {
                    let handler = handler.clone();
                    async move {
                        let path = path.as_str();
                        handler.reply(&method, path, &query, etag, &body).await
                    }
                },
            );
        let (address, serving) = warp::serve(route).bind_ephemeral(([127, 0, 0, 1], 0));
        tokio::spawn(serving);
        (server, format!("http://{}", address))
    }

    pub fn loads(&self, namespace: &str, table: &str) -> usize {
        let key = (vec![namespace.to_string()], table.to_string());
        let state = self.state.lock().unwrap();
        state.loads.get(&key).copied().unwrap_or(0)
    }

    pub fn unchanged_loads(&self) -> usize {
        self.state.lock().unwrap().unchanged
    }

    pub fn purges(&self) -> usize {
        self.state.lock().unwrap().purged.len()
    }

    /// Adds a view as another engine writes it.
    pub fn add_view(
        &self,
        namespace: &str,
        name: &str,
        representations: &[(&str, &str)],
        columns: &[(&str, &str)],
        default_namespace: &[&str],
    ) {
        let fields = columns.iter().enumerate().map(
            |(i, (name, kind))| json!({"id": i + 1, "name": name, "type": kind, "required": false}),
        );
        let representations = representations
            .iter()
            .map(|(dialect, sql)| json!({"type": "sql", "dialect": dialect, "sql": sql}));
        let location = format!("{}/{}/{}", self.warehouse, namespace, name);
        let metadata = json!({
            "view-uuid": uuid::Uuid::new_v4(),
            "format-version": 1,
            "location": location,
            "current-version-id": 1,
            "versions": [{
                "version-id": 1,
                "timestamp-ms": 1767225600000_i64,
                "schema-id": 0,
                "summary": {},
                "representations": representations.collect::<Vec<_>>(),
                "default-namespace": default_namespace,
            }],
            "version-log": [{"timestamp-ms": 1767225600000_i64, "version-id": 1}],
            "schemas": [{"schema-id": 0, "type": "struct", "fields": fields.collect::<Vec<_>>()}],
            "properties": {},
        });
        let key = (vec![namespace.to_string()], name.to_string());
        let metadata = serde_json::from_value(metadata).unwrap();
        self.state.lock().unwrap().views.insert(key, metadata);
    }

    /// The catalog in which the engine that wrote the view looks for tables.
    pub fn set_default_catalog(&self, namespace: &str, view: &str, catalog: &str) {
        let key = (vec![namespace.to_string()], view.to_string());
        let mut state = self.state.lock().unwrap();
        let metadata = state.views.get_mut(&key).unwrap();
        let mut json = serde_json::to_value(&*metadata).unwrap();
        json["versions"][0]["default-catalog"] = json!(catalog);
        *metadata = serde_json::from_value(json).unwrap();
    }

    pub fn set_view_property(&self, namespace: &str, name: &str, property: (&str, &str)) {
        let key = (vec![namespace.to_string()], name.to_string());
        let mut state = self.state.lock().unwrap();
        let mut metadata = serde_json::to_value(&state.views[&key]).unwrap();
        metadata["properties"][property.0] = json!(property.1);
        let metadata = serde_json::from_value(metadata).unwrap();
        state.views.insert(key, metadata);
    }

    pub fn set_unknown_view(&self, namespace: &str, name: &str) {
        let key = (vec![namespace.to_string()], name.to_string());
        self.state.lock().unwrap().unknown_views.insert(key);
    }

    pub fn view(&self, namespace: &str, name: &str) -> Option<ViewMetadata> {
        let key = (vec![namespace.to_string()], name.to_string());
        self.state.lock().unwrap().views.get(&key).cloned()
    }

    /// Makes the next `count` commits fail as if another writer had committed first.
    pub fn fail_commits(&self, count: usize) {
        self.state.lock().unwrap().conflicts = count;
    }

    /// Makes dropping a table fail, or work again.
    pub fn keep_tables(&self, keep: bool) {
        self.state.lock().unwrap().keep_tables = keep;
    }

    /// Makes requests to `url`, a path with the query if there is one, fail with `status`.
    pub fn refuse(&self, url: &str, status: u16) {
        let status = StatusCode::from_u16(status).unwrap();
        let mut state = self.state.lock().unwrap();
        state.refused.insert(url.to_string(), status);
    }

    pub fn list_views_as_tables(&self, list: bool) {
        self.state.lock().unwrap().lists_views_as_tables = list;
    }

    /// Renames the next table and answers with an error.
    pub fn lose_rename(&self) {
        self.state.lock().unwrap().loses_rename = true;
    }

    pub fn accept_all(&self) {
        self.state.lock().unwrap().refused.clear();
    }

    /// Stops the next commit before the server takes it. Later ones, also of others, are not stopped.
    pub fn hold_commit(&self) -> HeldCommit {
        let (arrive, arrived) = oneshot::channel();
        let (_release, released) = oneshot::channel();
        self.state.lock().unwrap().held_commit = Some((arrive, released));
        HeldCommit { arrived, _release }
    }

    /// Makes the next `count` commits wait for each other, so that all start from the same snapshot.
    pub fn gather_commits(&self, count: usize) {
        self.state.lock().unwrap().gathering = Some((Arc::new(Barrier::new(count)), count));
    }

    async fn reply(
        &self,
        method: &Method,
        path: &str,
        query: &str,
        known: Option<String>,
        body: &[u8],
    ) -> warp::reply::Response {
        self.wait(method, path).await;
        let (status, body) = match self.handle(method, path, query, body) {
            Ok(value) => (StatusCode::OK, value),
            Err(Failure(code, kind, message)) => (
                code,
                json!({"error": {"message": message, "type": kind, "code": code.as_u16()}}),
            ),
        };
        let is_table = method == Method::GET && path.contains("/tables/");
        let location = body["metadata-location"].as_str().filter(|_| is_table);
        let etag = location.map(|location| format!("\"{}\"", location));
        if etag.is_some() && etag == known {
            self.state.lock().unwrap().unchanged += 1;
            return StatusCode::NOT_MODIFIED.into_response();
        }
        let reply = warp::reply::with_status(warp::reply::json(&body), status);
        match etag {
            Some(etag) => warp::reply::with_header(reply, "etag", etag).into_response(),
            None => reply.into_response(),
        }
    }

    /// Before the server takes a request, so that others go on in the meantime.
    async fn wait(&self, method: &Method, path: &str) {
        if method != Method::POST || !path.contains("/tables/") {
            return;
        }
        let (held, barrier) = {
            let mut state = self.state.lock().unwrap();
            let barrier = state.gathering.take().map(|(barrier, missing)| {
                if missing > 1 {
                    state.gathering = Some((barrier.clone(), missing - 1));
                }
                barrier
            });
            (state.held_commit.take(), barrier)
        };
        if let Some((arrive, released)) = held {
            // Both are errors when the test dropped its end, which lets the commit go on.
            let _ = arrive.send(());
            let _ = released.await;
        }
        if let Some(barrier) = barrier {
            barrier.wait().await;
        }
    }

    fn handle(&self, method: &Method, path: &str, query: &str, body: &[u8]) -> Reply {
        let url = [path, query].join(if query.is_empty() { "" } else { "?" });
        if let Some(status) = self.state.lock().unwrap().refused.get(&url) {
            return Err(Failure(*status, "RefusedByTest", url));
        }
        let path = path.trim_matches('/').split('/').collect::<Vec<_>>();
        let levels =
            |s: &str| -> Vec<String> { s.split(LEVEL_SEPARATOR).map(|l| l.to_string()).collect() };
        let mut state = self.state.lock().unwrap();
        match (method.as_str(), path.as_slice()) {
            ("GET", ["v1", "config"]) => Ok(json!({"defaults": {}, "overrides": {}})),
            ("GET", ["v1", "namespaces"]) => {
                let parent = query.split('&').find_map(|p| p.strip_prefix("parent="));
                let parent = parent.map(levels).unwrap_or_default();
                let children = state
                    .namespaces
                    .keys()
                    .filter(|n| n.len() == parent.len() + 1 && n.starts_with(&parent))
                    .collect::<Vec<_>>();
                Ok(json!({ "namespaces": children }))
            }
            ("POST", ["v1", "namespaces"]) => {
                let request: Value = serde_json::from_slice(body)?;
                let namespace = serde_json::from_value(request["namespace"].clone())?;
                if state.namespaces.contains_key(&namespace) {
                    return Err(Failure(
                        StatusCode::CONFLICT,
                        "AlreadyExistsException",
                        "Namespace already exists".to_string(),
                    ));
                }
                state.namespaces.insert(namespace, HashMap::new());
                Ok(json!({"namespace": request["namespace"], "properties": {}}))
            }
            (_, ["v1", "namespaces", namespace, ..])
                if !state.namespaces.contains_key(&levels(namespace)) =>
            {
                Err(Failure(
                    StatusCode::NOT_FOUND,
                    "NoSuchNamespaceException",
                    format!("Namespace does not exist: {}", namespace),
                ))
            }
            ("GET" | "HEAD", ["v1", "namespaces", namespace]) => {
                Ok(json!({"namespace": levels(namespace), "properties": {}}))
            }
            ("DELETE", ["v1", "namespaces", namespace]) => {
                state.namespaces.remove(&levels(namespace));
                Ok(json!({}))
            }
            ("POST", ["v1", "tables", "rename"]) => self.rename_table(&mut state, body),
            ("GET", ["v1", "namespaces", namespace, "tables"]) => {
                let namespace = levels(namespace);
                let views = state.views.keys().filter(|_| state.lists_views_as_tables);
                let tables = state.tables.keys().chain(views);
                let tables = tables.filter(|key| key.0 == namespace);
                let identifiers = tables
                    .map(|key| json!({"namespace": key.0, "name": key.1}))
                    .collect::<Vec<_>>();
                Ok(json!({ "identifiers": identifiers }))
            }
            ("POST", ["v1", "namespaces", namespace, "tables"]) => {
                self.create_table(&mut state, levels(namespace), body)
            }
            ("POST", ["v1", "namespaces", namespace, "register"]) => {
                self.register_table(&mut state, levels(namespace), body)
            }
            (method, ["v1", "namespaces", namespace, "tables", table]) => {
                let key = (levels(namespace), table.to_string());
                match method {
                    "GET" | "HEAD" => {
                        let entry = state
                            .tables
                            .get(&key)
                            .ok_or_else(|| Failure::no_table(&key))?;
                        let reply = load_result(entry);
                        *state.loads.entry(key).or_default() += 1;
                        Ok(reply)
                    }
                    "POST" => self.commit(&mut state, key, body),
                    "DELETE" => {
                        if state.keep_tables {
                            return Err(Failure(
                                StatusCode::FORBIDDEN,
                                "ForbiddenException",
                                "Dropping tables is not allowed".to_string(),
                            ));
                        }
                        if state.tables.remove(&key).is_none() {
                            return Err(Failure::no_table(&key));
                        }
                        if query.split('&').any(|p| p == "purgeRequested=true") {
                            state.purged.push(key);
                        }
                        Ok(json!({}))
                    }
                    _ => Err(not_found(method, &path)),
                }
            }
            ("GET", ["v1", "namespaces", namespace, "views"]) => {
                let namespace = levels(namespace);
                let views = state.views.keys().filter(|key| key.0 == namespace);
                // One view on each page
                let page = query.split('&').find_map(|p| p.strip_prefix("pageToken="));
                let page = page.map_or(0, |page| page.parse().unwrap());
                let next = (page + 1 < views.clone().count()).then(|| (page + 1).to_string());
                let identifiers = views
                    .skip(page)
                    .take(1)
                    .map(|key| json!({"namespace": key.0, "name": key.1}))
                    .collect::<Vec<_>>();
                Ok(json!({ "identifiers": identifiers, "next-page-token": next }))
            }
            ("POST", ["v1", "namespaces", namespace, "views"]) => {
                self.create_view(&mut state, levels(namespace), body)
            }
            (method, ["v1", "namespaces", namespace, "views", view]) => {
                let key = (levels(namespace), view.to_string());
                let current = state.views.get(&key).cloned();
                let current = current.ok_or_else(|| Failure::no_table(&key))?;
                match method {
                    "GET" => {
                        let mut result = load_view_result(&current);
                        if state.unknown_views.contains(&key) {
                            result["metadata"]["format-version"] = json!(9);
                        }
                        Ok(result)
                    }
                    "POST" => replace_view(&mut state, key, current, body),
                    "DELETE" => {
                        state.views.remove(&key);
                        Ok(json!({}))
                    }
                    _ => Err(not_found(method, &path)),
                }
            }
            (method, path) => Err(not_found(method, path)),
        }
    }

    fn create_view(&self, state: &mut State, namespace: Vec<String>, body: &[u8]) -> Reply {
        let mut request: Value = serde_json::from_slice(body)?;
        let name = request["name"].as_str().unwrap_or_default().to_string();
        let key = (namespace, name);
        if state.tables.contains_key(&key) || state.views.contains_key(&key) {
            return Err(Failure::table_exists(&key));
        }
        let metadata = ViewMetadataBuilder::new(
            format!("{}/{}/{}", self.warehouse, key.0.join("/"), key.1),
            serde_json::from_value(request["schema"].take())?,
            serde_json::from_value(request["view-version"].take())?,
            ViewFormatVersion::V1,
            serde_json::from_value(request["properties"].take())?,
        )?;
        let metadata = metadata.build()?.metadata;
        let reply = load_view_result(&metadata);
        state.views.insert(key, metadata);
        Ok(reply)
    }

    fn rename_table(&self, state: &mut State, body: &[u8]) -> Reply {
        let request: Value = serde_json::from_slice(body)?;
        let key = |name: &str| -> Result<TableKey, serde_json::Error> {
            let table = &request[name];
            Ok((
                serde_json::from_value(table["namespace"].clone())?,
                serde_json::from_value(table["name"].clone())?,
            ))
        };
        let (old, new) = (key("source")?, key("destination")?);
        if state.tables.contains_key(&new) {
            return Err(Failure(
                StatusCode::CONFLICT,
                "AlreadyExistsException",
                "Table already exists".to_string(),
            ));
        }
        let table = state
            .tables
            .remove(&old)
            .ok_or_else(|| Failure::no_table(&old))?;
        state.tables.insert(new, table);
        if std::mem::take(&mut state.loses_rename) {
            return Err(Failure(
                StatusCode::BAD_GATEWAY,
                "BadGateway",
                "The answer got lost".to_string(),
            ));
        }
        Ok(json!({}))
    }

    fn create_table(&self, state: &mut State, namespace: Vec<String>, body: &[u8]) -> Reply {
        let request: Value = serde_json::from_slice(body)?;
        let name = request["name"].as_str().unwrap_or_default().to_string();
        let key = (namespace, name.clone());
        if state.tables.contains_key(&key) || state.views.contains_key(&key) {
            return Err(Failure::table_exists(&key));
        }
        let mut properties: HashMap<String, String> = match &request["properties"] {
            Value::Null => HashMap::new(),
            properties => serde_json::from_value(properties.clone())?,
        };
        check_has_spec_id(&request["partition-spec"])?;
        let spec: Option<UnboundPartitionSpec> =
            serde_json::from_value(request["partition-spec"].clone())?;
        let location = match request["location"].as_str() {
            Some(location) => location.to_string(),
            None => format!("{}/{}/{}", self.warehouse, key.0.join("/"), name),
        };
        let version = match properties.remove("format-version").as_deref() {
            Some("1") => FormatVersion::V1,
            Some("2") => FormatVersion::V2,
            // Catalogs are free to choose another default.
            _ => FormatVersion::V3,
        };
        let creation = TableCreation::builder()
            .name(name)
            .location(location)
            .schema(serde_json::from_value(request["schema"].clone())?)
            .partition_spec_opt(spec)
            .properties(properties)
            .format_version(version)
            .build();
        let metadata = TableMetadataBuilder::from_table_creation(creation)?
            .build()?
            .metadata;
        let entry = new_entry(metadata, 0);
        let reply = load_result(&entry);
        state.tables.insert(key, entry);
        Ok(reply)
    }

    fn register_table(&self, state: &mut State, namespace: Vec<String>, body: &[u8]) -> Reply {
        let request: Value = serde_json::from_slice(body)?;
        let text = |key: &str| request[key].as_str().unwrap_or_default().to_string();
        let key = (namespace, text("name"));
        if state.tables.contains_key(&key) {
            return Err(Failure::table_exists(&key));
        }
        let metadata_location = text("metadata-location");
        let path = metadata_location.trim_start_matches("file://");
        let entry = Entry {
            metadata: serde_json::from_slice(&std::fs::read(path)?)?,
            metadata_location,
        };
        let reply = load_result(&entry);
        state.tables.insert(key, entry);
        Ok(reply)
    }

    fn commit(&self, state: &mut State, key: TableKey, body: &[u8]) -> Reply {
        let conflict =
            |message: String| Failure(StatusCode::CONFLICT, "CommitFailedException", message);
        if state.conflicts > 0 {
            state.conflicts -= 1;
            return Err(conflict("Another writer was faster".to_string()));
        }
        let mut request: Value = serde_json::from_slice(body)?;
        let requirements: Vec<TableRequirement> =
            serde_json::from_value(request["requirements"].take())?;
        for update in request["updates"].as_array().into_iter().flatten() {
            check_has_spec_id(&update["spec"])?;
        }
        let updates: Vec<TableUpdate> = serde_json::from_value(request["updates"].take())?;
        let entry = state
            .tables
            .get_mut(&key)
            .ok_or_else(|| Failure::no_table(&key))?;
        for requirement in requirements {
            requirement
                .check(Some(&entry.metadata))
                .map_err(|e| conflict(e.to_string()))?;
        }
        let mut builder = entry
            .metadata
            .clone()
            .into_builder(Some(entry.metadata_location.clone()));
        for update in updates {
            builder = update.apply(builder)?;
        }
        let version = entry.metadata.metadata_log().len() + 1;
        *entry = new_entry(builder.build()?.metadata, version);
        Ok(json!({
            "metadata-location": entry.metadata_location,
            "metadata": serde_json::to_value(&entry.metadata)?,
        }))
    }
}

fn replace_view(state: &mut State, key: TableKey, current: ViewMetadata, body: &[u8]) -> Reply {
    let conflict = |message: &str| {
        Failure(
            StatusCode::CONFLICT,
            "CommitFailedException",
            message.into(),
        )
    };
    if state.conflicts > 0 {
        state.conflicts -= 1;
        return Err(conflict("Another writer was faster"));
    }
    let mut request: Value = serde_json::from_slice(body)?;
    if request["requirements"][0]["uuid"] != json!(current.uuid()) {
        return Err(conflict("Another view has the name"));
    }
    let updates: Vec<ViewUpdate> = serde_json::from_value(request["updates"].take())?;
    let mut builder = current.into_builder();
    for update in updates {
        builder = match update {
            ViewUpdate::AddSchema { schema, .. } => builder.add_schema(schema),
            ViewUpdate::AddViewVersion { view_version } => builder.add_version(view_version)?,
            ViewUpdate::SetCurrentViewVersion { view_version_id } => {
                builder.set_current_version_id(view_version_id)?
            }
            ViewUpdate::SetProperties { updates } => builder.set_properties(updates)?,
            ViewUpdate::RemoveProperties { removals } => builder.remove_properties(&removals),
            update => return Err(conflict(&format!("Unexpected change: {:?}", update))),
        };
    }
    let metadata = builder.build()?.metadata;
    let reply = load_view_result(&metadata);
    state.views.insert(key, metadata);
    Ok(reply)
}

fn load_view_result(metadata: &ViewMetadata) -> Value {
    let location = format!("{}/metadata/view.metadata.json", metadata.location());
    json!({"metadata-location": location, "metadata": metadata, "config": {}})
}

/// As Iceberg's Java code, which catalogs are often made with.
fn check_has_spec_id(spec: &Value) -> Result<(), Failure> {
    if spec.is_null() || spec["spec-id"].is_i64() {
        return Ok(());
    }
    let message = "Cannot parse missing int: spec-id".to_string();
    Err(Failure(
        StatusCode::BAD_REQUEST,
        "BadRequestException",
        message,
    ))
}

fn not_found(method: &str, path: &[&str]) -> Failure {
    Failure(
        StatusCode::BAD_REQUEST,
        "UnsupportedOperationException",
        format!("Unsupported request: {} /{}", method, path.join("/")),
    )
}

/// Clients get the metadata from the catalog, but maintenance also looks at the files.
fn new_entry(metadata: TableMetadata, version: usize) -> Entry {
    let metadata_location = format!(
        "{}/metadata/{:05}-{}.metadata.json",
        metadata.location(),
        version,
        uuid::Uuid::new_v4()
    );
    let path = Path::new(metadata_location.trim_start_matches("file://"));
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, serde_json::to_vec(&metadata).unwrap()).unwrap();
    Entry {
        metadata,
        metadata_location,
    }
}

fn load_result(entry: &Entry) -> Value {
    json!({
        "metadata-location": entry.metadata_location,
        "metadata": entry.metadata,
        "config": {},
    })
}
