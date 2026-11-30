use datafusion::scalar::ScalarValue;
use log::trace;
use rand::Rng;
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, LazyLock, RwLock as RwLockSync, Weak,
    },
    time::{Duration, SystemTime},
};
use tokio_util::sync::CancellationToken;

use super::{server_manager::ServerManager, session_manager::SessionManager, AuthContextRef};
use crate::compile::engine::df::scan::CacheMode;
use crate::{
    compile::{
        DatabaseProtocol, DatabaseProtocolDetails, DatabaseVariable, DatabaseVariables,
        DatabaseVariablesToUpdate,
    },
    sql::{
        database_variables::postgres_default_session_variables, extended::PreparedStatement,
        temp_tables::TempTableManager,
    },
    transport::LoadRequestMeta,
    RWLockAsync,
};

#[derive(Debug, Clone)]
pub struct SessionProperties {
    user: Option<String>,
    database: Option<String>,
}

impl SessionProperties {
    pub fn new(user: Option<String>, database: Option<String>) -> Self {
        Self { user, database }
    }
}

static POSTGRES_DEFAULT_VARIABLES: LazyLock<DatabaseVariables> =
    LazyLock::new(postgres_default_session_variables);

#[derive(Debug)]
pub enum TransactionState {
    None,
    // Right now, it's 1 for all the time.
    Active(u64),
}

#[derive(Debug)]
pub enum QueryState {
    None,
    Active {
        query: String,
        cancel: CancellationToken,
    },
}

#[derive(Debug)]
pub struct SessionState {
    // connection id, immutable
    pub connection_id: u32,
    // Can be UUID or anything else. MDX uses UUID
    pub extra_id: Option<SessionExtraId>,
    // secret for this session
    pub secret: u32,
    // client ip, immutable
    pub client_ip: String,
    // client port, immutable
    pub client_port: u16,
    // client protocol, mysql/postgresql, immutable
    pub protocol: DatabaseProtocol,

    // session db variables
    variables: RwLockSync<Option<DatabaseVariables>>,
    // Changes with every SET, so a plan built under the previous settings can tell
    variables_version: AtomicU64,

    // session temporary tables
    temp_tables: Arc<TempTableManager>,

    properties: RwLockSync<SessionProperties>,

    // @todo Remove RWLock after split of Connection & SQLWorker
    // Context for Transport
    auth_context: RwLockSync<(Option<AuthContextRef>, SystemTime)>,
    // Used to reset user with SET ROLE NONE
    original_user: RwLockSync<Option<String>>,

    transaction: RwLockSync<TransactionState>,
    query: RwLockSync<QueryState>,

    // Extended Query
    pub statements: RWLockAsync<HashMap<String, PreparedStatement>>,

    auth_context_expiration: Duration,

    pub cache_mode: RwLockSync<Option<CacheMode>>,

    pub query_timezone: RwLockSync<Option<String>>,

    options: SessionOptions,
}

/// What a session is created with and keeps for its whole life
#[derive(Debug, Clone, Default)]
pub struct SessionOptions {
    /// Catalog tables exist for Postgres clients; other entry points can turn them off
    pub introspection_disabled: bool,
    /// Whether a data load that is still queued surfaces as a `Continue wait` error
    /// instead of being waited for
    pub throw_continue_wait: bool,
}

impl SessionState {
    pub fn new(
        connection_id: u32,
        extra_id: Option<SessionExtraId>,
        client_ip: String,
        client_port: u16,
        protocol: DatabaseProtocol,
        auth_context: Option<AuthContextRef>,
        auth_context_expiration: Duration,
        session_manager: Weak<SessionManager>,
    ) -> Self {
        Self::new_with_options(
            connection_id,
            extra_id,
            client_ip,
            client_port,
            protocol,
            auth_context,
            auth_context_expiration,
            session_manager,
            SessionOptions::default(),
        )
    }

    pub fn new_with_options(
        connection_id: u32,
        extra_id: Option<SessionExtraId>,
        client_ip: String,
        client_port: u16,
        protocol: DatabaseProtocol,
        auth_context: Option<AuthContextRef>,
        auth_context_expiration: Duration,
        session_manager: Weak<SessionManager>,
        options: SessionOptions,
    ) -> Self {
        let mut rng = rand::thread_rng();

        Self {
            connection_id,
            extra_id,
            secret: rng.gen(),
            client_ip,
            client_port,
            protocol,
            variables: RwLockSync::new(None),
            variables_version: AtomicU64::new(0),
            temp_tables: Arc::new(TempTableManager::new(session_manager)),
            properties: RwLockSync::new(SessionProperties::new(None, None)),
            auth_context: RwLockSync::new((auth_context, SystemTime::now())),
            original_user: RwLockSync::new(None),
            transaction: RwLockSync::new(TransactionState::None),
            query: RwLockSync::new(QueryState::None),
            statements: RWLockAsync::new(HashMap::new()),
            auth_context_expiration,
            cache_mode: RwLockSync::new(None),
            query_timezone: RwLockSync::new(None),
            options,
        }
    }

    pub fn introspection_disabled(&self) -> bool {
        self.options.introspection_disabled
    }

    pub fn throw_continue_wait(&self) -> bool {
        self.options.throw_continue_wait
    }

    pub fn is_in_transaction(&self) -> bool {
        let guard = self
            .transaction
            .read()
            .expect("failed to unlock transaction for is_in_transaction");

        match *guard {
            TransactionState::None => false,
            TransactionState::Active(_) => true,
        }
    }

    pub fn begin_transaction(&self) -> bool {
        let mut guard = self
            .transaction
            .write()
            .expect("failed to unlock transaction for begin_transaction");

        match *guard {
            TransactionState::None => {
                *guard = TransactionState::Active(1);

                true
            }
            TransactionState::Active(_) => false,
        }
    }

    pub fn cancel_query(&self) {
        let mut guard = self
            .query
            .write()
            .expect("failed to unlock query for cancel_query");

        match &*guard {
            QueryState::None => {
                trace!("cancel_query - QueryState::None");
            }
            QueryState::Active { cancel, .. } => {
                cancel.cancel();

                trace!("cancel_query - Ok");

                *guard = QueryState::None;
            }
        }
    }

    pub fn current_query(&self) -> Option<String> {
        let guard = self
            .query
            .read()
            .expect("failed to unlock query for current_query");

        match &*guard {
            QueryState::Active { query, .. } => Some(query.clone()),
            QueryState::None => None,
        }
    }

    pub fn has_current_query(&self) -> bool {
        let guard = self
            .query
            .read()
            .expect("failed to unlock query for has_current_query");

        match &*guard {
            QueryState::None => false,
            QueryState::Active { .. } => true,
        }
    }

    pub fn end_query(&self) {
        let mut guard = self
            .query
            .write()
            .expect("failed to unlock query for begin_query");

        match *guard {
            QueryState::Active { .. } => {
                *guard = QueryState::None;
            }
            QueryState::None => {}
        }
    }

    pub fn begin_query(&self, query: String) -> CancellationToken {
        let mut guard = self
            .query
            .write()
            .expect("failed to unlock query for begin_query");

        if let QueryState::Active { .. } = &*guard {
            trace!("Unable to begin new query while previous is still active.")
        };

        let cancel = CancellationToken::new();

        *guard = QueryState::Active {
            query,
            cancel: cancel.clone(),
        };

        cancel
    }

    pub fn end_transaction(&self) -> Option<u64> {
        let mut guard = self
            .transaction
            .write()
            .expect("failed to unlock transaction for checking end_transaction");

        if let TransactionState::Active(n) = *guard {
            *guard = TransactionState::None;

            Some(n)
        } else {
            None
        }
    }

    /// Clear object used for extend query protocol in Postgres
    /// This method is used in discard all
    pub async fn clear_extended(&self) {
        self.clear_prepared_statements().await;
    }

    pub async fn clear_prepared_statements(&self) {
        let mut statements_guard = self.statements.write().await;
        *statements_guard = HashMap::new();
    }

    pub fn user(&self) -> Option<String> {
        let guard = self
            .properties
            .read()
            .expect("failed to unlock properties for reading user");
        guard.user.clone()
    }

    pub fn set_user(&self, user: Option<String>) {
        let mut guard = self
            .properties
            .write()
            .expect("failed to unlock properties for writting user");
        guard.user = user;
    }

    pub fn original_user(&self) -> Option<String> {
        let guard = self
            .original_user
            .read()
            .expect("failed to unlock original_user for reading");
        guard.clone()
    }

    pub fn set_original_user(&self, user: Option<String>) {
        let mut guard = self
            .original_user
            .write()
            .expect("failed to unlock original_user for writing");
        if guard.is_none() {
            // Silently ignore writing original user if it's already set
            *guard = user;
        }
    }

    pub fn database(&self) -> Option<String> {
        let guard = self
            .properties
            .read()
            .expect("failed to unlock properties for reading database");
        guard.database.clone()
    }

    pub fn set_database(&self, database: Option<String>) {
        let mut guard = self
            .properties
            .write()
            .expect("failed to unlock properties for writting database");
        guard.database = database;
    }

    pub fn is_auth_context_expired(&self) -> bool {
        let guard = self
            .auth_context
            .read()
            .expect("failed to unlock auth_context for reading");
        let (_, created_at) = &*guard;
        let now = SystemTime::now();
        let duration = now.duration_since(*created_at).unwrap_or_default();
        duration > self.auth_context_expiration
    }

    pub fn auth_context(&self) -> Option<AuthContextRef> {
        let guard = self
            .auth_context
            .read()
            .expect("failed to unlock auth_context for reading");
        guard.0.clone()
    }

    pub fn set_auth_context(&self, auth_context: Option<AuthContextRef>) {
        let mut guard = self
            .auth_context
            .write()
            .expect("failed to auth_context properties for writting");
        *guard = (auth_context, SystemTime::now());
    }

    // TODO: Read without copy by holding acquired lock
    pub fn all_variables(&self) -> DatabaseVariables {
        let guard = self
            .variables
            .read()
            .expect("failed to unlock variables for reading")
            .clone();

        match guard {
            Some(vars) => vars,
            _ => match &self.protocol {
                DatabaseProtocol::PostgreSQL => return POSTGRES_DEFAULT_VARIABLES.clone(),
                DatabaseProtocol::Extension(ext) => ext.get_session_default_variables(),
            },
        }
    }

    pub fn get_variable(&self, name: &str) -> Option<DatabaseVariable> {
        let guard = self
            .variables
            .read()
            .expect("failed to unlock variables for reading");

        match &*guard {
            Some(vars) => vars.get(name).cloned(),
            _ => match &self.protocol {
                DatabaseProtocol::PostgreSQL => POSTGRES_DEFAULT_VARIABLES.get(name).cloned(),
                DatabaseProtocol::Extension(ext) => ext.get_session_variable_default(name),
            },
        }
    }

    /// Changes whenever the session state a plan reads changes: its variables (time zone and
    /// cache mode among them) or its temporary tables
    pub fn planning_state(&self) -> (u64, u64) {
        (
            self.variables_version.load(Ordering::SeqCst),
            self.temp_tables.version(),
        )
    }

    pub fn set_variables(&self, variables: DatabaseVariablesToUpdate) {
        self.variables_version.fetch_add(1, Ordering::SeqCst);
        let mut to_override = false;
        let mut current_variables = self.all_variables();

        for new_var in variables.into_iter() {
            if let Some(current_var_value) = current_variables.get(&new_var.name) {
                if !current_var_value.readonly {
                    to_override = true;
                    current_variables.insert(new_var.name.clone(), new_var);
                }
            }
        }

        if to_override {
            let mut guard = self
                .variables
                .write()
                .expect("failed to unlock variables for writing");

            *guard = Some(current_variables);
        }
    }

    pub fn temp_tables(&self) -> Arc<TempTableManager> {
        Arc::clone(&self.temp_tables)
    }

    pub fn get_load_request_meta(&self, api_type: &str) -> LoadRequestMeta {
        let application_name = if let Some(var) = self.get_variable("application_name") {
            Some(var.value.to_string())
        } else {
            None
        };

        LoadRequestMeta::new(
            self.protocol.get_name().to_string(),
            api_type.to_string(),
            application_name,
        )
    }
}

pub type SessionExtraId = [u8; 16];

#[derive(Debug)]
pub struct Session {
    // Backref
    pub session_manager: Arc<SessionManager>,
    pub server: Arc<ServerManager>,
    // Props for execution queries
    pub state: Arc<SessionState>,
}

impl SessionState {
    /// A principal is user + security context: user names repeat across tenants and all
    /// `/v1/cubesql` sessions share one placeholder user, so without a context nothing matches.
    pub fn can_observe_session(&self, other: &SessionState) -> bool {
        if self.connection_id == other.connection_id {
            return true;
        }

        let Some(viewer) = self.auth_context() else {
            return false;
        };

        if viewer.superuser() {
            return true;
        }

        let Some(target) = other.auth_context() else {
            return false;
        };

        viewer.user().is_some()
            && viewer.security_context().is_some()
            && viewer.user() == target.user()
            && viewer.security_context() == target.security_context()
    }
}

/// Specific representation of session for PostgreSQL
#[derive(Debug)]
pub struct SessionStatActivity {
    pub oid: u32,
    pub datname: Option<String>,
    pub pid: u32,
    pub leader_pid: Option<u32>,
    pub usesysid: Option<u32>,
    pub usename: Option<String>,
    pub application_name: Option<String>,
    pub client_addr: Option<String>,
    pub client_hostname: Option<String>,
    pub client_port: Option<u16>,
    pub query: Option<String>,
}

impl SessionStatActivity {
    /// Hides what PostgreSQL hides from a role that may not observe the backend
    pub fn insufficient_privilege(self) -> Self {
        Self {
            client_addr: None,
            client_hostname: None,
            client_port: None,
            query: Some("<insufficient privilege>".to_string()),
            ..self
        }
    }
}

impl From<&Session> for SessionStatActivity {
    fn from(session: &Session) -> Self {
        let query = session.state.current_query();

        let application_name = if let Some(v) = session.state.get_variable("application_name") {
            match v.value {
                ScalarValue::Utf8(r) => r,
                _ => None,
            }
        } else {
            None
        };

        Self {
            oid: session.state.connection_id,
            datname: session.state.database(),
            pid: session.state.connection_id,
            leader_pid: None,
            usesysid: None,
            usename: session.state.user(),
            application_name,
            client_addr: Some(session.state.client_ip.clone()),
            client_hostname: None,
            client_port: Some(session.state.client_port),
            query,
        }
    }
}
