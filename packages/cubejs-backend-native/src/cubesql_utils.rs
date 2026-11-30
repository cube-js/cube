use std::future::Future;
use std::net::SocketAddr;
use std::str::FromStr;
use std::sync::Arc;

use cubesql::compile::DatabaseProtocol;
use cubesql::config::ConfigObj;
use cubesql::sql::{Session, SessionManager, SessionOptions};
use cubesql::CubeError;

use crate::auth::NativeSQLAuthContext;
use crate::config::NodeCubeServices;

pub async fn create_session(
    services: &NodeCubeServices,
    native_auth_ctx: Arc<NativeSQLAuthContext>,
    options: SessionOptions,
) -> Result<Arc<Session>, CubeError> {
    let config = services
        .injector()
        .get_service_typed::<dyn ConfigObj>()
        .await;

    let session_manager = services
        .injector()
        .get_service_typed::<SessionManager>()
        .await;

    let (host, port) = match SocketAddr::from_str(
        config
            .postgres_bind_address()
            .as_deref()
            .unwrap_or("127.0.0.1:15432"),
    ) {
        Ok(addr) => (addr.ip().to_string(), addr.port()),
        Err(e) => {
            return Err(CubeError::internal(format!(
                "Failed to parse postgres_bind_address: {}",
                e
            )))
        }
    };

    let session = session_manager
        .create_session_with_options(DatabaseProtocol::PostgreSQL, host, port, None, options)
        .await?;

    session
        .state
        .set_auth_context(Some(native_auth_ctx.clone()));

    Ok(session)
}

pub async fn with_session<T, F, Fut>(
    services: &NodeCubeServices,
    native_auth_ctx: Arc<NativeSQLAuthContext>,
    f: F,
) -> Result<T, CubeError>
where
    F: FnOnce(Arc<Session>) -> Fut,
    Fut: Future<Output = Result<T, CubeError>>,
{
    with_session_options(services, native_auth_ctx, SessionOptions::default(), f).await
}

/// Options shared by the sessions of `/v1/cubesql` and `/v1/cubesql/params`, which plan
/// the same statement and so have to resolve the same tables
pub async fn rest_session_options(services: &NodeCubeServices) -> SessionOptions {
    let config = services
        .injector()
        .get_service_typed::<dyn ConfigObj>()
        .await;

    SessionOptions {
        introspection_disabled: !config.rest_introspection(),
        ..SessionOptions::default()
    }
}

pub async fn with_session_options<T, F, Fut>(
    services: &NodeCubeServices,
    native_auth_ctx: Arc<NativeSQLAuthContext>,
    options: SessionOptions,
    f: F,
) -> Result<T, CubeError>
where
    F: FnOnce(Arc<Session>) -> Fut,
    Fut: Future<Output = Result<T, CubeError>>,
{
    let session_manager = services
        .injector()
        .get_service_typed::<SessionManager>()
        .await;
    let session = create_session(services, native_auth_ctx, options).await?;
    let connection_id = session.state.connection_id;

    // From now there's a session we should close before returning, as in `finally`
    let result = { f(session).await };

    session_manager.drop_session(connection_id).await;

    result
}
