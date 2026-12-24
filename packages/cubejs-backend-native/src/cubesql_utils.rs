use std::future::Future;
use std::net::SocketAddr;
use std::panic::AssertUnwindSafe;
use std::str::FromStr;
use std::sync::Arc;

use cubesql::compile::DatabaseProtocol;
use cubesql::config::ConfigObj;
use cubesql::sql::{Session, SessionManager};
use cubesql::CubeError;
use futures::FutureExt;

use crate::auth::NativeSQLAuthContext;
use crate::config::NodeCubeServices;

pub async fn create_session(
    services: &NodeCubeServices,
    native_auth_ctx: Arc<NativeSQLAuthContext>,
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
        .create_session(DatabaseProtocol::PostgreSQL, host, port, None)
        .await?;

    session
        .state
        .set_auth_context(Some(native_auth_ctx.clone()));

    Ok(session)
}

/// Turns a panic into an error, so the caller gets its reason instead of Neon's generic
/// rejection of a `Deferred` dropped by the unwinding task.
pub async fn catch_panic<T>(
    fut: impl Future<Output = Result<T, CubeError>>,
) -> Result<T, CubeError> {
    AssertUnwindSafe(fut)
        .catch_unwind()
        .await
        .unwrap_or_else(|payload| Err(CubeError::panic(payload)))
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
    let session_manager = services
        .injector()
        .get_service_typed::<SessionManager>()
        .await;
    let session = create_session(services, native_auth_ctx).await?;
    let connection_id = session.state.connection_id;

    // From now there's a session we should close before returning, as in `finally`
    let result = catch_panic(async { f(session).await }).await;

    session_manager.drop_session(connection_id).await;

    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_catch_panic() {
        let result: Result<(), _> = catch_panic(async {
            tokio::task::yield_now().await;
            panic!("planning failed")
        })
        .await;
        assert_eq!(
            result.unwrap_err().message,
            "Unexpected panic. Reason: planning failed"
        );

        let result: Result<(), _> =
            catch_panic(async { Err(CubeError::user("bad query".to_string())) }).await;
        assert_eq!(result.unwrap_err().message, "bad query");

        assert_eq!(catch_panic(async { Ok(1) }).await.unwrap(), 1);
    }
}
