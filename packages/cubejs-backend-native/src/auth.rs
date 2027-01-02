use async_trait::async_trait;
use cubesql::{
    di_service,
    sql::{
        AuthContext, AuthContextRef, AuthenticateResponse, SqlAuthService,
        SqlAuthServiceAuthenticateRequest,
    },
    transport::LoadRequestMeta,
    CubeError,
};
use log::trace;
use neon::prelude::*;
use serde::{Deserialize, Serialize};
use std::any::Any;
use std::sync::Arc;
use uuid::Uuid;

use crate::channel::call_js_with_channel_as_callback;
use crate::gateway::auth_service::GatewayContextToApiScopesResponse;
use crate::gateway::{
    GatewayAuthContext, GatewayAuthContextRef, GatewayAuthService, GatewayAuthenticateResponse,
    GatewayCheckAuthRequest,
};
use crate::transport::SessionContext;
use crate::utils::NonDebugInRelease;

#[derive(Debug)]
pub struct NodeBridgeAuthService {
    channel: Arc<Channel>,
    check_auth: Arc<Root<JsFunction>>,
    check_sql_auth: Arc<Root<JsFunction>>,
    context_to_api_scopes: Arc<Root<JsFunction>>,
}

pub struct NodeBridgeAuthServiceOptions {
    pub check_auth: Root<JsFunction>,
    pub check_sql_auth: Root<JsFunction>,
    pub context_to_api_scopes: Root<JsFunction>,
}

impl NodeBridgeAuthService {
    pub fn new(channel: Channel, options: NodeBridgeAuthServiceOptions) -> Self {
        Self {
            channel: Arc::new(channel),
            check_auth: Arc::new(options.check_auth),
            check_sql_auth: Arc::new(options.check_sql_auth),
            context_to_api_scopes: Arc::new(options.context_to_api_scopes),
        }
    }
}

#[derive(Debug, Serialize)]
pub struct TransportRequest {
    pub id: String,
    pub meta: Option<LoadRequestMeta>,
}

#[derive(Debug, Serialize)]
pub struct TransportAuthRequest {
    pub id: String,
    pub meta: LoadRequestMeta,
    pub protocol: String,
    pub method: String,
}

#[derive(Debug, Serialize)]
struct CheckSQLAuthTransportRequest {
    request: TransportAuthRequest,
    user: Option<String>,
    password: Option<String>,
    // The session so far, when it is authenticated again; absent on sign-in
    #[serde(skip_serializing_if = "Option::is_none")]
    session: Option<SessionContext>,
}

#[derive(Debug, Deserialize)]
struct CheckSQLAuthTransportResponse {
    password: Option<String>,
    superuser: bool,
    #[serde(rename = "securityContext", skip_serializing_if = "Option::is_none")]
    security_context: Option<serde_json::Value>,
    #[serde(rename = "skipPasswordCheck", skip_serializing_if = "Option::is_none")]
    skip_password_check: Option<bool>,
}

#[derive(Debug)]
pub struct NativeSQLAuthContext {
    pub user: Option<String>,
    pub superuser: bool,
    pub security_context: NonDebugInRelease<Option<serde_json::Value>>,
}

/// Reads a security context passed from JS as a JSON string; missing/null is
/// an unauthenticated call. A non-string throws rather than planning as if
/// there were no context, which would silently drop its filters.
pub fn parse_security_context_arg(
    cx: &mut FunctionContext,
    index: usize,
) -> NeonResult<Arc<NativeSQLAuthContext>> {
    let security_context: Option<serde_json::Value> = match cx.argument_opt(index) {
        None => None,
        Some(value) if value.is_a::<JsNull, _>(cx) || value.is_a::<JsUndefined, _>(cx) => None,
        Some(value) => {
            let raw = value
                .downcast::<JsString, _>(cx)
                .or_else(|_| cx.throw_error("Security context must be a JSON string"))?
                .value(cx);
            Some(raw.parse::<serde_json::Value>().or_else(|err| {
                cx.throw_error(format!("Security context is not valid JSON: {}", err))
            })?)
        }
    };

    Ok(Arc::new(NativeSQLAuthContext {
        user: Some(String::from("unknown")),
        superuser: false,
        security_context: NonDebugInRelease::from(security_context),
    }))
}

impl AuthContext for NativeSQLAuthContext {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn user(&self) -> Option<&String> {
        self.user.as_ref()
    }

    fn security_context(&self) -> Option<&serde_json::Value> {
        self.security_context.as_ref()
    }

    fn superuser(&self) -> bool {
        self.superuser
    }
}

#[async_trait]
impl SqlAuthService for NodeBridgeAuthService {
    async fn authenticate(
        &self,
        request: SqlAuthServiceAuthenticateRequest,
        user: Option<String>,
        password: Option<String>,
    ) -> Result<AuthenticateResponse, CubeError> {
        self.check_sql_auth(request, user, password, None).await
    }

    async fn reauthenticate(
        &self,
        request: SqlAuthServiceAuthenticateRequest,
        user: Option<String>,
        current: Option<AuthContextRef>,
    ) -> Result<AuthenticateResponse, CubeError> {
        let session = current.as_ref().map(|context| SessionContext {
            user: context.user().cloned(),
            superuser: context.superuser(),
            security_context: context.security_context().cloned(),
        });

        self.check_sql_auth(request, user, None, session).await
    }
}

impl NodeBridgeAuthService {
    async fn check_sql_auth(
        &self,
        request: SqlAuthServiceAuthenticateRequest,
        user: Option<String>,
        password: Option<String>,
        session: Option<SessionContext>,
    ) -> Result<AuthenticateResponse, CubeError> {
        trace!("[sql auth] Request ->");

        let request_id = Uuid::new_v4().to_string();

        let mut meta = LoadRequestMeta::new(
            request.protocol.clone(),
            "sql".to_string(),
            request.app_name,
        );
        meta.set_database(request.database);

        let extra = serde_json::to_string(&CheckSQLAuthTransportRequest {
            request: TransportAuthRequest {
                id: format!("{}-span-1", request_id),
                meta,
                protocol: request.protocol,
                method: request.method,
            },
            user: user.clone(),
            password: password.clone(),
            session,
        })?;
        let response: CheckSQLAuthTransportResponse = call_js_with_channel_as_callback(
            self.channel.clone(),
            self.check_sql_auth.clone(),
            Some(extra),
        )
        .await?;
        trace!("[sql auth] Request <- {:?}", response);

        Ok(AuthenticateResponse {
            context: Arc::new(NativeSQLAuthContext {
                user,
                superuser: response.superuser,
                security_context: NonDebugInRelease::from(response.security_context),
            }),
            password: response.password,
            skip_password_check: response.skip_password_check.unwrap_or(false),
        })
    }
}

#[derive(Debug, Serialize)]
struct CheckAuthTransportRequest {
    request: GatewayCheckAuthRequest,
    token: String,
}

#[derive(Debug, Deserialize)]
struct CheckAuthTransportResponse {
    #[serde(rename = "securityContext", skip_serializing_if = "Option::is_none")]
    security_context: Option<serde_json::Value>,
}

#[derive(Debug)]
pub struct NativeGatewayAuthContext {
    pub security_context: Option<serde_json::Value>,
}

impl GatewayAuthContext for NativeGatewayAuthContext {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn user(&self) -> Option<&String> {
        None
    }

    fn security_context(&self) -> Option<&serde_json::Value> {
        self.security_context.as_ref()
    }
}

#[derive(Debug, Serialize)]
struct ContextToApiScopesTransportRequest<'ref_auth_context> {
    security_context: &'ref_auth_context Option<serde_json::Value>,
}

type ContextToApiScopesTransportResponse = Vec<String>;

#[async_trait]
impl GatewayAuthService for NodeBridgeAuthService {
    async fn authenticate(
        &self,
        request: GatewayCheckAuthRequest,
        token: String,
    ) -> Result<GatewayAuthenticateResponse, CubeError> {
        trace!("[auth] Request ->");

        let extra = serde_json::to_string(&CheckAuthTransportRequest {
            request,
            token: token.clone(),
        })?;
        let response: CheckAuthTransportResponse = call_js_with_channel_as_callback(
            self.channel.clone(),
            self.check_auth.clone(),
            Some(extra),
        )
        .await?;
        trace!("[auth] Request <- {:?}", response);

        Ok(GatewayAuthenticateResponse {
            context: Arc::new(NativeGatewayAuthContext {
                security_context: response.security_context,
            }),
        })
    }

    async fn context_to_api_scopes(
        &self,
        auth_context: &GatewayAuthContextRef,
    ) -> Result<GatewayContextToApiScopesResponse, CubeError> {
        trace!("[context_to_api_scopes] Request ->");

        let native_auth = auth_context
            .as_any()
            .downcast_ref::<NativeGatewayAuthContext>()
            .expect("Unable to cast AuthContext to NativeGatewayAuthContext");

        let extra = serde_json::to_string(&ContextToApiScopesTransportRequest {
            security_context: &native_auth.security_context,
        })?;
        let response: ContextToApiScopesTransportResponse = call_js_with_channel_as_callback(
            self.channel.clone(),
            self.context_to_api_scopes.clone(),
            Some(extra),
        )
        .await?;
        trace!("[context_to_api_scopes] Request <- {:?}", response);

        Ok(GatewayContextToApiScopesResponse { scopes: response })
    }
}

di_service!(NodeBridgeAuthService, [SqlAuthService, GatewayAuthService]);

#[cfg(test)]
mod tests {
    use super::*;

    fn check_auth_payload(client_ip: Option<&str>) -> Result<String, CubeError> {
        Ok(serde_json::to_string(&CheckAuthTransportRequest {
            request: GatewayCheckAuthRequest {
                protocol: "xmla".to_string(),
                client_ip: client_ip.map(str::to_string),
            },
            token: "token".to_string(),
        })?)
    }

    #[test]
    fn check_auth_request_carries_client_ip() -> Result<(), CubeError> {
        assert_eq!(
            check_auth_payload(Some("127.0.0.1"))?,
            r#"{"request":{"protocol":"xmla","ip":"127.0.0.1"},"token":"token"}"#
        );

        Ok(())
    }

    #[test]
    fn check_auth_request_omits_unknown_client_ip() -> Result<(), CubeError> {
        assert_eq!(
            check_auth_payload(None)?,
            r#"{"request":{"protocol":"xmla"},"token":"token"}"#
        );

        Ok(())
    }
}
