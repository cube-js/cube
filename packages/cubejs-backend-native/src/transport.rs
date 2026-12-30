use log::{debug, error, trace};
use neon::prelude::*;
use std::collections::HashMap;
use std::fmt::Display;

use crate::auth::NativeSQLAuthContext;
use crate::channel::{call_raw_js_with_channel_as_callback, NodeSqlGenerator, ValueFromJs};
use crate::node_obj_deserializer::JsValueDeserializer;
use crate::node_obj_serializer::NodeObjSerializer;
use crate::orchestrator::ResultWrapper;
use crate::{
    auth::TransportRequest, channel::call_js_with_channel_as_callback,
    stream::call_js_with_stream_as_callback,
};
use async_trait::async_trait;
use cubeorchestrator::query_result_transform::RequestResultData;
use cubesql::compile::engine::df::scan::{
    build_response_schema, convert_transport_response, transform_response, CacheMode, MemberField,
    RecordBatch, ResultMetadata, SchemaRef,
};
use cubesql::compile::engine::df::wrapper::SqlQuery;
use cubesql::transport::{
    SpanId, SqlGenerator, SqlResponse, TransportLoadRequestQuery, TransportLoadResponseColumnar,
    TransportMetaResponse, CUBE_STORE_DATA_SOURCE,
};
use cubesql::{
    di_service,
    sql::AuthContextRef,
    transport::{CubeStreamReceiver, LoadRequestMeta, MetaContext, TransportService},
    CubeError,
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use uuid::Uuid;

#[derive(Debug)]
pub struct NodeBridgeTransport {
    channel: Arc<Channel>,
    on_sql_api_load: Arc<Root<JsFunction>>,
    on_sql: Arc<Root<JsFunction>>,
    on_pre_aggregation_match: Arc<Root<JsFunction>>,
    on_meta: Arc<Root<JsFunction>>,
    log_load_event: Arc<Root<JsFunction>>,
    sql_generators: Arc<Root<JsFunction>>,
    can_switch_user_for_session: Arc<Root<JsFunction>>,
}

impl NodeBridgeTransport {
    pub fn new(
        channel: Channel,
        on_sql_api_load: Root<JsFunction>,
        on_sql: Root<JsFunction>,
        on_pre_aggregation_match: Root<JsFunction>,
        on_meta: Root<JsFunction>,
        log_load_event: Root<JsFunction>,
        sql_generators: Root<JsFunction>,
        can_switch_user_for_session: Root<JsFunction>,
    ) -> Self {
        Self {
            channel: Arc::new(channel),
            on_sql_api_load: Arc::new(on_sql_api_load),
            on_sql: Arc::new(on_sql),
            on_pre_aggregation_match: Arc::new(on_pre_aggregation_match),
            on_meta: Arc::new(on_meta),
            log_load_event: Arc::new(log_load_event),
            sql_generators: Arc::new(sql_generators),
            can_switch_user_for_session: Arc::new(can_switch_user_for_session),
        }
    }
}

#[derive(Debug, Serialize)]
pub(crate) struct SessionContext {
    pub(crate) user: Option<String>,
    pub(crate) superuser: bool,
    #[serde(rename = "securityContext", skip_serializing_if = "Option::is_none")]
    pub(crate) security_context: Option<serde_json::Value>,
}

#[derive(Debug, Serialize)]
struct CanSwitchUserForSessionRequest {
    session: SessionContext,
    user: String,
}

#[derive(Debug, Serialize)]
struct LoadRequest {
    request: TransportRequest,
    query: TransportLoadRequestQuery,
    #[serde(rename = "sqlQuery", skip_serializing_if = "Option::is_none")]
    sql_query: Option<(String, Vec<Option<String>>)>,
    // `sqlQuery` reads Cube Store pre-aggregations, so it runs on Cube Store, over the
    // rollups described in `preAggregations`
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    external: bool,
    #[serde(rename = "preAggregations", skip_serializing_if = "Option::is_none")]
    pre_aggregations: Option<Vec<serde_json::Value>>,
    // The watermark queries of the refresh groups whose params `sqlQuery` holds, collected
    // from the SQL generated for each Cube query it inlines, subqueries included
    #[serde(skip_serializing_if = "Option::is_none")]
    watermarks: Option<serde_json::Value>,
    // The time zone and schema `watermarks` were generated for
    #[serde(rename = "watermarkScope", skip_serializing_if = "Option::is_none")]
    watermark_scope: Option<serde_json::Value>,
    // For `sql`: whether Cube may answer with a query over a Cube Store pre-aggregation
    #[serde(
        rename = "disableExternalPreAggregations",
        skip_serializing_if = "Option::is_none"
    )]
    disable_external_pre_aggregations: Option<bool>,
    session: SessionContext,
    #[serde(rename = "memberToAlias", skip_serializing_if = "Option::is_none")]
    member_to_alias: Option<HashMap<String, String>>,
    #[serde(rename = "expressionParams", skip_serializing_if = "Option::is_none")]
    expression_params: Option<Vec<Option<String>>>,
    streaming: bool,
    #[serde(rename = "queryKey", skip_serializing_if = "Option::is_none")]
    query_key: Option<serde_json::Value>,
    #[serde(rename = "cacheMode", skip_serializing_if = "Option::is_none")]
    cache_mode: Option<CacheMode>,
}

/// The pre-aggregation descriptions a load has to carry for the orchestrator to build the
/// rollups its SQL reads and to swap their table names in
fn sql_query_pre_aggregations(sql_query: Option<&SqlQuery>) -> Option<Vec<serde_json::Value>> {
    sql_query
        .filter(|q| !q.pre_aggregations.is_empty())
        .map(|q| q.pre_aggregations.clone())
}

/// The watermark queries a load of pushed-down SQL has to carry for Cube to render its
/// refresh groups' params: those of every Cube query its SQL was generated for
/// and the scope they were generated for
async fn sql_query_watermarks(
    span_id: Option<&Arc<SpanId>>,
    sql_query: Option<&SqlQuery>,
) -> (Option<serde_json::Value>, Option<serde_json::Value>) {
    match (span_id, sql_query) {
        (Some(span_id), Some(_)) => (span_id.watermarks().await, span_id.watermark_scope().await),
        _ => (None, None),
    }
}

#[derive(Debug, Serialize)]
struct PreAggregationMatchRequest {
    request: TransportRequest,
    queries: Vec<TransportLoadRequestQuery>,
    session: SessionContext,
}

#[derive(Debug, Deserialize)]
struct PreAggregationMatchResponse {
    matches: Vec<bool>,
}

#[derive(Debug, Serialize)]
struct LogEvent {
    request: TransportRequest,
    session: SessionContext,
    event: String,
    properties: serde_json::Value,
}

#[derive(Debug, Serialize)]
struct MetaRequest {
    request: TransportRequest,
    session: SessionContext,
    #[serde(rename = "onlyCompilerId")]
    only_compiler_id: bool,
}

#[async_trait]
impl TransportService for NodeBridgeTransport {
    async fn meta(&self, ctx: AuthContextRef) -> Result<Arc<MetaContext>, CubeError> {
        trace!("[transport] Meta ->");

        let native_auth = ctx
            .as_any()
            .downcast_ref::<NativeSQLAuthContext>()
            .expect("Unable to cast AuthContext to NativeAuthContext");

        let request_id = Uuid::new_v4().to_string();
        let extra = serde_json::to_string(&MetaRequest {
            request: TransportRequest {
                id: format!("{}-span-1", request_id),
                meta: None,
            },
            session: SessionContext {
                user: native_auth.user.clone(),
                superuser: native_auth.superuser,
                security_context: native_auth.security_context.clone(),
            },
            only_compiler_id: false,
        })?;

        let response = call_js_with_channel_as_callback::<TransportMetaResponse>(
            self.channel.clone(),
            self.on_meta.clone(),
            Some(extra.clone()),
        )
        .await?;

        let channel = self.channel.clone();

        let (member_to_data_source, data_source_to_sql_generator, external_pre_aggregation_members) =
            call_raw_js_with_channel_as_callback(
                self.channel.clone(),
                self.sql_generators.clone(),
                extra,
                Box::new(|cx, v| Ok(cx.string(v).as_value(cx))),
                Box::new(move |cx, v| {
                    let obj = v
                        .downcast::<JsObject, _>(cx)
                        .map_err(|e| CubeError::internal(e.to_string()))?;

                    let member_to_data_source_obj = obj
                        .get::<JsObject, _, _>(cx, "memberToDataSource")
                        .map_cube_err("Can't cast memberToDataSource to object")?;
                    let member_to_data_source =
                        key_to_values(cx, member_to_data_source_obj, |cx, v| {
                            let res = v.downcast::<JsString, _>(cx).map_cube_err(
                                "Can't cast value to string in member_to_data_source",
                            )?;
                            Ok(res.value(cx))
                        })?;

                    let data_source_to_sql_generator_obj = obj
                        .get::<JsObject, _, _>(cx, "dataSourceToSqlGenerator")
                        .map_cube_err("Can't cast dataSourceToSqlGenerator to object")?;

                    let sql_generator_channel = channel.clone();
                    let mut data_source_to_sql_generator =
                        key_to_values(cx, data_source_to_sql_generator_obj, move |cx, v| {
                            let sql_generator_obj = Arc::new(
                                v.downcast::<JsObject, _>(cx)
                                    .map_cube_err(
                                        "Can't cast dataSourceToSqlGenerator value to object",
                                    )?
                                    .root(cx),
                            );
                            let res: Arc<dyn SqlGenerator + Send + Sync> =
                                Arc::new(NodeSqlGenerator::new(
                                    cx,
                                    sql_generator_channel.clone(),
                                    sql_generator_obj,
                                )?);
                            Ok(res)
                        })?;

                    // Cube Store is not a data source of the model, its generator is
                    // registered under a reserved name for SQL pushed down over rollups
                    let external_sql_generator = obj
                        .get_value(cx, "externalSqlGenerator")
                        .map_cube_err("Can't get externalSqlGenerator from sqlGenerators")?;
                    if let Ok(external_sql_generator) =
                        external_sql_generator.downcast::<JsObject, _>(cx)
                    {
                        let sql_generator_obj = Arc::new(external_sql_generator.root(cx));
                        let res: Arc<dyn SqlGenerator + Send + Sync> = Arc::new(
                            NodeSqlGenerator::new(cx, channel.clone(), sql_generator_obj)?,
                        );
                        data_source_to_sql_generator
                            .insert(CUBE_STORE_DATA_SOURCE.to_string(), res);
                    }

                    // The members of every external rollup, for the rewrite to plan scans
                    // over pre-aggregations only where one could match
                    let mut external_pre_aggregation_members: Vec<Vec<String>> = Vec::new();
                    let rollups = obj
                        .get_value(cx, "externalPreAggregationMembers")
                        .map_cube_err(
                            "Can't get externalPreAggregationMembers from sqlGenerators",
                        )?;
                    if let Ok(rollups) = rollups.downcast::<JsArray, _>(cx) {
                        for rollup in rollups
                            .to_vec(cx)
                            .map_cube_err("Can't read externalPreAggregationMembers")?
                        {
                            let members = rollup
                                .downcast::<JsArray, _>(cx)
                                .map_cube_err(
                                    "Can't cast externalPreAggregationMembers entry to array",
                                )?
                                .to_vec(cx)
                                .map_cube_err("Can't read externalPreAggregationMembers entry")?
                                .into_iter()
                                .map(|member| {
                                    Ok(member
                                        .downcast::<JsString, _>(cx)
                                        .map_cube_err(
                                            "Can't cast pre-aggregation member to string",
                                        )?
                                        .value(cx))
                                })
                                .collect::<Result<Vec<String>, CubeError>>()?;
                            external_pre_aggregation_members.push(members);
                        }
                    }

                    Ok((
                        member_to_data_source,
                        data_source_to_sql_generator,
                        external_pre_aggregation_members,
                    ))
                }),
            )
            .await?;

        #[cfg(debug_assertions)]
        trace!(
            "[transport] Meta <- {:?} {:?}",
            response.compiler_id,
            response
        );
        #[cfg(not(debug_assertions))]
        trace!("[transport] Meta <- {:?} <hidden>", response.compiler_id);

        let compiler_id = Uuid::parse_str(response.compiler_id.as_ref().ok_or_else(|| {
            CubeError::internal(format!("No compiler_id in response: {:?}", response))
        })?)
        .map_err(|e| {
            CubeError::internal(format!(
                "Can't parse compiler id: {:?} error: {}",
                response.compiler_id, e
            ))
        })?;
        Ok(Arc::new(
            MetaContext::new(
                response.cubes.unwrap_or_default(),
                member_to_data_source,
                data_source_to_sql_generator,
                compiler_id,
            )
            .with_external_pre_aggregation_members(external_pre_aggregation_members),
        ))
    }

    async fn compiler_id(&self, ctx: AuthContextRef) -> Result<Uuid, CubeError> {
        let native_auth = ctx
            .as_any()
            .downcast_ref::<NativeSQLAuthContext>()
            .expect("Unable to cast AuthContext to NativeAuthContext");

        let request_id = Uuid::new_v4().to_string();
        let extra = serde_json::to_string(&MetaRequest {
            request: TransportRequest {
                id: format!("{}-span-1", request_id),
                meta: None,
            },
            session: SessionContext {
                user: native_auth.user.clone(),
                superuser: native_auth.superuser,
                security_context: native_auth.security_context.clone(),
            },
            only_compiler_id: true,
        })?;
        let response = call_js_with_channel_as_callback::<TransportMetaResponse>(
            self.channel.clone(),
            self.on_meta.clone(),
            Some(extra.clone()),
        )
        .await?;

        let compiler_id = Uuid::parse_str(response.compiler_id.as_ref().ok_or_else(|| {
            CubeError::internal(format!("No compiler_id in response: {:?}", response))
        })?)
        .map_err(|e| {
            CubeError::internal(format!(
                "Can't parse compiler id: {:?} error: {}",
                response.compiler_id, e
            ))
        })?;
        Ok(compiler_id)
    }

    async fn sql(
        &self,
        span_id: Option<Arc<SpanId>>,
        query: TransportLoadRequestQuery,
        ctx: AuthContextRef,
        meta: LoadRequestMeta,
        member_to_alias: Option<HashMap<String, String>>,
        expression_params: Option<Vec<Option<String>>>,
    ) -> Result<SqlResponse, CubeError> {
        let native_auth = ctx
            .as_any()
            .downcast_ref::<NativeSQLAuthContext>()
            .expect("Unable to cast AuthContext to NativeAuthContext");

        let request_id = span_id
            .as_ref()
            .map(|s| s.span_id.clone())
            .unwrap_or_else(|| Uuid::new_v4().to_string());
        let req_id_spanned = if request_id.contains("-span-") {
            request_id.clone()
        } else {
            format!("{}-span-1", request_id)
        };

        let extra = serde_json::to_string(&LoadRequest {
            request: TransportRequest {
                id: req_id_spanned,
                meta: Some(meta.clone()),
            },
            query: query.clone(),
            query_key: span_id.as_ref().map(|s| s.query_key.clone()),
            session: SessionContext {
                user: native_auth.user.clone(),
                superuser: native_auth.superuser,
                security_context: native_auth.security_context.clone(),
            },
            sql_query: None,
            external: false,
            pre_aggregations: None,
            watermarks: None,
            watermark_scope: None,
            disable_external_pre_aggregations: Some(!meta.external_pre_aggregations()),
            member_to_alias,
            expression_params,
            streaming: false,
            cache_mode: None,
        })?;

        let response: serde_json::Value = call_js_with_channel_as_callback(
            self.channel.clone(),
            self.on_sql.clone(),
            Some(extra),
        )
        .await?;

        let sql_query = response
            .get("sql")
            .ok_or_else(|| CubeError::internal(format!("No sql in response: {}", response)))?;
        let sql = sql_query
            .get("sql")
            .ok_or_else(|| CubeError::internal(format!("No sql in response: {}", response)))?;
        let external = sql_query
            .get("external")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let pre_aggregations = sql_query
            .get("preAggregations")
            .and_then(|v| v.as_array())
            .cloned()
            .unwrap_or_default();
        // The load of a query that inlines this SQL renders its watermark params
        if let (Some(span_id), Some(watermarks)) = (span_id.as_ref(), sql_query.get("watermarks")) {
            span_id
                .merge_watermarks(watermarks.clone(), sql_query.get("watermarkScope").cloned())
                .await;
        }
        Ok(SqlResponse {
            external,
            pre_aggregations,
            sql: SqlQuery {
                sql: sql
                    .get(0)
                    .ok_or_else(|| {
                        CubeError::internal(format!("No sql array in response: {}", response))
                    })?
                    .as_str()
                    .ok_or_else(|| {
                        CubeError::internal(format!("SQL not a string in response: {}", response))
                    })?
                    .to_string(),
                values: sql
                    .get(1)
                    .ok_or_else(|| {
                        CubeError::internal(format!("No sql array in response: {}", response))
                    })?
                    .as_array()
                    .ok_or_else(|| {
                        CubeError::internal(format!("No sql array in response: {}", response))
                    })?
                    .iter()
                    .map(|v| -> Result<_, CubeError> { Ok(v.as_str().map(|s| s.to_string())) })
                    .collect::<Result<Vec<_>, _>>()?,
                external: false,
                pre_aggregations: vec![],
                data_source: None,
            },
        })
    }

    async fn pre_aggregation_matches(
        &self,
        span_id: Option<Arc<SpanId>>,
        queries: Vec<TransportLoadRequestQuery>,
        ctx: AuthContextRef,
        meta: LoadRequestMeta,
    ) -> Result<Vec<bool>, CubeError> {
        let native_auth = ctx
            .as_any()
            .downcast_ref::<NativeSQLAuthContext>()
            .expect("Unable to cast AuthContext to NativeAuthContext");

        let request_id = span_id
            .as_ref()
            .map(|s| s.span_id.clone())
            .unwrap_or_else(|| Uuid::new_v4().to_string());
        let req_id_spanned = if request_id.contains("-span-") {
            request_id.clone()
        } else {
            format!("{}-span-1", request_id)
        };

        let extra = serde_json::to_string(&PreAggregationMatchRequest {
            request: TransportRequest {
                id: req_id_spanned,
                meta: Some(meta.clone()),
            },
            queries,
            session: SessionContext {
                user: native_auth.user.clone(),
                superuser: native_auth.superuser,
                security_context: native_auth.security_context.clone(),
            },
        })?;

        let response: PreAggregationMatchResponse = call_js_with_channel_as_callback(
            self.channel.clone(),
            self.on_pre_aggregation_match.clone(),
            Some(extra),
        )
        .await?;
        Ok(response.matches)
    }

    async fn load(
        &self,
        span_id: Option<Arc<SpanId>>,
        query: TransportLoadRequestQuery,
        sql_query: Option<SqlQuery>,
        ctx: AuthContextRef,
        meta: LoadRequestMeta,
        schema: SchemaRef,
        member_fields: Vec<MemberField>,
        cache_mode: Option<CacheMode>,
        throw_continue_wait: bool,
    ) -> Result<Vec<RecordBatch>, CubeError> {
        trace!("[transport] Request ->");

        let native_auth = ctx
            .as_any()
            .downcast_ref::<NativeSQLAuthContext>()
            .expect("Unable to cast AuthContext to NativeAuthContext");

        let request_id = span_id
            .as_ref()
            .map(|s| s.span_id.clone())
            .unwrap_or_else(|| Uuid::new_v4().to_string());

        let mut req_seq_id: u32 = 0;

        loop {
            req_seq_id += 1;
            let req_id_spanned = if request_id.contains("-span-") {
                request_id.clone()
            } else {
                format!("{}-span-{}", request_id, req_seq_id)
            };
            let (watermarks, watermark_scope) =
                sql_query_watermarks(span_id.as_ref(), sql_query.as_ref()).await;
            let extra = serde_json::to_string(&LoadRequest {
                request: TransportRequest {
                    id: req_id_spanned,
                    meta: Some(meta.clone()),
                },
                query: query.clone(),
                query_key: span_id.as_ref().map(|s| s.query_key.clone()),
                session: SessionContext {
                    user: native_auth.user.clone(),
                    superuser: native_auth.superuser,
                    security_context: native_auth.security_context.clone(),
                },
                sql_query: sql_query.clone().map(|q| (q.sql, q.values)),
                external: sql_query.as_ref().is_some_and(|q| q.external),
                pre_aggregations: sql_query_pre_aggregations(sql_query.as_ref()),
                watermarks,
                watermark_scope,
                disable_external_pre_aggregations: None,
                member_to_alias: None,
                expression_params: None,
                streaming: false,
                cache_mode,
            })?;

            let result = call_raw_js_with_channel_as_callback(
                self.channel.clone(),
                self.on_sql_api_load.clone(),
                extra,
                Box::new(|cx, v| Ok(cx.string(v).as_value(cx))),
                Box::new(move |cx, v| {
                    if let Ok(js_result_wrapped) = v.downcast::<JsObject, _>(cx) {
                        let get_results_js_method: Handle<JsFunction> =
                            js_result_wrapped.get(cx, "getResults").map_cube_err(
                                "Can't get getResults() method from JS ResultWrapper object",
                            )?;

                        let results = get_results_js_method
                            .call(cx, js_result_wrapped.upcast::<JsValue>(), [])
                            .map_cube_err(
                                "Error calling getResults() method of ResultWrapper object",
                            )?;

                        let js_res_wrapped_vec = results
                            .downcast::<JsArray, _>(cx)
                            .map_cube_err("Can't downcast JS result to array")?
                            .to_vec(cx)
                            .map_cube_err("Can't convert JS result to array")?;

                        let get_root_result_object_method: Handle<JsFunction> =
                            js_result_wrapped.get(cx, "getRootResultObject").map_cube_err(
                                "Can't get getRootResultObject method from JS ResultWrapper object",
                            )?;

                        let result_data_js_array = get_root_result_object_method
                            .call(cx, js_result_wrapped.upcast::<JsValue>(), [])
                            .map_cube_err(
                                "Error calling getRootResultObject() method of JS ResultWrapper object",
                            )?;

                        let result_data_js_vec = result_data_js_array
                            .downcast::<JsArray, _>(cx)
                            .map_cube_err("Can't downcast getRootResultObject result to array")?
                            .to_vec(cx)
                            .map_cube_err("Can't convert getRootResultObject result to array")?;

                        let mut native_wrapped_results = Vec::with_capacity(js_res_wrapped_vec.len());
                        for (js_wrapper, js_result_data) in js_res_wrapped_vec.iter().zip(result_data_js_vec.iter()) {
                            let mut wrapper = ResultWrapper::from_js_result_wrapper(cx, *js_wrapper)
                                .map_cube_err("Can't construct result wrapper from JS ResultWrapper object")?;

                            let deserializer = JsValueDeserializer::new(cx, *js_result_data);
                            let result_data: RequestResultData = Deserialize::deserialize(deserializer)
                                .map_cube_err("Can't deserialize RequestResultData from getRootResultObject")?;

                            wrapper.last_refresh_time = result_data.last_refresh_time;
                            wrapper.external = result_data.external.unwrap_or(false);
                            wrapper.used_pre_aggregations = result_data.used_pre_aggregations;

                            native_wrapped_results.push(wrapper);
                        }

                        Ok(ValueFromJs::ResultWrapper(native_wrapped_results))
                    } else if let Ok(str) = v.downcast::<JsString, _>(cx) {
                        Ok(ValueFromJs::String(str.value(cx)))
                    } else {
                        Err(CubeError::internal(
                            "Can't downcast callback argument to string or resultWrapper object"
                                .to_string(),
                        ))
                    }
                }),
            )
            .await;

            if let Err(e) = &result {
                if e.is_continue_wait() {
                    if throw_continue_wait {
                        return Err(CubeError::continue_wait());
                    }
                    continue;
                }
            }

            #[cfg(debug_assertions)]
            trace!("[transport] Request <- {:?}", result);
            #[cfg(not(debug_assertions))]
            trace!("[transport] Request <- <hidden>");

            match result? {
                ValueFromJs::String(result) => {
                    let response: serde_json::Value = match serde_json::from_str(&result) {
                        Ok(json) => json,
                        Err(err) => return Err(CubeError::internal(err.to_string())),
                    };

                    if let Some(error_value) = response.get("error") {
                        match error_value {
                            serde_json::Value::String(error) => {
                                if error.to_lowercase() == *"continue wait" {
                                    if throw_continue_wait {
                                        debug!(
                                            "[transport] load - throwing continue wait, requestId: {}",
                                            request_id
                                        );
                                        return Err(CubeError::continue_wait());
                                    }

                                    debug!(
                                        "[transport] load - retrying request (continue wait) requestId: {}",
                                        request_id
                                    );
                                    continue;
                                }

                                return Err(CubeError::user(error.clone()));
                            }
                            other => {
                                error!(
                            "[transport] load - strange response, success which contains error: {:?}",
                            other
                        );

                                return Err(CubeError::internal(
                                    "Error response with broken data inside".to_string(),
                                ));
                            }
                        }
                    };

                    let response =
                        match serde_json::from_value::<TransportLoadResponseColumnar>(response) {
                            Ok(v) => v,
                            Err(err) => {
                                return Err(CubeError::internal(err.to_string()));
                            }
                        };

                    break convert_transport_response(response, schema.clone(), member_fields);
                }
                ValueFromJs::ResultWrapper(result_wrappers) => {
                    break result_wrappers
                        .into_iter()
                        .map(|mut wrapper| {
                            let updated_schema = build_response_schema(
                                &schema,
                                &ResultMetadata {
                                    last_refresh_time: wrapper.last_refresh_time.clone(),
                                    external: wrapper.external,
                                    used_pre_aggregations: wrapper.used_pre_aggregations.clone(),
                                },
                            );

                            transform_response(&mut wrapper, updated_schema, &member_fields)
                        })
                        .collect::<Result<Vec<_>, _>>();
                }
            }
        }
    }

    async fn load_stream(
        &self,
        span_id: Option<Arc<SpanId>>,
        query: TransportLoadRequestQuery,
        sql_query: Option<SqlQuery>,
        ctx: AuthContextRef,
        meta: LoadRequestMeta,
        schema: SchemaRef,
        member_fields: Vec<MemberField>,
        throw_continue_wait: bool,
    ) -> Result<CubeStreamReceiver, CubeError> {
        trace!("[transport] Request ->");

        let request_id = span_id
            .as_ref()
            .map(|s| s.span_id.clone())
            .unwrap_or_else(|| Uuid::new_v4().to_string());

        let mut req_seq_id: u32 = 0;

        loop {
            req_seq_id += 1;
            let req_id_spanned = if request_id.contains("-span-") {
                request_id.clone()
            } else {
                format!("{}-span-{}", request_id, req_seq_id)
            };
            let native_auth = ctx
                .as_any()
                .downcast_ref::<NativeSQLAuthContext>()
                .expect("Unable to cast AuthContext to NativeAuthContext");

            let (watermarks, watermark_scope) =
                sql_query_watermarks(span_id.as_ref(), sql_query.as_ref()).await;
            let extra = serde_json::to_string(&LoadRequest {
                request: TransportRequest {
                    id: req_id_spanned,
                    meta: Some(meta.clone()),
                },
                query: query.clone(),
                query_key: span_id.as_ref().map(|s| s.query_key.clone()),
                sql_query: sql_query.clone().map(|q| (q.sql, q.values)),
                external: sql_query.as_ref().is_some_and(|q| q.external),
                pre_aggregations: sql_query_pre_aggregations(sql_query.as_ref()),
                watermarks,
                watermark_scope,
                disable_external_pre_aggregations: None,
                session: SessionContext {
                    user: native_auth.user.clone(),
                    superuser: native_auth.superuser,
                    security_context: native_auth.security_context.clone(),
                },
                member_to_alias: None,
                expression_params: None,
                streaming: true,
                cache_mode: None,
            })?;

            let res = call_js_with_stream_as_callback(
                self.channel.clone(),
                self.on_sql_api_load.clone(),
                Some(extra),
                schema.clone(),
                member_fields.clone(),
            )
            .await;

            if let Err(e) = &res {
                if e.is_continue_wait() {
                    if throw_continue_wait {
                        return Err(CubeError::continue_wait());
                    }
                    continue;
                }
            }

            break res;
        }
    }

    async fn can_switch_user_for_session(
        &self,
        ctx: AuthContextRef,
        to_user: String,
    ) -> Result<bool, CubeError> {
        let native_auth = ctx
            .as_any()
            .downcast_ref::<NativeSQLAuthContext>()
            .expect("Unable to cast AuthContext to NativeAuthContext");

        let res = call_raw_js_with_channel_as_callback(
            self.channel.clone(),
            self.can_switch_user_for_session.clone(),
            CanSwitchUserForSessionRequest {
                user: to_user,
                session: SessionContext {
                    user: native_auth.user.clone(),
                    superuser: native_auth.superuser,
                    security_context: native_auth.security_context.clone(),
                },
            },
            Box::new(|cx, v| match NodeObjSerializer::serialize(&v, cx) {
                Ok(res) => Ok(res),
                Err(e) => cx.throw_error(format!("Can't serialize to node obj: {}", e)),
            }),
            Box::new(move |cx, v| {
                let obj = v
                    .downcast::<JsBoolean, _>(cx)
                    .map_err(|e| CubeError::internal(e.to_string()))?;
                Ok(obj.value(cx))
            }),
        )
        .await?;
        Ok(res)
    }

    async fn log_load_state(
        &self,
        span_id: Option<Arc<SpanId>>,
        ctx: AuthContextRef,
        meta_fields: LoadRequestMeta,
        event: String,
        properties: serde_json::Value,
    ) -> Result<(), CubeError> {
        let native_auth = ctx
            .as_any()
            .downcast_ref::<NativeSQLAuthContext>()
            .expect("Unable to cast AuthContext to NativeAuthContext");

        let mut request_id = span_id
            .as_ref()
            .map(|s| s.span_id.clone())
            .unwrap_or_else(|| Uuid::new_v4().to_string());
        if !request_id.contains("-span-") {
            request_id = format!("{}-span-1", request_id);
        }
        // The redacted twin of the span's query travels beside `query`: the log
        // sink swaps it in, APM events keep the statement as sent
        let mut properties = properties;
        if let Some(redacted_query) = span_id.as_ref().and_then(|s| s.redacted_query_key.clone()) {
            if let Some(object) = properties.as_object_mut() {
                if object.contains_key("query") {
                    object.insert("redactedQuery".to_string(), redacted_query);
                }
            }
        }
        call_raw_js_with_channel_as_callback(
            self.channel.clone(),
            self.log_load_event.clone(),
            LogEvent {
                request: TransportRequest {
                    id: request_id,
                    meta: Some(meta_fields.clone()),
                },
                session: SessionContext {
                    user: native_auth.user.clone(),
                    superuser: native_auth.superuser,
                    security_context: native_auth.security_context.clone(),
                },
                event,
                properties,
            },
            Box::new(|cx, v| match NodeObjSerializer::serialize(&v, cx) {
                Ok(res) => Ok(res),
                Err(e) => cx.throw_error(format!("Can't serialize to node obj: {}", e)),
            }),
            Box::new(move |_, _| Ok(())),
        )
        .await
    }
}

// method to get keys to values using function from js object
fn key_to_values<T>(
    cx: &mut FunctionContext,
    obj: Handle<JsObject>,
    value_fn: impl Fn(&mut FunctionContext, Handle<JsValue>) -> Result<T, CubeError>,
) -> Result<HashMap<String, T>, CubeError> {
    let keys = obj
        .get_own_property_names(cx)
        .map_cube_err("Can't get property names in key_to_values")?;
    let mut values = HashMap::new();
    for i in 0..keys.len(cx) {
        let key = keys
            .get::<JsString, _, _>(cx, i)
            .map_cube_err("Can't cast key to string in key_to_values")?;
        let key = key.value(cx);
        let result = obj
            .get::<JsValue, _, _>(cx, key.as_str())
            .map_cube_err("Can't cast value to any in key_to_values")?;
        let value = value_fn(cx, result)?;
        values.insert(key, value);
    }
    Ok(values)
}

di_service!(NodeBridgeTransport, [TransportService]);

// Extension trait to map abstract errors to CubeError
pub trait MapCubeErrExt<T> {
    fn map_cube_err(self, message: &str) -> Result<T, CubeError>;
}

impl<T, E: Display> MapCubeErrExt<T> for Result<T, E> {
    fn map_cube_err(self, message: &str) -> Result<T, CubeError> {
        self.map_err(|e| CubeError::internal(format!("{}: {}", message, e)))
    }
}
