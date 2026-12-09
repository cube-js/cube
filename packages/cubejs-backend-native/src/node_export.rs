use cubesql::compile::engine::df::scan::{parse_used_pre_aggregations, RecordBatch};
use cubesql::compile::parameters::{bind_parameters, ParameterValue};
use cubesql::compile::parser::parse_sql_to_statement;
use cubesql::compile::{convert_statement_to_cube_query, get_df_batches, DatabaseProtocol};
use cubesql::config::processing_loop::ShutdownMode;
use cubesql::config::ConfigObj;
use cubesql::sql::dataframe::arrow_to_column_type;
use cubesql::sql::ColumnType;
use cubesql::sql::{
    redact_error_message, redact_sql_literals, redacted_query_key, Session, SessionOptions,
};
use cubesql::transport::{SpanId, TransportService};
use futures::StreamExt;

use serde_json::Map;
use tokio::sync::Semaphore;
use uuid::Uuid;

use crate::auth::{NativeSQLAuthContext, NodeBridgeAuthService, NodeBridgeAuthServiceOptions};
use crate::channel::call_js_fn;
use crate::config::{NodeConfiguration, NodeConfigurationFactoryOptions, NodeCubeServices};
use crate::cross::CLRepr;
use crate::cubesql_utils::{rest_session_options, with_session_options};
use crate::describe_sql_params::describe_sql_params;
use crate::logger::NodeBridgeLogger;
use crate::rest4sql::rest4sql;
use crate::sql4sql::sql4sql;
use crate::sql_filters::{
    add_sql_filters, delete_sql_filters, get_sql_filters, replace_sql_filters, set_sql_filters,
};
use crate::stream::{OnCloseHandler, OnDrainHandler};
use crate::tokio_runtime_node;
use crate::transport::NodeBridgeTransport;
use crate::utils::{
    batch_to_dataframe, ColumnarDataChunk, DataChunk, NonDebugInRelease, SqlResponseFormat,
};
use cubenativeutils::wrappers::neon::neon_guarded_funcion_call;
use cubenativeutils::wrappers::NativeContextHolder;
use cubesqlplanner::cube_bridge::base_query_options::NativeBaseQueryOptions;
use cubesqlplanner::planner::base_query::BaseQuery;
use cubesqlplanner::planner::ModelContext;
use std::rc::Rc;
use std::sync::Arc;
use tokio::sync::oneshot;

use cubesql::telemetry::LocalReporter;
use cubesql::{telemetry::ReportingLogger, CubeError};
#[cfg(feature = "async-log")]
use log_nonblock::NonBlockingLoggerBuilder;
use neon::prelude::*;
use serde::Serialize;

use neon::result::Throw;
#[cfg(not(feature = "async-log"))]
use simple_logger::SimpleLogger;

pub(crate) struct SQLInterface {
    pub(crate) services: Arc<NodeCubeServices>,
}

impl Finalize for SQLInterface {}

#[derive(Serialize)]
pub(crate) struct SchemaColumn {
    name: String,
    column_type: ColumnType,
    #[serde(skip_serializing_if = "Option::is_none")]
    format: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    currency: Option<String>,
}

impl SQLInterface {
    pub fn new(services: Arc<NodeCubeServices>) -> Self {
        Self { services }
    }
}

fn get_function_from_options(
    options: Handle<JsObject>,
    name: &str,
    cx: &mut FunctionContext,
) -> Result<Root<JsFunction>, Throw> {
    let fun = options.get_opt::<JsFunction, _, _>(cx, name)?;
    if let Some(fun) = fun {
        Ok(fun.downcast_or_throw::<JsFunction, _>(cx)?.root(cx))
    } else {
        cx.throw_error(format!(
            "{} is required, must be passed as option in registerInterface",
            name
        ))
    }
}

fn register_interface<C: NodeConfiguration>(mut cx: FunctionContext) -> JsResult<JsPromise> {
    let options = cx.argument::<JsObject>(0)?;

    let context_to_api_scopes = get_function_from_options(options, "contextToApiScopes", &mut cx)?;
    let check_auth = get_function_from_options(options, "checkAuth", &mut cx)?;
    let check_sql_auth = get_function_from_options(options, "checkSqlAuth", &mut cx)?;
    let transport_sql_api_load = get_function_from_options(options, "sqlApiLoad", &mut cx)?;
    let transport_sql = get_function_from_options(options, "sql", &mut cx)?;
    let transport_pre_aggregation_match =
        get_function_from_options(options, "preAggregationMatch", &mut cx)?;
    let transport_meta = get_function_from_options(options, "meta", &mut cx)?;
    let transport_log_load_event = get_function_from_options(options, "logLoadEvent", &mut cx)?;
    let transport_sql_generator = get_function_from_options(options, "sqlGenerators", &mut cx)?;
    let transport_can_switch_user_for_session =
        get_function_from_options(options, "canSwitchUserForSession", &mut cx)?;

    let pg_port_handle = options.get_value(&mut cx, "pgPort")?;
    let pg_port = if pg_port_handle.is_a::<JsNumber, _>(&mut cx) {
        let value = pg_port_handle.downcast_or_throw::<JsNumber, _>(&mut cx)?;

        Some(value.value(&mut cx) as u16)
    } else {
        None
    };

    let gateway_port = options.get_value(&mut cx, "gatewayPort")?;
    let gateway_port = if gateway_port.is_a::<JsNumber, _>(&mut cx) {
        let value = gateway_port.downcast_or_throw::<JsNumber, _>(&mut cx)?;

        Some(value.value(&mut cx) as u16)
    } else {
        None
    };

    let dev_mode_handle = options.get_value(&mut cx, "devServer")?;
    let dev_mode = if dev_mode_handle.is_a::<JsBoolean, _>(&mut cx) {
        let value = dev_mode_handle.downcast_or_throw::<JsBoolean, _>(&mut cx)?;

        Some(value.value(&mut cx))
    } else {
        None
    };

    let (deferred, promise) = cx.promise();
    let channel = cx.channel();

    let runtime = tokio_runtime_node(&mut cx)?;
    let transport_service = NodeBridgeTransport::new(
        cx.channel(),
        transport_sql_api_load,
        transport_sql,
        transport_pre_aggregation_match,
        transport_meta,
        transport_log_load_event,
        transport_sql_generator,
        transport_can_switch_user_for_session,
    );
    let auth_service = NodeBridgeAuthService::new(
        cx.channel(),
        NodeBridgeAuthServiceOptions {
            check_auth,
            check_sql_auth,
            context_to_api_scopes,
        },
    );

    std::thread::spawn(move || {
        let config = C::new(NodeConfigurationFactoryOptions {
            gateway_port,
            pg_port,
            dev_mode,
        });

        runtime.block_on(async move {
            let services = config
                .configure(Arc::new(transport_service), Arc::new(auth_service))
                .await;

            let interface = SQLInterface::new(services.clone());

            log::debug!("Cube SQL Start");

            let mut loops = services.spawn_processing_loops().await.unwrap();
            loops.push(tokio::spawn(async move {
                deferred.settle_with(&channel, move |mut cx| Ok(cx.boxed(interface)));

                Ok(())
            }));
        });
    });

    Ok(promise)
}

fn shutdown_interface(mut cx: FunctionContext) -> JsResult<JsPromise> {
    let interface = cx.argument::<JsBox<SQLInterface>>(0)?;
    let js_shutdown_mode = cx.argument::<JsString>(1)?;
    let shutdown_mode = match js_shutdown_mode.value(&mut cx).as_str() {
        "fast" => ShutdownMode::Fast,
        "semifast" => ShutdownMode::SemiFast,
        "smart" => ShutdownMode::Smart,
        _ => {
            return cx.throw_range_error::<&str, Handle<JsPromise>>(
                "ShutdownMode param must be 'fast', 'semifast', or 'smart'",
            );
        }
    };

    let (deferred, promise) = cx.promise();
    let channel = cx.channel();

    let services = interface.services.clone();
    let runtime = tokio_runtime_node(&mut cx)?;

    runtime.spawn(async move {
        match services.stop_processing_loops(shutdown_mode).await {
            Ok(_) => {
                if let Err(err) = services.await_processing_loops().await {
                    log::error!("Error during awaiting on shutdown: {}", err)
                }

                deferred
                    .settle_with(&channel, move |mut cx| Ok(cx.undefined()))
                    .await
                    .unwrap();
            }
            Err(err) => {
                channel.send(move |mut cx| {
                    let err = JsError::error(&mut cx, err.to_string()).unwrap();
                    deferred.reject(&mut cx, err);
                    Ok(())
                });
            }
        };
    });

    Ok(promise)
}

/// Bytes rather than a `String`: a JS string would cost a UTF-8 -> V8 transcode
/// here and another one back in `res.write`.
fn to_jsonl_line<T: Serialize + ?Sized>(value: &T) -> Result<Vec<u8>, CubeError> {
    let mut line = Vec::new();
    serde_json::to_writer(&mut line, value)?;
    line.push(b'\n');

    Ok(line)
}

async fn write_jsonl_message<T: Serialize + ?Sized>(
    channel: Arc<Channel>,
    write_fn: Arc<Root<JsFunction>>,
    stream: Arc<Root<JsObject>>,
    value: &T,
) -> Result<bool, CubeError> {
    let message = to_jsonl_line(value)?;

    call_js_fn(
        channel,
        write_fn,
        Box::new(move |cx| {
            let arg = JsBuffer::external(cx, message).upcast::<JsValue>();
            Ok(vec![arg])
        }),
        Box::new(|cx, v| match v.downcast_or_throw::<JsBoolean, _>(cx) {
            Ok(v) => Ok(v.value(cx)),
            Err(_) => Err(CubeError::internal(
                "Failed to downcast write response".to_string(),
            )),
        }),
        stream,
    )
    .await
}

/// How a `/v1/cubesql` request ended when nothing actually failed.
enum SqlQueryOutcome {
    /// The whole result set was streamed to the client.
    Completed,
    /// The client closed the response stream before the result set was fully
    /// written, so this attempt delivered nothing. It is reported as a
    /// `Continue wait`: the event query history already reads for an attempt
    /// that produced no result. `Load Request` is logged when the attempt
    /// starts, so without this the attempt usually has no end at all and the
    /// time it spent cannot be attributed - dropping the future abandons the JS
    /// load rather than cancelling it, and an abandoned load that resolves, or
    /// never settles, reports nothing.
    ///
    /// The exception is an abandoned load that goes on to *reject*: it still
    /// runs in its own promise (`sql-server.ts`), and the gateway routes the
    /// rejection into `handleError`, which logs its own `Continue wait`. A
    /// disconnect racing the continue-wait boundary therefore double-logs -
    /// CUB-4099's disconnects cluster around 61s against a ~60s boundary, so
    /// this is not rare. Two rows saying the same thing beat none, so the call
    /// is not gated on it, but that is where a duplicate comes from.
    ///
    /// Whether the client comes back is not something this end of the stream
    /// can know, and the reporting deliberately does not depend on it: under
    /// `throwContinueWait` it polls with the same request id and the queued
    /// query stays alive while it keeps doing so, and without the flag this is
    /// the end of the road. Either way the attempt is over having produced
    /// nothing, which is all the event claims. What it must not claim is that
    /// the query failed.
    ClientDisconnected,
}

/// Records a `Continue wait` load event for a `/v1/cubesql` attempt that ended
/// without delivering a result.
///
/// `Load Request` is logged when the attempt starts, so an attempt that reports
/// nothing back leaves no way to attribute the time it spent. `Continue wait`
/// is the event the query history consumer already reads for "this attempt
/// produced no result", which is what happened. It does not by itself close the
/// request - a polling client opens further attempts under the same request id,
/// and CUB-4099 has one that ran 44 minutes over six of them - but it does give
/// this attempt an end.
async fn log_continue_wait(session: &Arc<Session>, span_id: &Arc<SpanId>) -> Result<(), CubeError> {
    let Some(auth_context) = session.state.auth_context() else {
        return Ok(());
    };

    session
        .session_manager
        .server
        .transport
        .log_load_state(
            Some(span_id.clone()),
            auth_context,
            session.state.get_load_request_meta("sql"),
            "Continue wait".to_string(),
            serde_json::json!({
                "query": span_id.query_key.clone(),
                "apiType": "sql",
                "duration": span_id.duration(),
            }),
        )
        .await
}

/// The statement with its parameters bound, as an error may quote it; `None` when there are
/// no parameters or binding fails.
fn bound_sql_query(sql_query: &str, params: &[ParameterValue]) -> Option<String> {
    if params.is_empty() {
        return None;
    }
    let mut stmt =
        parse_sql_to_statement(sql_query, DatabaseProtocol::PostgreSQL, &mut None).ok()?;
    bind_parameters(&mut stmt, params).ok()?;
    Some(stmt.to_string())
}

async fn handle_sql_query(
    services: Arc<NodeCubeServices>,
    native_auth_ctx: Arc<NativeSQLAuthContext>,
    channel: Arc<Channel>,
    stream_methods: WritableStreamMethods,
    sql_query: &str,
    cache_mode: &str,
    timezone: Option<String>,
    throw_continue_wait: bool,
    request_id: Option<String>,
    response_format: SqlResponseFormat,
    params: Vec<ParameterValue>,
) -> Result<SqlQueryOutcome, CubeError> {
    let config = services
        .injector()
        .get_service_typed::<dyn ConfigObj>()
        .await;
    let span_id = Arc::new(
        SpanId::new(
            request_id.unwrap_or_else(|| Uuid::new_v4().to_string()),
            serde_json::json!({ "sql": sql_query }),
        )
        .with_redacted_query_key(redacted_query_key(sql_query, config.log_redaction())),
    );

    let transport_service = services
        .injector()
        .get_service_typed::<dyn TransportService>()
        .await;

    let options = SessionOptions {
        throw_continue_wait,
        ..rest_session_options(&services).await
    };

    with_session_options(
        &services,
        native_auth_ctx.clone(),
        options,
        |session| async move {
            if let Some(auth_context) = session.state.auth_context() {
                session
                    .session_manager
                    .server
                    .transport
                    .log_load_state(
                        Some(span_id.clone()),
                        auth_context,
                        session.state.get_load_request_meta("sql"),
                        "Load Request".to_string(),
                        serde_json::json!({
                            "query": span_id.query_key,
                        }),
                    )
                    .await?;
            }

            {
                let mut cm = session
                    .state
                    .query_timezone
                    .write()
                    .expect("failed to unlock session query_timezone for change");
                *cm = timezone;
            }

            let cache_enum = cache_mode.parse().map_err(CubeError::user)?;

            {
                let mut cm = session
                    .state
                    .cache_mode
                    .write()
                    .expect("failed to unlock session cache_mode for change");
                *cm = Some(cache_enum);
            }

            let session_clone = Arc::clone(&session);
            let span_id_clone = span_id.clone();
            let span_id_for_schema = span_id.clone();

            let (close_tx, close_rx) = oneshot::channel::<()>();
            let close_handler =
                OnCloseHandler::new(channel.clone(), stream_methods.stream.clone(), close_tx);
            close_handler.handle(stream_methods.on.clone()).await?;

            let params_for_log = params.clone();
            let execute = || async move {
                // todo: can we use compiler_cache?
                let meta_context = transport_service.meta(native_auth_ctx).await?;

                let mut stmt =
                    parse_sql_to_statement(sql_query, session.state.protocol.clone(), &mut None)?;
                bind_parameters(&mut stmt, &params)?;
                let query_plan = convert_statement_to_cube_query(
                    stmt,
                    meta_context.clone(),
                    session,
                    &mut None,
                    Some(span_id_clone),
                )
                .await?;

                let mut stream = get_df_batches(&query_plan).await?;

                let semaphore = Arc::new(Semaphore::new(0));

                let drain_handler = OnDrainHandler::new(
                    channel.clone(),
                    stream_methods.stream.clone(),
                    semaphore.clone(),
                );

                drain_handler.handle(stream_methods.on.clone()).await?;

                // Get schema from stream and convert to schema columns with format
                let mut columns = Vec::with_capacity(stream.schema().fields().len());

                for field in stream.schema().fields().iter() {
                    let (format, currency) = field
                        .metadata()
                        .get("member_name")
                        .and_then(|member_name| {
                            meta_context
                                .find_measure_with_name(member_name)
                                .map(|m| (m.format.as_ref(), m.currency.as_ref()))
                                .or_else(|| {
                                    meta_context
                                        .find_dimension_with_name(member_name)
                                        .map(|d| (d.format.as_ref(), d.currency.as_ref()))
                                })
                        })
                        .map(|(fmt, cur)| {
                            (
                                fmt.and_then(|f| serde_json::to_value(f.as_ref()).ok()),
                                cur.cloned(),
                            )
                        })
                        .unwrap_or((None, None));

                    columns.push(SchemaColumn {
                        name: field.name().clone(),
                        column_type: arrow_to_column_type(field.data_type().clone())?,
                        format,
                        currency,
                    });
                }

                // Send schema first
                let mut schema_response = Map::new();
                schema_response.insert("schema".into(), serde_json::to_value(&columns)?);

                // Result freshness metadata is recorded on the span by `load_data`,
                // so it survives post-processing nodes (a calculated projection over
                // MEASURE(), a sort, a filter) that rebuild the schema and drop its
                // metadata. The stream schema is only a fallback for plans with no
                // span.
                //
                // Reading it here, before the first `stream.next()`, relies on
                // `ExecutionPlan::execute` being async in this DataFusion fork with
                // every parent awaiting its children's `execute()` before returning
                // a stream — that is what has already run `load_data` by now. A node
                // that deferred child execution to first poll would silently empty
                // this header again, and the tests would not catch it.
                //
                // Not covered: stream mode, where `execute` takes the `load_stream`
                // branch and never calls `load_data`, so neither the span nor the
                // stream schema carries the metadata and the header omits it.
                //
                // Every value takes the same precedence: whatever the span reported
                // wins outright, and the schema is consulted only when the span was
                // silent. `external` must not be OR-ed with the schema — a span that
                // folded to `false` because only some of its loads were external
                // would then be overridden back to `true`, undoing the conservative
                // fold in `SpanId::set_external`.
                let (span_last_refresh_time, span_external, span_used_pre_aggregations) = (
                    span_id_for_schema.last_refresh_time().await,
                    span_id_for_schema.external().await,
                    span_id_for_schema.used_pre_aggregations().await,
                );

                let last_refresh_time = span_last_refresh_time.or_else(|| {
                    stream
                        .schema()
                        .metadata()
                        .get("lastRefreshTime")
                        .map(|t| t.to_string())
                });
                if let Some(last_refresh_time) = last_refresh_time {
                    schema_response.insert(
                        "lastRefreshTime".into(),
                        serde_json::Value::String(last_refresh_time),
                    );
                }

                let external = span_external.unwrap_or_else(|| {
                    stream
                        .schema()
                        .metadata()
                        .get("external")
                        .map(|v| v == "true")
                        .unwrap_or(false)
                });
                if external {
                    schema_response.insert("external".into(), serde_json::Value::Bool(true));
                }

                // Names the pre-aggregations behind the result so a client can join
                // it to the build it is watching. Same precedence as above; the
                // span already holds the union across every scan of the plan, while
                // the stream schema only ever describes the last one.
                let used_pre_aggregations = span_used_pre_aggregations.or_else(|| {
                    stream
                        .schema()
                        .metadata()
                        .get("usedPreAggregations")
                        .map(String::as_str)
                        .and_then(parse_used_pre_aggregations)
                });
                if let Some(used_pre_aggregations) = used_pre_aggregations {
                    schema_response.insert("usedPreAggregations".into(), used_pre_aggregations);
                }

                write_jsonl_message(
                    channel.clone(),
                    stream_methods.write.clone(),
                    stream_methods.stream.clone(),
                    &serde_json::Value::Object(schema_response),
                )
                .await?;

                let write_chunk = |batch: RecordBatch| {
                    let channel = channel.clone();
                    let write = stream_methods.write.clone();
                    let stream = stream_methods.stream.clone();
                    async move {
                        match response_format {
                            SqlResponseFormat::Default => {
                                let data_frame = batch_to_dataframe(batch)?;
                                let chunk = DataChunk {
                                    data: data_frame.get_rows(),
                                };
                                write_jsonl_message(channel, write, stream, &chunk).await
                            }
                            SqlResponseFormat::Columnar => {
                                let chunk = ColumnarDataChunk {
                                    data: batch.columns(),
                                };
                                write_jsonl_message(channel, write, stream, &chunk).await
                            }
                        }
                    }
                };

                // Process all batches
                let mut has_data = false;
                while let Some(batch) = stream.next().await {
                    has_data = true;

                    let should_pause = !write_chunk(batch?).await?;

                    if should_pause {
                        let permit = semaphore.acquire().await?;
                        permit.forget();
                    }
                }

                // If no data was processed, send empty data
                if !has_data {
                    write_chunk(RecordBatch::new_empty(stream.schema())).await?;
                }

                Ok::<(), CubeError>(())
            };

            let result = tokio::select! {
                // Dropping the `execute()` future here cancels the query stream,
                // which is exactly what we want: there is no consumer left for it.
                _ = close_rx => {
                    Ok(SqlQueryOutcome::ClientDisconnected)
                }
                res = execute() => res.map(|_| SqlQueryOutcome::Completed),
            };

            match &result {
                Ok(SqlQueryOutcome::ClientDisconnected) => {
                    log::debug!(
                        "Client disconnected before the result was fully written, span id: {}",
                        span_id.span_id
                    );

                    // Usually nothing else reports this outcome, so without this
                    // the attempt ends unrecorded and the time it spent cannot be
                    // attributed. `Continue wait` is the name query history already
                    // reads for an attempt that produced no result, rather than a
                    // new one it would log and drop. See
                    // `SqlQueryOutcome::ClientDisconnected` for why it is not gated
                    // on `throw_continue_wait`, and the `Err` arm below for why a
                    // real continue wait deliberately does not log here.
                    log_continue_wait(&session_clone, &span_id).await?;
                }
                Ok(SqlQueryOutcome::Completed) => {
                    session_clone
                        .session_manager
                        .server
                        .transport
                        .log_load_state(
                            Some(span_id.clone()),
                            session_clone.state.auth_context().unwrap(),
                            session_clone.state.get_load_request_meta("sql"),
                            "Load Request Success".to_string(),
                            serde_json::json!({
                                "query": span_id.query_key.clone(),
                                "apiType": "sql",
                                "duration": span_id.duration(),
                                "isDataQuery": span_id.is_data_query().await,
                                "lastRefreshTime": span_id.last_refresh_time().await,
                            }),
                        )
                        .await?;
                }
                Err(err) => {
                    // A `Continue wait` that reaches this arm was produced by the
                    // JS side, which already reports it: `OrchestratorApi` logs it
                    // on `ContinueWaitError` and the gateway's `handleError` logs
                    // it again, both into the sink `logLoadEvent` writes to. #10649
                    // stopped this arm reporting it as a `Cube SQL Error`; logging
                    // it as anything from here would just be a third copy. The
                    // disconnect arm usually has no such JS-side counterpart -
                    // the promise it was awaiting is abandoned rather than
                    // cancelled, and only reports if it later rejects - which is
                    // why that one does log.
                    // Matched on the error's cause, falling back to the message split
                    // into its `:`- and newline-delimited parts: a continue wait that
                    // came back through a `RepartitionExec` has been flattened to a
                    // string and reads `Execution error: Continue wait`, so the
                    // equality check this replaces let it through and reported the
                    // queue signal as a failed request in query history.
                    if !err.is_continue_wait() {
                        // A compilation error can quote the statement whole; its
                        // redacted twin travels beside it for the log sink
                        let mut properties = serde_json::json!({
                            "query": span_id.query_key.clone(),
                            "apiType": "sql",
                            "duration": span_id.duration(),
                            "error": err.message,
                        });
                        if config.log_redaction() {
                            let mut redacted = redact_error_message(&err.message, sql_query);
                            // An error can also quote the statement with its parameters bound
                            if let Some(bound) = bound_sql_query(sql_query, &params_for_log) {
                                redacted = redact_error_message(&redacted, &bound);
                            }
                            properties["redactedError"] = serde_json::json!(redacted);
                        }
                        session_clone
                            .session_manager
                            .server
                            .transport
                            .log_load_state(
                                Some(span_id.clone()),
                                session_clone.state.auth_context().unwrap(),
                                session_clone.state.get_load_request_meta("sql"),
                                "Cube SQL Error".to_string(),
                                properties,
                            )
                            .await?;
                    }
                }
            }

            result
        },
    )
    .await
}

struct WritableStreamMethods {
    stream: Arc<Root<JsObject>>,
    on: Arc<Root<JsFunction>>,
    write: Arc<Root<JsFunction>>,
}

fn exec_sql(mut cx: FunctionContext) -> JsResult<JsValue> {
    let interface = cx.argument::<JsBox<SQLInterface>>(0)?;
    let sql_query = cx.argument::<JsString>(1)?.value(&mut cx);
    let node_stream = cx
        .argument::<JsObject>(2)?
        .downcast_or_throw::<JsObject, _>(&mut cx)?;

    let security_context: Option<serde_json::Value> = match cx.argument::<JsValue>(3) {
        Ok(string) => match string.downcast::<JsString, _>(&mut cx) {
            Ok(v) => v.value(&mut cx).parse::<serde_json::Value>().ok(),
            Err(_) => None,
        },
        Err(_) => None,
    };

    let cache_mode = cx.argument::<JsString>(4)?.value(&mut cx);

    let timezone: Option<String> = match cx.argument::<JsValue>(5) {
        Ok(val) => {
            if val.is_a::<JsNull, _>(&mut cx) || val.is_a::<JsUndefined, _>(&mut cx) {
                None
            } else {
                match val.downcast::<JsString, _>(&mut cx) {
                    Ok(v) => Some(v.value(&mut cx)),
                    Err(_) => None,
                }
            }
        }
        Err(_) => None,
    };

    let throw_continue_wait: bool = match cx.argument::<JsValue>(6) {
        Ok(val) => {
            if val.is_a::<JsNull, _>(&mut cx) || val.is_a::<JsUndefined, _>(&mut cx) {
                false
            } else {
                match val.downcast::<JsBoolean, _>(&mut cx) {
                    Ok(v) => v.value(&mut cx),
                    Err(_) => false,
                }
            }
        }
        Err(_) => false,
    };

    let request_id: Option<String> = match cx.argument::<JsValue>(7) {
        Ok(val) => {
            if val.is_a::<JsNull, _>(&mut cx) || val.is_a::<JsUndefined, _>(&mut cx) {
                None
            } else {
                match val.downcast::<JsString, _>(&mut cx) {
                    Ok(v) => Some(v.value(&mut cx)),
                    Err(_) => None,
                }
            }
        }
        Err(_) => None,
    };

    let response_format: SqlResponseFormat = match cx.argument::<JsValue>(8) {
        Ok(val) => {
            if val.is_a::<JsNull, _>(&mut cx) || val.is_a::<JsUndefined, _>(&mut cx) {
                SqlResponseFormat::Default
            } else {
                let format = val
                    .downcast_or_throw::<JsString, _>(&mut cx)?
                    .value(&mut cx);
                match format.parse() {
                    Ok(format) => format,
                    Err(err) => return cx.throw_error(err.to_string()),
                }
            }
        }
        Err(_) => SqlResponseFormat::Default,
    };

    let params: Vec<ParameterValue> = match cx.argument_opt(9) {
        Some(val) if !val.is_a::<JsNull, _>(&mut cx) && !val.is_a::<JsUndefined, _>(&mut cx) => {
            let json = val
                .downcast_or_throw::<JsString, _>(&mut cx)?
                .value(&mut cx);
            match serde_json::from_str(&json) {
                Ok(params) => params,
                Err(err) => return cx.throw_error(format!("Invalid params: {err}")),
            }
        }
        _ => Vec::new(),
    };

    let js_stream_on_fn = Arc::new(
        node_stream
            .get::<JsFunction, _, _>(&mut cx, "on")?
            .root(&mut cx),
    );
    let js_stream_write_fn = Arc::new(
        node_stream
            .get::<JsFunction, _, _>(&mut cx, "write")?
            .root(&mut cx),
    );
    let js_stream_end_fn = Arc::new(
        node_stream
            .get::<JsFunction, _, _>(&mut cx, "end")?
            .root(&mut cx),
    );
    let node_stream_root = cx
        .argument::<JsObject>(2)?
        .downcast_or_throw::<JsObject, _>(&mut cx)?
        .root(&mut cx);

    let services = interface.services.clone();
    let runtime = tokio_runtime_node(&mut cx)?;

    let channel = Arc::new(cx.channel());
    let node_stream_arc = Arc::new(node_stream_root);

    let native_auth_ctx = Arc::new(NativeSQLAuthContext {
        user: Some(String::from("unknown")),
        superuser: false,
        security_context: NonDebugInRelease::from(security_context),
    });

    let (deferred, promise) = cx.promise();

    runtime.spawn(async move {
        let stream_methods = WritableStreamMethods {
            stream: node_stream_arc.clone(),
            on: js_stream_on_fn,
            write: js_stream_write_fn,
        };

        let request_id_for_error = request_id.clone();

        let result = handle_sql_query(
            services,
            native_auth_ctx,
            channel.clone(),
            stream_methods,
            &sql_query,
            &cache_mode,
            timezone,
            throw_continue_wait,
            request_id,
            response_format,
            params,
        )
        .await;

        let _ = channel.try_send(move |mut cx| {
            let method = match Arc::try_unwrap(js_stream_end_fn) {
                Ok(v) => v.into_inner(&mut cx),
                Err(v) => v.as_ref().to_inner(&mut cx),
            };
            let this = match Arc::try_unwrap(node_stream_arc) {
                Ok(v) => v.into_inner(&mut cx),
                Err(v) => v.as_ref().to_inner(&mut cx),
            };

            let args = match result {
                // Includes `SqlQueryOutcome::ClientDisconnected`: the stream is
                // already gone, so there is nobody to hand an error payload to,
                // and a disconnect is not an error to report in the first place.
                Ok(_) => vec![],
                Err(err) => {
                    let mut error_response = Map::new();
                    error_response.insert("error".into(), err.to_string().into());
                    if let Some(req_id) = &request_id_for_error {
                        error_response.insert("requestId".into(), req_id.clone().into());
                    }
                    let error_message = to_jsonl_line(&serde_json::Value::Object(error_response))
                        .expect("Failed to serialize error response to JSON");
                    let arg = JsBuffer::external(&mut cx, error_message).upcast::<JsValue>();

                    vec![arg]
                }
            };

            method.call(&mut cx, this, args)?;

            Ok(())
        });

        deferred.settle_with(&channel, move |mut cx| Ok(cx.undefined()));
    });

    Ok(promise.upcast::<JsValue>())
}

/// The statement with its string literals replaced, for a JS producer that logs a
/// SQL API statement itself (the REST `/v1/cubesql` endpoint) and wants the same
/// `redactedQuery` twin cubesql attaches.
fn redact_sql_literals_js(mut cx: FunctionContext) -> JsResult<JsString> {
    let sql = cx.argument::<JsString>(0)?.value(&mut cx);
    Ok(cx.string(redact_sql_literals(&sql)))
}

fn is_fallback_build(mut cx: FunctionContext) -> JsResult<JsBoolean> {
    #[cfg(feature = "python")]
    {
        return Ok(JsBoolean::new(&mut cx, false));
    }

    #[allow(unreachable_code)]
    Ok(JsBoolean::new(&mut cx, true))
}

fn get_log_level_from_variable(
    log_level_handle: Handle<JsValue>,
    cx: &mut FunctionContext,
) -> NeonResult<log::Level> {
    if log_level_handle.is_a::<JsString, _>(cx) {
        let value = log_level_handle.downcast_or_throw::<JsString, _>(cx)?;
        let log_level = match value.value(cx).as_str() {
            "error" => log::Level::Error,
            "warn" => log::Level::Warn,
            "info" => log::Level::Info,
            "debug" => log::Level::Debug,
            "trace" => log::Level::Trace,
            x => cx.throw_error(format!("Unrecognized log level: {}", x))?,
        };

        Ok(log_level)
    } else {
        Ok(log::Level::Trace)
    }
}

pub fn setup_logger(mut cx: FunctionContext) -> JsResult<JsUndefined> {
    let options = cx.argument::<JsObject>(0)?;
    let cube_logger = options
        .get::<JsFunction, _, _>(&mut cx, "logger")?
        .root(&mut cx);

    let log_level_handle = options.get_value(&mut cx, "logLevel")?;
    let log_level = get_log_level_from_variable(log_level_handle, &mut cx)?;

    let prod_logger_handle = options.get_value(&mut cx, "prodLogger")?;
    let prod_logger = if prod_logger_handle.is_a::<JsBoolean, _>(&mut cx) {
        prod_logger_handle
            .downcast_or_throw::<JsBoolean, _>(&mut cx)?
            .value(&mut cx)
    } else {
        false
    };

    let logger = create_logger(log_level, prod_logger);
    log_reroute::reroute_boxed(Box::new(logger));

    ReportingLogger::init(
        Box::new(NodeBridgeLogger::new(cx.channel(), cube_logger)),
        log_level.to_level_filter(),
    )
    .unwrap();

    Ok(cx.undefined())
}

#[cfg(not(feature = "async-log"))]
pub fn create_logger(log_level: log::Level, _prod_logger: bool) -> Box<dyn log::Log> {
    let logger = SimpleLogger::new()
        .with_level(log::Level::Error.to_level_filter())
        .with_module_level("cubesql", log_level.to_level_filter())
        .with_module_level("cube_xmla", log_level.to_level_filter())
        .with_module_level("cube_xmla_engine", log_level.to_level_filter())
        .with_module_level("cubejs_native", log_level.to_level_filter())
        .with_module_level("datafusion", log::Level::Warn.to_level_filter())
        .with_module_level("pg_srv", log::Level::Warn.to_level_filter());

    Box::new(logger)
}

#[cfg(feature = "async-log")]
pub fn create_logger(log_level: log::Level, prod_logger: bool) -> Box<dyn log::Log> {
    let builder = NonBlockingLoggerBuilder::new()
        .with_level(log::Level::Error.to_level_filter())
        .with_module_level("cubesql", log_level.to_level_filter())
        .with_module_level("cube_xmla", log_level.to_level_filter())
        .with_module_level("cube_xmla_engine", log_level.to_level_filter())
        .with_module_level("cubejs_native", log_level.to_level_filter())
        .with_module_level("datafusion", log::Level::Warn.to_level_filter())
        .with_module_level("pg_srv", log::Level::Warn.to_level_filter());

    let logger = if prod_logger {
        builder.with_json().build().unwrap()
    } else {
        builder.build().unwrap()
    };

    Box::new(logger)
}

pub fn setup_local_logger(log_level: log::Level) {
    let logger = create_logger(log_level, false);
    log_reroute::reroute_boxed(Box::new(logger));

    ReportingLogger::init(
        Box::new(LocalReporter::new()),
        log::Level::Error.to_level_filter(),
    )
    .unwrap();
}

pub fn reset_logger(mut cx: FunctionContext) -> JsResult<JsUndefined> {
    let options = cx.argument::<JsObject>(0)?;

    let log_level_handle = options.get_value(&mut cx, "logLevel")?;
    let log_level = get_log_level_from_variable(log_level_handle, &mut cx)?;

    setup_local_logger(log_level);

    Ok(cx.undefined())
}

//============ sql planner ===================

struct JsModelContext(Rc<ModelContext>);

impl Finalize for JsModelContext {}

fn new_model_context(mut cx: FunctionContext) -> JsResult<JsBox<JsModelContext>> {
    Ok(cx.boxed(JsModelContext(Rc::new(ModelContext::new()))))
}

fn build_sql_and_params(mut cx: FunctionContext) -> JsResult<JsValue> {
    let model_context = cx.argument::<JsBox<JsModelContext>>(1)?.0.clone();
    neon_guarded_funcion_call(
        cx,
        move |context_holder: NativeContextHolder<_>, options: NativeBaseQueryOptions<_>| {
            let base_query = BaseQuery::try_new(
                context_holder.clone(),
                Rc::new(options),
                model_context.clone(),
            )?;

            base_query.build_sql_and_params()
        },
    )
}

fn debug_js_to_clrepr_to_js(mut cx: FunctionContext) -> JsResult<JsValue> {
    let arg = cx.argument::<JsValue>(0)?;
    let arg_clrep = CLRepr::from_js_ref(arg, &mut cx)?;

    arg_clrep.into_js(&mut cx)
}

pub fn register_module_exports<C: NodeConfiguration + 'static>(
    mut cx: ModuleContext,
) -> NeonResult<()> {
    cx.export_function("setupLogger", setup_logger)?;
    cx.export_function("resetLogger", reset_logger)?;
    cx.export_function("registerInterface", register_interface::<C>)?;
    cx.export_function("shutdownInterface", shutdown_interface)?;
    cx.export_function("execSql", exec_sql)?;
    cx.export_function("sql4sql", sql4sql)?;
    cx.export_function("rest4sql", rest4sql)?;
    cx.export_function("describeSqlParams", describe_sql_params)?;
    cx.export_function("getSqlFilters", get_sql_filters)?;
    cx.export_function("addSqlFilters", add_sql_filters)?;
    cx.export_function("setSqlFilters", set_sql_filters)?;
    cx.export_function("deleteSqlFilters", delete_sql_filters)?;
    cx.export_function("replaceSqlFilters", replace_sql_filters)?;
    cx.export_function("isFallbackBuild", is_fallback_build)?;
    cx.export_function("redactSqlLiterals", redact_sql_literals_js)?;
    cx.export_function("__js_to_clrepr_to_js", debug_js_to_clrepr_to_js)?;

    //============ sql planner exports ===================
    cx.export_function("newModelContext", new_model_context)?;
    cx.export_function("buildSqlAndParams", build_sql_and_params)?;

    //========= sql orchestrator exports =================
    crate::orchestrator::register_module(&mut cx)?;

    crate::template::template_register_module(&mut cx)?;

    #[cfg(feature = "bridge-test-harness")]
    crate::bridge_test_exports::register_module(&mut cx)?;

    #[cfg(feature = "python")]
    crate::python::python_register_module(&mut cx)?;

    Ok(())
}
