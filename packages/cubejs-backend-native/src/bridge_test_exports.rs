//! Test endpoints for the Tesseract bridge layer.
//!
//! These functions are exported on the native module under names prefixed with
//! `__testBridge` (e.g. `__testBridgeParseArgsNames`). They drive real V8
//! through the production bridge code so
//! that bridge logic can be regression-tested at the unit level rather than
//! only via end-to-end JS planner tests.

use cubenativeutils::wrappers::bridge_meta::{BridgeFieldKind, BridgeFieldMeta};
use cubenativeutils::wrappers::neon::neon_guarded_funcion_call;
use cubenativeutils::wrappers::object::{
    NativeArray, NativeFunction, NativeRustBox, NativeStruct, NativeType,
};
use cubenativeutils::wrappers::rust_handle::NativeRustHandle;
use cubenativeutils::wrappers::serializer::{NativeDeserialize, NativeSerialize};
use cubenativeutils::wrappers::{inner_types::InnerTypes, NativeContextHolder, NativeObjectHandle};
use cubenativeutils::CubeError;
use cubesqlplanner::cube_bridge::base_query_options::FilterValue;
use cubesqlplanner::cube_bridge::security_context::SecurityContext;
use cubesqlplanner::cube_bridge::{
    access_policy_definition::{
        access_policy_definition_bridge_fields_meta, AccessPolicyDefinition,
        NativeAccessPolicyDefinition,
    },
    access_policy_filter::{
        access_policy_filter_bridge_fields_meta, AccessPolicyFilter, NativeAccessPolicyFilter,
    },
    access_policy_row_level::{
        access_policy_row_level_bridge_fields_meta, AccessPolicyRowLevel,
        NativeAccessPolicyRowLevel,
    },
    base_query_options::{
        base_query_options_bridge_fields_meta, BaseQueryOptions, NativeBaseQueryOptions,
    },
    base_tools::{base_tools_bridge_fields_meta, BaseTools, NativeBaseTools},
    case_context_definition::{
        case_context_definition_bridge_fields_meta, CaseContextDefinition,
        NativeCaseContextDefinition,
    },
    case_context_item::{
        case_context_item_bridge_fields_meta, CaseContextItem, NativeCaseContextItem,
    },
    case_definition::{case_definition_bridge_fields_meta, CaseDefinition, NativeCaseDefinition},
    case_else_item::{case_else_item_bridge_fields_meta, CaseElseItem, NativeCaseElseItem},
    case_item::{case_item_bridge_fields_meta, CaseItem, NativeCaseItem},
    case_switch_definition::{
        case_switch_definition_bridge_fields_meta, CaseSwitchDefinition, NativeCaseSwitchDefinition,
    },
    case_switch_else_item::{
        case_switch_else_item_bridge_fields_meta, CaseSwitchElseItem, NativeCaseSwitchElseItem,
    },
    case_switch_item::{case_switch_item_bridge_fields_meta, CaseSwitchItem, NativeCaseSwitchItem},
    cube_definition::{cube_definition_bridge_fields_meta, CubeDefinition, NativeCubeDefinition},
    dimension_definition::{
        dimension_definition_bridge_fields_meta, DimensionDefinition, NativeDimensionDefinition,
    },
    driver_tools::{driver_tools_bridge_fields_meta, DriverTools, NativeDriverTools},
    evaluator::{cube_evaluator_bridge_fields_meta, CubeEvaluator, NativeCubeEvaluator},
    filter_group::{filter_group_bridge_fields_meta, NativeFilterGroup},
    filter_params::{filter_params_bridge_fields_meta, NativeFilterParams},
    filter_params_callback::{FilterParamsCallback, NativeFilterParamsCallback},
    geo_item::{geo_item_bridge_fields_meta, GeoItem, NativeGeoItem},
    granularity_definition::{
        granularity_definition_bridge_fields_meta, GranularityDefinition,
        NativeGranularityDefinition,
    },
    join_definition::{join_definition_bridge_fields_meta, JoinDefinition, NativeJoinDefinition},
    join_graph::{join_graph_bridge_fields_meta, JoinGraph, NativeJoinGraph},
    join_item::{join_item_bridge_fields_meta, JoinItem, NativeJoinItem},
    join_item_definition::{
        join_item_definition_bridge_fields_meta, JoinItemDefinition, NativeJoinItemDefinition,
    },
    measure_definition::{
        measure_definition_bridge_fields_meta, MeasureDefinition, NativeMeasureDefinition,
    },
    member_definition::{
        member_definition_bridge_fields_meta, MemberDefinition, NativeMemberDefinition,
    },
    member_expression::{
        expression_struct_bridge_fields_meta, member_expression_definition_bridge_fields_meta,
        ExpressionStruct, MemberExpressionDefinition, NativeExpressionStruct,
        NativeMemberExpressionDefinition,
    },
    member_order_by::{member_order_by_bridge_fields_meta, MemberOrderBy, NativeMemberOrderBy},
    model_context_options::{
        model_context_options_bridge_fields_meta, ModelContextOptions, NativeModelContextOptions,
    },
    multi_stage_filter::{
        multi_stage_filter_references_bridge_fields_meta, NativeMultiStageFilterReferences,
    },
    multi_stage_grain::{
        multi_stage_grain_references_bridge_fields_meta, NativeMultiStageGrainReferences,
    },
    pre_aggregation_description::{
        pre_aggregation_description_bridge_fields_meta, NativePreAggregationDescription,
        PreAggregationDescription,
    },
    pre_aggregation_obj::{pre_aggregation_obj_bridge_fields_meta, NativePreAggregationObj},
    pre_aggregation_time_dimension::{
        pre_aggregation_time_dimension_bridge_fields_meta, NativePreAggregationTimeDimension,
        PreAggregationTimeDimension,
    },
    security_context::{security_context_bridge_fields_meta, NativeSecurityContext},
    segment_definition::{
        segment_definition_bridge_fields_meta, NativeSegmentDefinition, SegmentDefinition,
    },
    sql_utils::{sql_utils_bridge_fields_meta, NativeSqlUtils},
    struct_with_sql_member::{
        struct_with_sql_member_bridge_fields_meta, NativeStructWithSqlMember, StructWithSqlMember,
    },
    timeshift_definition::{
        time_shift_definition_bridge_fields_meta, NativeTimeShiftDefinition, TimeShiftDefinition,
    },
    view_filter_definition::{
        view_filter_definition_bridge_fields_meta, NativeViewFilterDefinition,
    },
};
use cubesqlplanner::planner::access_policy::{PolicyFilter, QueryFilterValues, RowLevel};
use cubesqlplanner::planner::ModelContext;
use neon::prelude::*;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::rc::Rc;

enum InvokeStatus {
    Ok,
    Err(String),
    Skipped(String),
}

struct InvokeResult {
    entries: Vec<(&'static str, InvokeStatus)>,
}

impl InvokeResult {
    fn new() -> Self {
        Self {
            entries: Vec::new(),
        }
    }

    fn record<T>(&mut self, name: &'static str, result: Result<T, CubeError>) {
        let status = match result {
            Ok(_) => InvokeStatus::Ok,
            Err(e) => InvokeStatus::Err(e.to_string()),
        };
        self.entries.push((name, status));
    }

    fn skip(&mut self, name: &'static str, reason: &'static str) {
        self.entries
            .push((name, InvokeStatus::Skipped(reason.to_string())));
    }

    fn invoked_names(&self) -> HashSet<&'static str> {
        self.entries.iter().map(|(n, _)| *n).collect()
    }

    fn to_native<IT: InnerTypes>(
        &self,
        ctx: NativeContextHolder<IT>,
    ) -> Result<NativeObjectHandle<IT>, CubeError> {
        let map = ctx.empty_struct()?;
        for (name, status) in &self.entries {
            let entry = ctx.empty_struct()?;
            match status {
                InvokeStatus::Ok => {
                    entry.set_field("status", "ok".to_string().to_native(ctx.clone())?)?;
                }
                InvokeStatus::Err(msg) => {
                    entry.set_field("status", "error".to_string().to_native(ctx.clone())?)?;
                    entry.set_field("message", msg.to_string().to_native(ctx.clone())?)?;
                }
                InvokeStatus::Skipped(reason) => {
                    entry.set_field("status", "skipped".to_string().to_native(ctx.clone())?)?;
                    entry.set_field("reason", reason.to_string().to_native(ctx.clone())?)?;
                }
            }
            map.set_field(name, NativeObjectHandle::new(entry.into_object()))?;
        }
        Ok(NativeObjectHandle::new(map.into_object()))
    }
}

fn parse_args_names_inner<IT: InnerTypes>(
    context_holder: NativeContextHolder<IT>,
    js_fn: NativeObjectHandle<IT>,
) -> Result<NativeObjectHandle<IT>, CubeError> {
    let func = js_fn.to_function()?;
    let names = func.args_names()?;
    names.to_native(context_holder)
}

fn parse_args_names(cx: FunctionContext) -> JsResult<JsValue> {
    neon_guarded_funcion_call(
        cx,
        |context_holder: NativeContextHolder<_>, js_fn: NativeObjectHandle<_>| {
            parse_args_names_inner(context_holder, js_fn)
        },
    )
}

fn invoke_filter_params_callback_inner<IT: InnerTypes>(
    context_holder: NativeContextHolder<IT>,
    js_fn: NativeObjectHandle<IT>,
    args: Vec<String>,
) -> Result<NativeObjectHandle<IT>, CubeError> {
    let callback = NativeFilterParamsCallback::new(js_fn);
    let result = callback.call(&args)?;
    result.to_native(context_holder)
}

fn invoke_filter_params_callback(cx: FunctionContext) -> JsResult<JsValue> {
    neon_guarded_funcion_call(
        cx,
        |context_holder: NativeContextHolder<_>,
         js_fn: NativeObjectHandle<_>,
         args: Vec<String>| {
            invoke_filter_params_callback_inner(context_holder, js_fn, args)
        },
    )
}

fn unknown_bridge_err(name: &str) -> CubeError {
    CubeError::user(format!(
        "Unknown bridge type: {} (test harness dispatcher does not register it)",
        name
    ))
}

macro_rules! bridge_registry {
    ( $( $key:literal => $native:ident , $meta_fn:path , $invoke_fn:path );* $(;)? ) => {
        fn fields_meta_for_bridge(name: &str) -> Result<Vec<BridgeFieldMeta>, CubeError> {
            match name {
                $( $key => Ok($meta_fn()), )*
                other => Err(unknown_bridge_err(other)),
            }
        }

        fn try_new_bridge<IT: InnerTypes>(
            name: &str,
            obj: NativeObjectHandle<IT>,
        ) -> Result<(), CubeError> {
            match name {
                $( $key => { $native::try_new(obj)?; Ok(()) } )*
                other => Err(unknown_bridge_err(other)),
            }
        }

        fn invoke_bridge_dispatch<IT: InnerTypes>(
            name: &str,
            obj: NativeObjectHandle<IT>,
        ) -> Result<InvokeResult, CubeError> {
            match name {
                $( $key => {
                    let bridge = $native::try_new(obj)?;
                    Ok($invoke_fn(&bridge))
                } )*
                other => Err(unknown_bridge_err(other)),
            }
        }

        fn registered_bridge_names() -> &'static [&'static str] {
            &[ $( $key ),* ]
        }
    };
}

bridge_registry! {
    "accessPolicyDefinition"      => NativeAccessPolicyDefinition,      access_policy_definition_bridge_fields_meta,     invoke_access_policy_definition;
    "accessPolicyFilter"          => NativeAccessPolicyFilter,          access_policy_filter_bridge_fields_meta,         invoke_access_policy_filter;
    "accessPolicyRowLevel"        => NativeAccessPolicyRowLevel,        access_policy_row_level_bridge_fields_meta,      invoke_access_policy_row_level;
    "baseQueryOptions"            => NativeBaseQueryOptions,            base_query_options_bridge_fields_meta,            invoke_base_query_options;
    "baseTools"                   => NativeBaseTools,                   base_tools_bridge_fields_meta,                   invoke_base_tools;
    "caseContextDefinition"       => NativeCaseContextDefinition,       case_context_definition_bridge_fields_meta,      invoke_case_context_definition;
    "caseContextItem"             => NativeCaseContextItem,             case_context_item_bridge_fields_meta,            invoke_case_context_item;
    "caseDefinition"              => NativeCaseDefinition,              case_definition_bridge_fields_meta,              invoke_case_definition;
    "caseElseItem"                => NativeCaseElseItem,                case_else_item_bridge_fields_meta,               invoke_case_else_item;
    "caseItem"                    => NativeCaseItem,                    case_item_bridge_fields_meta,                    invoke_case_item;
    "caseSwitchDefinition"        => NativeCaseSwitchDefinition,        case_switch_definition_bridge_fields_meta,       invoke_case_switch_definition;
    "caseSwitchElseItem"          => NativeCaseSwitchElseItem,          case_switch_else_item_bridge_fields_meta,        invoke_case_switch_else_item;
    "caseSwitchItem"              => NativeCaseSwitchItem,              case_switch_item_bridge_fields_meta,             invoke_case_switch_item;
    "cubeDefinition"              => NativeCubeDefinition,              cube_definition_bridge_fields_meta,              invoke_cube_definition;
    "cubeEvaluator"               => NativeCubeEvaluator,               cube_evaluator_bridge_fields_meta,               invoke_cube_evaluator;
    "dimensionDefinition"         => NativeDimensionDefinition,         dimension_definition_bridge_fields_meta,         invoke_dimension_definition;
    "driverTools"                 => NativeDriverTools,                 driver_tools_bridge_fields_meta,                 invoke_driver_tools;
    "expressionStruct"            => NativeExpressionStruct,            expression_struct_bridge_fields_meta,            invoke_expression_struct;
    "filterGroup"                 => NativeFilterGroup,                 filter_group_bridge_fields_meta,                 invoke_filter_group;
    "filterParams"                => NativeFilterParams,                filter_params_bridge_fields_meta,                invoke_filter_params;
    "geoItem"                     => NativeGeoItem,                     geo_item_bridge_fields_meta,                     invoke_geo_item;
    "granularityDefinition"       => NativeGranularityDefinition,       granularity_definition_bridge_fields_meta,       invoke_granularity_definition;
    "joinDefinition"              => NativeJoinDefinition,              join_definition_bridge_fields_meta,              invoke_join_definition;
    "joinGraph"                   => NativeJoinGraph,                   join_graph_bridge_fields_meta,                   invoke_join_graph;
    "joinItem"                    => NativeJoinItem,                    join_item_bridge_fields_meta,                    invoke_join_item;
    "joinItemDefinition"          => NativeJoinItemDefinition,          join_item_definition_bridge_fields_meta,         invoke_join_item_definition;
    "measureDefinition"           => NativeMeasureDefinition,           measure_definition_bridge_fields_meta,           invoke_measure_definition;
    "memberDefinition"            => NativeMemberDefinition,            member_definition_bridge_fields_meta,            invoke_member_definition;
    "memberExpressionDefinition"  => NativeMemberExpressionDefinition,  member_expression_definition_bridge_fields_meta, invoke_member_expression_definition;
    "memberOrderBy"               => NativeMemberOrderBy,               member_order_by_bridge_fields_meta,              invoke_member_order_by;
    "modelContextOptions"         => NativeModelContextOptions,         model_context_options_bridge_fields_meta,        invoke_model_context_options;
    "multiStageFilter"            => NativeMultiStageFilterReferences,  multi_stage_filter_references_bridge_fields_meta, invoke_multi_stage_filter;
    "multiStageGrain"             => NativeMultiStageGrainReferences,   multi_stage_grain_references_bridge_fields_meta,  invoke_multi_stage_grain;
    "preAggregationDescription"   => NativePreAggregationDescription,   pre_aggregation_description_bridge_fields_meta,  invoke_pre_aggregation_description;
    "preAggregationObj"           => NativePreAggregationObj,           pre_aggregation_obj_bridge_fields_meta,          invoke_pre_aggregation_obj;
    "preAggregationTimeDimension" => NativePreAggregationTimeDimension, pre_aggregation_time_dimension_bridge_fields_meta, invoke_pre_aggregation_time_dimension;
    "securityContext"             => NativeSecurityContext,             security_context_bridge_fields_meta,             invoke_security_context;
    "segmentDefinition"           => NativeSegmentDefinition,           segment_definition_bridge_fields_meta,           invoke_segment_definition;
    "sqlUtils"                    => NativeSqlUtils,                    sql_utils_bridge_fields_meta,                    invoke_sql_utils;
    "structWithSqlMember"         => NativeStructWithSqlMember,         struct_with_sql_member_bridge_fields_meta,       invoke_struct_with_sql_member;
    "timeShiftDefinition"         => NativeTimeShiftDefinition,         time_shift_definition_bridge_fields_meta,        invoke_time_shift_definition;
    "viewFilterDefinition"        => NativeViewFilterDefinition,        view_filter_definition_bridge_fields_meta,       invoke_view_filter_definition;
}

fn list_bridge_fields_inner<IT: InnerTypes>(
    context_holder: NativeContextHolder<IT>,
    name: String,
) -> Result<NativeObjectHandle<IT>, CubeError> {
    let meta = fields_meta_for_bridge(&name)?;
    let arr = context_holder.empty_array()?;
    for (i, m) in meta.iter().enumerate() {
        let entry = context_holder.empty_struct()?;
        entry.set_field(
            "name",
            m.name.to_string().to_native(context_holder.clone())?,
        )?;
        entry.set_field(
            "jsName",
            m.js_name.to_string().to_native(context_holder.clone())?,
        )?;
        entry.set_field(
            "kind",
            m.kind
                .as_str()
                .to_string()
                .to_native(context_holder.clone())?,
        )?;
        entry.set_field("optional", m.optional.to_native(context_holder.clone())?)?;
        entry.set_field("vec", m.vec.to_native(context_holder.clone())?)?;
        arr.set(i as u32, NativeObjectHandle::new(entry.into_object()))?;
    }
    Ok(NativeObjectHandle::new(arr.into_object()))
}

fn list_bridge_fields(cx: FunctionContext) -> JsResult<JsValue> {
    neon_guarded_funcion_call(
        cx,
        |context_holder: NativeContextHolder<_>, name: String| {
            list_bridge_fields_inner(context_holder, name)
        },
    )
}

fn parse_bridge_inner<IT: InnerTypes>(
    context_holder: NativeContextHolder<IT>,
    name: String,
    obj: NativeObjectHandle<IT>,
) -> Result<NativeObjectHandle<IT>, CubeError> {
    try_new_bridge(&name, obj)?;
    true.to_native(context_holder)
}

fn parse_bridge(cx: FunctionContext) -> JsResult<JsValue> {
    neon_guarded_funcion_call(
        cx,
        |context_holder: NativeContextHolder<_>, name: String, obj: NativeObjectHandle<_>| {
            parse_bridge_inner(context_holder, name, obj)
        },
    )
}

fn invoke_bridge_inner<IT: InnerTypes>(
    context_holder: NativeContextHolder<IT>,
    name: String,
    obj: NativeObjectHandle<IT>,
) -> Result<NativeObjectHandle<IT>, CubeError> {
    let meta = fields_meta_for_bridge(&name)?;
    let result = invoke_bridge_dispatch(&name, obj)?;

    // Guard: per-bridge `invoke_<snake>` must touch every field/call that the
    // macro emits in meta. Drift here means a new trait method landed without
    // a matching invoke entry — silent coverage loss otherwise.
    let expected: HashSet<&'static str> = meta
        .iter()
        .filter(|m| matches!(m.kind, BridgeFieldKind::Field | BridgeFieldKind::Call))
        .map(|m| m.name)
        .collect();
    let invoked = result.invoked_names();
    if invoked != expected {
        let missing: Vec<_> = expected.difference(&invoked).copied().collect();
        let extra: Vec<_> = invoked.difference(&expected).copied().collect();
        return Err(CubeError::internal(format!(
            "invoke dispatcher out of sync with bridge_fields_meta for '{}': missing={:?}, extra={:?}",
            name, missing, extra,
        )));
    }

    result.to_native(context_holder)
}

fn invoke_bridge(cx: FunctionContext) -> JsResult<JsValue> {
    neon_guarded_funcion_call(
        cx,
        |context_holder: NativeContextHolder<_>, name: String, obj: NativeObjectHandle<_>| {
            invoke_bridge_inner(context_holder, name, obj)
        },
    )
}

fn list_bridge_names_inner<IT: InnerTypes>(
    context_holder: NativeContextHolder<IT>,
) -> Result<NativeObjectHandle<IT>, CubeError> {
    let names = registered_bridge_names();
    let arr = context_holder.empty_array()?;
    for (i, n) in names.iter().enumerate() {
        arr.set(i as u32, n.to_string().to_native(context_holder.clone())?)?;
    }
    Ok(NativeObjectHandle::new(arr.into_object()))
}

fn list_bridge_names(cx: FunctionContext) -> JsResult<JsValue> {
    neon_guarded_funcion_call(cx, |context_holder: NativeContextHolder<_>| {
        list_bridge_names_inner(context_holder)
    })
}

// ---------------------------------------------------------------------------
// Per-bridge invoke dispatchers.
//
// Every `#[nbridge(field)]` getter and every plain `#[nbridge]` call-method
// is invoked once. Field-getters get `r.record(name, bridge.method())` —
// success means the JS-side value was successfully read and deserialized.
// Call-methods get `r.record(name, bridge.method(<default-args>))` for
// methods whose argument types have an obvious default (String, bool, Vec,
// HashMap, JoinHintItem). Methods whose arguments include `Rc<dyn X>` or
// other custom types that cannot be synthesized in Rust without a real JS
// object are skipped via `r.skip(name, reason)`.
//
// The `invoke_bridge_inner` endpoint guards drift: if a method appears in
// `<snake>_bridge_fields_meta()` but is not recorded here, the whole
// invocation fails — silent coverage holes are not possible.
// ---------------------------------------------------------------------------

fn invoke_filter_group<IT: InnerTypes>(_b: &NativeFilterGroup<IT>) -> InvokeResult {
    InvokeResult::new()
}
fn invoke_filter_params<IT: InnerTypes>(_b: &NativeFilterParams<IT>) -> InvokeResult {
    InvokeResult::new()
}
fn invoke_security_context<IT: InnerTypes>(_b: &NativeSecurityContext<IT>) -> InvokeResult {
    InvokeResult::new()
}
fn invoke_sql_utils<IT: InnerTypes>(_b: &NativeSqlUtils<IT>) -> InvokeResult {
    InvokeResult::new()
}
fn invoke_pre_aggregation_obj<IT: InnerTypes>(_b: &NativePreAggregationObj<IT>) -> InvokeResult {
    InvokeResult::new()
}

fn invoke_geo_item<IT: InnerTypes>(b: &NativeGeoItem<IT>) -> InvokeResult {
    let mut r = InvokeResult::new();
    r.record("sql", b.sql());
    r
}
fn invoke_struct_with_sql_member<IT: InnerTypes>(
    b: &NativeStructWithSqlMember<IT>,
) -> InvokeResult {
    let mut r = InvokeResult::new();
    r.record("sql", b.sql());
    r
}
fn invoke_case_else_item<IT: InnerTypes>(b: &NativeCaseElseItem<IT>) -> InvokeResult {
    let mut r = InvokeResult::new();
    r.record("label", b.label());
    r
}
fn invoke_case_item<IT: InnerTypes>(b: &NativeCaseItem<IT>) -> InvokeResult {
    let mut r = InvokeResult::new();
    r.record("sql", b.sql());
    r.record("label", b.label());
    r
}
fn invoke_case_definition<IT: InnerTypes>(b: &NativeCaseDefinition<IT>) -> InvokeResult {
    let mut r = InvokeResult::new();
    r.record("when", b.when());
    r.record("else_label", b.else_label());
    r
}
fn invoke_case_switch_else_item<IT: InnerTypes>(b: &NativeCaseSwitchElseItem<IT>) -> InvokeResult {
    let mut r = InvokeResult::new();
    r.record("sql", b.sql());
    r
}
fn invoke_case_switch_item<IT: InnerTypes>(b: &NativeCaseSwitchItem<IT>) -> InvokeResult {
    let mut r = InvokeResult::new();
    r.record("sql", b.sql());
    r
}
fn invoke_case_switch_definition<IT: InnerTypes>(
    b: &NativeCaseSwitchDefinition<IT>,
) -> InvokeResult {
    let mut r = InvokeResult::new();
    r.record("switch", b.switch());
    r.record("when", b.when());
    r.record("else_sql", b.else_sql());
    r
}

fn invoke_case_context_item<IT: InnerTypes>(b: &NativeCaseContextItem<IT>) -> InvokeResult {
    let mut r = InvokeResult::new();
    r.record("context", b.context());
    r.record("sql", b.sql());
    r
}
fn invoke_case_context_definition<IT: InnerTypes>(
    b: &NativeCaseContextDefinition<IT>,
) -> InvokeResult {
    let mut r = InvokeResult::new();
    r.record("when", b.when());
    r.record("else_sql", b.else_sql());
    r
}

fn invoke_member_order_by<IT: InnerTypes>(b: &NativeMemberOrderBy<IT>) -> InvokeResult {
    let mut r = InvokeResult::new();
    r.record("sql", b.sql());
    r.record("dir", b.dir());
    r
}

fn invoke_member_definition<IT: InnerTypes>(b: &NativeMemberDefinition<IT>) -> InvokeResult {
    let mut r = InvokeResult::new();
    r.record("sql", b.sql());
    r
}

fn invoke_segment_definition<IT: InnerTypes>(b: &NativeSegmentDefinition<IT>) -> InvokeResult {
    let mut r = InvokeResult::new();
    r.record("sql", b.sql());
    r
}

fn invoke_join_item_definition<IT: InnerTypes>(b: &NativeJoinItemDefinition<IT>) -> InvokeResult {
    let mut r = InvokeResult::new();
    r.record("sql", b.sql());
    r
}
fn invoke_join_item<IT: InnerTypes>(b: &NativeJoinItem<IT>) -> InvokeResult {
    let mut r = InvokeResult::new();
    r.record("join", b.join());
    r
}
fn invoke_join_definition<IT: InnerTypes>(b: &NativeJoinDefinition<IT>) -> InvokeResult {
    let mut r = InvokeResult::new();
    r.record("joins", b.joins());
    r
}
fn invoke_join_graph<IT: InnerTypes>(b: &NativeJoinGraph<IT>) -> InvokeResult {
    let mut r = InvokeResult::new();
    r.record("build_join", b.build_join(vec![]));
    r
}

fn invoke_granularity_definition<IT: InnerTypes>(
    b: &NativeGranularityDefinition<IT>,
) -> InvokeResult {
    let mut r = InvokeResult::new();
    r.record("sql", b.sql());
    r
}
fn invoke_pre_aggregation_time_dimension<IT: InnerTypes>(
    b: &NativePreAggregationTimeDimension<IT>,
) -> InvokeResult {
    let mut r = InvokeResult::new();
    r.record("dimension", b.dimension());
    r
}

fn invoke_time_shift_definition<IT: InnerTypes>(b: &NativeTimeShiftDefinition<IT>) -> InvokeResult {
    let mut r = InvokeResult::new();
    r.record("sql", b.sql());
    r
}

fn invoke_view_filter_definition<IT: InnerTypes>(
    _b: &NativeViewFilterDefinition<IT>,
) -> InvokeResult {
    InvokeResult::new()
}

fn invoke_access_policy_definition<IT: InnerTypes>(
    b: &NativeAccessPolicyDefinition<IT>,
) -> InvokeResult {
    let mut r = InvokeResult::new();
    r.record("conditions", b.conditions());
    r.record("row_level", b.row_level());
    r
}

fn invoke_access_policy_row_level<IT: InnerTypes>(
    b: &NativeAccessPolicyRowLevel<IT>,
) -> InvokeResult {
    let mut r = InvokeResult::new();
    r.record("filters", b.filters());
    r
}

fn invoke_access_policy_filter<IT: InnerTypes>(b: &NativeAccessPolicyFilter<IT>) -> InvokeResult {
    let mut r = InvokeResult::new();
    r.record("values", b.values());
    r.record("and", b.and());
    r.record("or", b.or());
    r
}

fn invoke_model_context_options<IT: InnerTypes>(b: &NativeModelContextOptions<IT>) -> InvokeResult {
    let mut r = InvokeResult::new();
    r.record("access_policies", b.access_policies());
    r
}

fn invoke_cube_definition<IT: InnerTypes>(b: &NativeCubeDefinition<IT>) -> InvokeResult {
    let mut r = InvokeResult::new();
    r.record("sql_table", b.sql_table());
    r.record("sql", b.sql());
    r.record("default_filters", b.default_filters());
    r.record("joins", b.joins());
    r
}

fn invoke_dimension_definition<IT: InnerTypes>(b: &NativeDimensionDefinition<IT>) -> InvokeResult {
    let mut r = InvokeResult::new();
    r.record("sql", b.sql());
    r.record("case", b.case());
    r.record("latitude", b.latitude());
    r.record("longitude", b.longitude());
    r.record("time_shift", b.time_shift());
    r.record("filter", b.filter());
    r.record("mask_sql", b.mask_sql());
    r
}

fn invoke_measure_definition<IT: InnerTypes>(b: &NativeMeasureDefinition<IT>) -> InvokeResult {
    let mut r = InvokeResult::new();
    r.record("sql", b.sql());
    r.record("case", b.case());
    r.record("filters", b.filters());
    r.record("filter", b.filter());
    r.record("grain", b.grain());
    r.record("drill_filters", b.drill_filters());
    r.record("order_by", b.order_by());
    r.record("mask_sql", b.mask_sql());
    r
}

fn invoke_multi_stage_filter<IT: InnerTypes>(
    _b: &NativeMultiStageFilterReferences<IT>,
) -> InvokeResult {
    // MultiStageFilterReferences exposes only serde-static fields (no trait
    // methods), so there is nothing to round-trip here beyond what `try_new`
    // already validates. Returning an empty `InvokeResult` matches the
    // pattern used by other static-only bridges (e.g. filterGroup).
    InvokeResult::new()
}

fn invoke_multi_stage_grain<IT: InnerTypes>(
    _b: &NativeMultiStageGrainReferences<IT>,
) -> InvokeResult {
    // Static-only bridge — same shape as `invoke_multi_stage_filter`.
    InvokeResult::new()
}

fn invoke_expression_struct<IT: InnerTypes>(b: &NativeExpressionStruct<IT>) -> InvokeResult {
    let mut r = InvokeResult::new();
    r.record("add_filters", b.add_filters());
    r
}

fn invoke_member_expression_definition<IT: InnerTypes>(
    b: &NativeMemberExpressionDefinition<IT>,
) -> InvokeResult {
    let mut r = InvokeResult::new();
    r.record("expression", b.expression());
    r
}

fn invoke_pre_aggregation_description<IT: InnerTypes>(
    b: &NativePreAggregationDescription<IT>,
) -> InvokeResult {
    let mut r = InvokeResult::new();
    r.record("measure_references", b.measure_references());
    r.record("dimension_references", b.dimension_references());
    r.record("time_dimension_reference", b.time_dimension_reference());
    r.record("segment_references", b.segment_references());
    r.record("rollup_references", b.rollup_references());
    r.record("time_dimension_references", b.time_dimension_references());
    r
}

fn invoke_base_query_options<IT: InnerTypes>(b: &NativeBaseQueryOptions<IT>) -> InvokeResult {
    let mut r = InvokeResult::new();
    r.record("measures", b.measures());
    r.record("dimensions", b.dimensions());
    r.record("segments", b.segments());
    r.record("cube_evaluator", b.cube_evaluator());
    r.record("base_tools", b.base_tools());
    r.record("join_graph", b.join_graph());
    r.record("security_context", b.security_context());
    r.record("join_hints", b.join_hints());
    r.record("subquery_joins", b.subquery_joins());
    r
}

fn invoke_base_tools<IT: InnerTypes>(b: &NativeBaseTools<IT>) -> InvokeResult {
    let mut r = InvokeResult::new();
    r.record("driver_tools", b.driver_tools(false));
    r.record("sql_templates", b.sql_templates());
    r.record("sql_utils_for_rust", b.sql_utils_for_rust());
    r.record("get_allocated_params", b.get_allocated_params());
    r.record("all_cube_members", b.all_cube_members("Orders".to_string()));
    r.record(
        "interval_and_minimal_time_unit",
        b.interval_and_minimal_time_unit("1 day".to_string()),
    );
    r.record(
        "get_pre_aggregation_by_name",
        b.get_pre_aggregation_by_name("Orders".to_string(), "main".to_string()),
    );
    r.record(
        "pre_aggregation_table_name",
        b.pre_aggregation_table_name("Orders".to_string(), "main".to_string()),
    );
    r.record("join_tree_for_hints", b.join_tree_for_hints(vec![]));
    r.record("try_join_tree_for_hints", b.try_join_tree_for_hints(vec![]));
    r.skip(
        "compile_member_sql",
        "Rc<dyn MemberSql> argument has no auto-default in Rust",
    );
    r.skip(
        "evaluate_query_context_condition",
        "Rc<dyn MemberSql> argument has no auto-default in Rust",
    );
    r
}

fn invoke_driver_tools<IT: InnerTypes>(b: &NativeDriverTools<IT>) -> InvokeResult {
    let mut r = InvokeResult::new();
    let s = || "x".to_string();
    r.record("convert_tz", b.convert_tz(s()));
    r.record("time_grouped_column", b.time_grouped_column(s(), s()));
    r.record("sql_templates", b.sql_templates());
    r.record("timestamp_precision", b.timestamp_precision());
    r.record("time_stamp_cast", b.time_stamp_cast(s()));
    r.record("date_time_cast", b.date_time_cast(s()));
    r.record("in_db_time_zone", b.in_db_time_zone(s()));
    r.record("get_allocated_params", b.get_allocated_params());
    r.record("should_reuse_params", b.should_reuse_params());
    r.record("subtract_interval", b.subtract_interval(s(), s()));
    r.record("add_interval", b.add_interval(s(), s()));
    r.record("interval_string", b.interval_string(s()));
    r.record("add_timestamp_interval", b.add_timestamp_interval(s(), s()));
    r.record(
        "interval_and_minimal_time_unit",
        b.interval_and_minimal_time_unit(s()),
    );
    r.record("hll_init", b.hll_init(s()));
    r.record("hll_merge_only", b.hll_merge_only(s()));
    r.record("hll_cardinality_merge", b.hll_cardinality_merge(s()));
    r.record("count_distinct_approx", b.count_distinct_approx(s()));
    r.record(
        "support_generated_series_for_custom_td",
        b.support_generated_series_for_custom_td(),
    );
    r.record("date_bin", b.date_bin(s(), s(), s()));
    r
}

fn invoke_cube_evaluator<IT: InnerTypes>(b: &NativeCubeEvaluator<IT>) -> InvokeResult {
    let mut r = InvokeResult::new();
    let s = || "x".to_string();
    r.record("parse_path", b.parse_path(s(), s()));
    r.record("measure_by_path", b.measure_by_path(s()));
    r.record("dimension_by_path", b.dimension_by_path(s()));
    r.record("segment_by_path", b.segment_by_path(s()));
    r.record("cube_from_path", b.cube_from_path(s()));
    r.record("is_measure", b.is_measure(vec![s()]));
    r.record("is_dimension", b.is_dimension(vec![s()]));
    r.record("is_segment", b.is_segment(vec![s()]));
    r.record("cube_exists", b.cube_exists(s()));
    r.record("resolve_granularity", b.resolve_granularity(vec![s()]));
    r.record(
        "pre_aggregations_for_cube_as_array",
        b.pre_aggregations_for_cube_as_array(s()),
    );
    r.record(
        "pre_aggregation_description_by_name",
        b.pre_aggregation_description_by_name(s(), s()),
    );
    r.skip(
        "evaluate_rollup_references",
        "Rc<dyn MemberSql> argument has no auto-default in Rust",
    );
    r
}

#[derive(Debug)]
struct RustBoxProbe {
    value: f64,
    label: String,
}

/// Distinct probe used to exercise the type-mismatch branch of
/// `NativeRustHandle::downcast`: callers create an `Alt` box and try to
/// unwrap it as `RustBoxProbe`, which must fail with a message that names
/// both the source and target types.
#[derive(Debug)]
struct RustBoxProbeAlt {
    #[allow(dead_code)]
    note: String,
}

#[derive(serde::Serialize)]
struct RustBoxProbeView {
    value: f64,
    label: String,
    type_name: String,
}

fn rust_box_create_inner<IT: InnerTypes>(
    context: NativeContextHolder<IT>,
    value: f64,
    label: String,
) -> Result<NativeObjectHandle<IT>, CubeError> {
    let handle = NativeRustHandle::new(RustBoxProbe { value, label });
    let rust_box = context.rust_box(handle)?;
    Ok(NativeObjectHandle::new(rust_box.into_object()))
}

fn rust_box_create(cx: FunctionContext) -> JsResult<JsValue> {
    neon_guarded_funcion_call(
        cx,
        |context_holder: NativeContextHolder<_>, value: f64, label: String| {
            rust_box_create_inner(context_holder, value, label)
        },
    )
}

fn rust_box_create_alt_inner<IT: InnerTypes>(
    context: NativeContextHolder<IT>,
    note: String,
) -> Result<NativeObjectHandle<IT>, CubeError> {
    let handle = NativeRustHandle::new(RustBoxProbeAlt { note });
    let rust_box = context.rust_box(handle)?;
    Ok(NativeObjectHandle::new(rust_box.into_object()))
}

fn rust_box_create_alt(cx: FunctionContext) -> JsResult<JsValue> {
    neon_guarded_funcion_call(
        cx,
        |context_holder: NativeContextHolder<_>, note: String| {
            rust_box_create_alt_inner(context_holder, note)
        },
    )
}

fn rust_box_unwrap_inner<IT: InnerTypes>(
    _context: NativeContextHolder<IT>,
    obj: NativeObjectHandle<IT>,
) -> Result<RustBoxProbeView, CubeError> {
    let rust_box = obj.into_rust_box()?;
    let probe = rust_box.handle().downcast::<RustBoxProbe>()?;
    Ok(RustBoxProbeView {
        value: probe.value,
        label: probe.label.clone(),
        type_name: rust_box.handle().type_name().to_string(),
    })
}

fn rust_box_unwrap(cx: FunctionContext) -> JsResult<JsValue> {
    neon_guarded_funcion_call(
        cx,
        |context_holder: NativeContextHolder<_>, obj: NativeObjectHandle<_>| {
            rust_box_unwrap_inner(context_holder, obj)
        },
    )
}

/// Mirrors the shapes Tesseract bridges deserialize through serde.
#[derive(serde::Deserialize, serde::Serialize)]
struct DeserializeProbe {
    name: String,
    label: Option<String>,
    ratio: f64,
    weight: f32,
    ids: Vec<i64>,
    tags: BTreeMap<String, String>,
}

fn to_json<T: serde::Serialize>(value: &T) -> Result<String, CubeError> {
    serde_json::to_string(value).map_err(|e| CubeError::internal(e.to_string()))
}

fn deserialize_sql_templates<IT: InnerTypes>(
    obj: NativeObjectHandle<IT>,
) -> Result<HashMap<String, HashMap<String, String>>, CubeError> {
    // Same target type as `NativeSqlTemplatesRender::from_native`.
    HashMap::<String, HashMap<String, String>>::from_native(obj)
}

fn deserialize_json(cx: FunctionContext) -> JsResult<JsValue> {
    neon_guarded_funcion_call(
        cx,
        |_context_holder: NativeContextHolder<_>, obj: NativeObjectHandle<_>| {
            to_json(&serde_json::Value::from_native(obj)?)
        },
    )
}

fn deserialize_typed(cx: FunctionContext) -> JsResult<JsValue> {
    neon_guarded_funcion_call(
        cx,
        |_context_holder: NativeContextHolder<_>, obj: NativeObjectHandle<_>| {
            to_json(&DeserializeProbe::from_native(obj)?)
        },
    )
}

fn deserialize_sql_templates_json(cx: FunctionContext) -> JsResult<JsValue> {
    neon_guarded_funcion_call(
        cx,
        |_context_holder: NativeContextHolder<_>, obj: NativeObjectHandle<_>| {
            let sorted = deserialize_sql_templates(obj)?
                .into_iter()
                .map(|(k, v)| (k, v.into_iter().collect::<BTreeMap<_, _>>()))
                .collect::<BTreeMap<_, _>>();
            to_json(&sorted)
        },
    )
}

/// Loops natively so a benchmark measures the deserializer rather than the
/// JS -> N-API hop.
fn deserialize_loop_inner<IT: InnerTypes>(
    kind: &str,
    obj: NativeObjectHandle<IT>,
    iterations: u32,
) -> Result<f64, CubeError> {
    let mut entries = 0usize;
    for _ in 0..iterations {
        entries += match kind {
            "json" => match serde_json::Value::from_native(obj.clone())? {
                serde_json::Value::Object(m) => m.len(),
                serde_json::Value::Array(a) => a.len(),
                _ => 1,
            },
            "sqlTemplates" => deserialize_sql_templates(obj.clone())?.len(),
            "cubeStatic" => {
                cubesqlplanner::cube_bridge::cube_definition::CubeDefinitionStatic::from_native(
                    obj.clone(),
                )?
                .name
                .len()
            }
            "measureStatic" => {
                cubesqlplanner::cube_bridge::measure_definition::MeasureDefinitionStatic::from_native(
                    obj.clone(),
                )?
                .measure_type
                .len()
            }
            _ => return Err(CubeError::user(format!("Unknown deserialize kind: {kind}"))),
        };
    }
    Ok(entries as f64)
}

fn deserialize_loop(cx: FunctionContext) -> JsResult<JsValue> {
    neon_guarded_funcion_call(
        cx,
        |_context_holder: NativeContextHolder<_>,
         kind: String,
         obj: NativeObjectHandle<_>,
         iterations: u32| { deserialize_loop_inner(&kind, obj, iterations) },
    )
}

#[derive(serde::Serialize)]
#[serde(untagged)]
enum PolicyFilterView {
    Member {
        member: String,
        operator: String,
        values: Option<Vec<FilterValue>>,
    },
    And {
        and: Vec<PolicyFilterView>,
    },
    Or {
        or: Vec<PolicyFilterView>,
    },
}

impl PolicyFilterView {
    fn new(filter: &PolicyFilter<QueryFilterValues>) -> Self {
        match filter {
            PolicyFilter::Member {
                member,
                operator,
                values,
            } => Self::Member {
                member: member.clone(),
                operator: operator.clone(),
                values: values.clone(),
            },
            PolicyFilter::And(items) => Self::And {
                and: items.iter().map(Self::new).collect(),
            },
            PolicyFilter::Or(items) => Self::Or {
                or: items.iter().map(Self::new).collect(),
            },
        }
    }
}

#[derive(serde::Serialize)]
struct QueryAccessPolicyView {
    #[serde(rename = "rowFilters", skip_serializing_if = "Option::is_none")]
    row_filters: Option<Vec<PolicyFilterView>>,
}

fn compile_access_policies_inner<IT: InnerTypes>(
    model_context: Rc<ModelContext>,
    cubes: Vec<String>,
    security_context: NativeSecurityContext<IT>,
    user_groups: Vec<String>,
) -> Result<BTreeMap<String, Option<Vec<QueryAccessPolicyView>>>, CubeError> {
    let security_context: Rc<dyn SecurityContext> = Rc::new(security_context);
    let user_groups = user_groups.into_iter().collect::<HashSet<_>>();
    let compiled = model_context.access_policies().compile(
        cubes.iter().map(|cube| cube.as_str()),
        &security_context,
        &user_groups,
    )?;
    Ok(cubes
        .iter()
        .map(|cube| {
            let policies = compiled.for_cube(cube).map(|policies| {
                policies
                    .iter()
                    .map(|policy| QueryAccessPolicyView {
                        row_filters: match policy.row_level() {
                            RowLevel::All => None,
                            RowLevel::Filtered(filters) => {
                                Some(filters.iter().map(PolicyFilterView::new).collect())
                            }
                        },
                    })
                    .collect()
            });
            (cube.clone(), policies)
        })
        .collect())
}

// Compiles in a call of its own, after the call that created the model context.
fn compile_access_policies(mut cx: FunctionContext) -> JsResult<JsValue> {
    let model_context_handle = cx.argument::<JsBox<NativeRustHandle>>(0)?;
    let model_context = match NativeRustHandle::downcast::<ModelContext>(&model_context_handle) {
        Ok(model_context) => model_context,
        Err(e) => return cx.throw_error(e.message),
    };
    neon_guarded_funcion_call(
        cx,
        move |_context_holder: NativeContextHolder<_>,
              _model_context: NativeObjectHandle<_>,
              cubes: Vec<String>,
              security_context: NativeSecurityContext<_>,
              user_groups: Vec<String>| {
            compile_access_policies_inner(
                model_context.clone(),
                cubes,
                security_context,
                user_groups,
            )
        },
    )
}

pub fn register_module(cx: &mut ModuleContext) -> NeonResult<()> {
    cx.export_function("__testBridgeCompileAccessPolicies", compile_access_policies)?;
    cx.export_function("__testBridgeParseArgsNames", parse_args_names)?;
    cx.export_function(
        "__testBridgeInvokeFilterParamsCallback",
        invoke_filter_params_callback,
    )?;
    cx.export_function("__testBridgeListFields", list_bridge_fields)?;
    cx.export_function("__testBridgeParse", parse_bridge)?;
    cx.export_function("__testBridgeInvoke", invoke_bridge)?;
    cx.export_function("__testBridgeListBridgeNames", list_bridge_names)?;
    cx.export_function("__testBridgeRustBoxCreate", rust_box_create)?;
    cx.export_function("__testBridgeRustBoxCreateAlt", rust_box_create_alt)?;
    cx.export_function("__testBridgeRustBoxUnwrap", rust_box_unwrap)?;
    cx.export_function("__testBridgeDeserializeJson", deserialize_json)?;
    cx.export_function("__testBridgeDeserializeTyped", deserialize_typed)?;
    cx.export_function(
        "__testBridgeDeserializeSqlTemplates",
        deserialize_sql_templates_json,
    )?;
    cx.export_function("__testBridgeDeserializeLoop", deserialize_loop)?;
    Ok(())
}
