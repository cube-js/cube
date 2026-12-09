use super::{convert_sql_to_cube_query, CompilationResult, QueryPlan};
use crate::{
    compile::{
        engine::df::{scan::MemberField, wrapper::SqlQuery},
        DatabaseProtocol, StatusFlags,
    },
    config::{ConfigObj, ConfigObjImpl},
    sql::{
        auth_service::SqlAuthServiceAuthenticateRequest, compiler_cache::CompilerCacheImpl,
        dataframe::batches_to_dataframe, pg_auth_service::PostgresAuthServiceDefaultImpl,
        AuthContextRef, AuthenticateResponse, HttpAuthContext, ServerManager, Session,
        SessionManager, SessionOptions, SqlAuthService,
    },
    transport::{
        CubeMeta, CubeMetaDimension, CubeMetaJoin, CubeMetaMeasure, CubeMetaSegment,
        CubeStreamReceiver, LoadRequestMeta, MetaContext, SpanId, SqlGenerator, SqlResponse,
        SqlTemplates, TransportLoadRequestQuery, TransportLoadResponseColumnar, TransportService,
        CUBE_STORE_DATA_SOURCE,
    },
    CubeError, CubeErrorCauseType,
};
use async_trait::async_trait;
use cubeclient::models::V1CubeMetaType;
use datafusion::{arrow::datatypes::SchemaRef, dataframe::DataFrame as DFDataFrame};
use std::future::Future;
use std::{collections::HashMap, env, ops::Deref, sync::Arc};
use uuid::Uuid;

#[cfg(test)]
mod mssql_boolean_contexts;
#[cfg(test)]
pub(crate) use mssql_boolean_contexts::{mssql_boolean_fixture, mssql_boolean_templates};
#[cfg(test)]
mod test_boolean_context;

pub mod rewrite_engine;
#[cfg(test)]
pub mod test_bi_workarounds;
#[cfg(test)]
pub mod test_copy;
#[cfg(test)]
pub mod test_cube_join;
#[cfg(test)]
pub mod test_cube_join_grouped;
#[cfg(test)]
pub mod test_cube_join_views;
#[cfg(test)]
pub mod test_cube_scan;
#[cfg(test)]
pub mod test_df_execution;
#[cfg(test)]
pub mod test_extended_protocol;
#[cfg(test)]
pub mod test_filters;
#[cfg(test)]
pub mod test_introspection;
#[cfg(test)]
pub mod test_plan_reuse;
#[cfg(test)]
pub mod test_udfs;
#[cfg(test)]
pub mod test_user_change;
#[cfg(test)]
pub mod test_wrapper;
pub mod utils;
use crate::compile::engine::df::scan::CacheMode;
use crate::compile::{
    arrow::record_batch::RecordBatch, engine::df::scan::convert_transport_response,
};
pub use utils::*;

pub fn get_test_meta() -> Vec<CubeMeta> {
    vec![
        CubeMeta {
            name: "KibanaSampleDataEcommerce".to_string(),
            description: Some("Sample data for tracking eCommerce orders from Kibana".to_string()),
            title: None,
            r#type: V1CubeMetaType::Cube,
            dimensions: vec![
                CubeMetaDimension {
                    name: "KibanaSampleDataEcommerce.id".to_string(),
                    r#type: "number".to_string(),
                    ..CubeMetaDimension::default()
                },
                CubeMetaDimension {
                    name: "KibanaSampleDataEcommerce.order_date".to_string(),
                    r#type: "time".to_string(),
                    ..CubeMetaDimension::default()
                },
                CubeMetaDimension {
                    name: "KibanaSampleDataEcommerce.last_mod".to_string(),
                    r#type: "time".to_string(),
                    ..CubeMetaDimension::default()
                },
                CubeMetaDimension {
                    name: "KibanaSampleDataEcommerce.customer_gender".to_string(),
                    description: Some("Customer gender".to_string()),
                    r#type: "string".to_string(),
                    ..CubeMetaDimension::default()
                },
                CubeMetaDimension {
                    name: "KibanaSampleDataEcommerce.notes".to_string(),
                    r#type: "string".to_string(),
                    ..CubeMetaDimension::default()
                },
                CubeMetaDimension {
                    name: "KibanaSampleDataEcommerce.taxful_total_price".to_string(),
                    r#type: "number".to_string(),
                    ..CubeMetaDimension::default()
                },
                CubeMetaDimension {
                    name: "KibanaSampleDataEcommerce.has_subscription".to_string(),
                    r#type: "boolean".to_string(),
                    ..CubeMetaDimension::default()
                },
            ],
            measures: vec![
                CubeMetaMeasure {
                    name: "KibanaSampleDataEcommerce.count".to_string(),
                    title: None,
                    short_title: None,
                    description: Some("Events count".to_string()),
                    r#type: "number".to_string(),
                    agg_type: Some("count".to_string()),
                    meta: None,
                    alias_member: None,
                    format: None,
                    format_description: None,
                    currency: None,
                    cumulative: None,
                    synthetic: None,
                },
                CubeMetaMeasure {
                    name: "KibanaSampleDataEcommerce.maxPrice".to_string(),
                    title: None,
                    short_title: None,
                    description: None,
                    r#type: "number".to_string(),
                    agg_type: Some("max".to_string()),
                    meta: None,
                    alias_member: None,
                    format: None,
                    format_description: None,
                    currency: None,
                    cumulative: None,
                    synthetic: None,
                },
                CubeMetaMeasure {
                    name: "KibanaSampleDataEcommerce.sumPrice".to_string(),
                    title: None,
                    short_title: None,
                    description: None,
                    r#type: "number".to_string(),
                    agg_type: Some("sum".to_string()),
                    meta: None,
                    alias_member: None,
                    format: None,
                    format_description: None,
                    currency: None,
                    cumulative: None,
                    synthetic: None,
                },
                CubeMetaMeasure {
                    name: "KibanaSampleDataEcommerce.minPrice".to_string(),
                    title: None,
                    short_title: None,
                    description: None,
                    r#type: "number".to_string(),
                    agg_type: Some("min".to_string()),
                    meta: None,
                    alias_member: None,
                    format: None,
                    format_description: None,
                    currency: None,
                    cumulative: None,
                    synthetic: None,
                },
                CubeMetaMeasure {
                    name: "KibanaSampleDataEcommerce.avgPrice".to_string(),
                    title: None,
                    short_title: None,
                    description: None,
                    r#type: "number".to_string(),
                    agg_type: Some("avg".to_string()),
                    meta: None,
                    alias_member: None,
                    format: None,
                    format_description: None,
                    currency: None,
                    cumulative: None,
                    synthetic: None,
                },
                CubeMetaMeasure {
                    name: "KibanaSampleDataEcommerce.countDistinct".to_string(),
                    title: None,
                    short_title: None,
                    description: None,
                    r#type: "number".to_string(),
                    agg_type: Some("countDistinct".to_string()),
                    meta: None,
                    alias_member: None,
                    format: None,
                    format_description: None,
                    currency: None,
                    cumulative: None,
                    synthetic: None,
                },
            ],
            segments: vec![
                CubeMetaSegment {
                    name: "KibanaSampleDataEcommerce.is_male".to_string(),
                    title: "Ecommerce Male".to_string(),
                    description: Some("Male users segment".to_string()),
                    short_title: "Male".to_string(),
                    meta: None,
                },
                CubeMetaSegment {
                    name: "KibanaSampleDataEcommerce.is_female".to_string(),
                    title: "Ecommerce Female".to_string(),
                    description: None,
                    short_title: "Female".to_string(),
                    meta: None,
                },
            ],
            joins: Some(vec![CubeMetaJoin {
                name: "Logs".to_string(),
                relationship: "belongsTo".to_string(),
            }]),
            folders: None,
            nested_folders: None,
            hierarchies: None,
            meta: None,
        },
        CubeMeta {
            name: "Logs".to_string(),
            description: None,
            title: None,
            r#type: V1CubeMetaType::Cube,
            dimensions: vec![
                CubeMetaDimension {
                    name: "Logs.id".to_string(),
                    r#type: "number".to_string(),
                    ..CubeMetaDimension::default()
                },
                CubeMetaDimension {
                    name: "Logs.read".to_string(),
                    r#type: "boolean".to_string(),
                    ..CubeMetaDimension::default()
                },
                CubeMetaDimension {
                    name: "Logs.content".to_string(),
                    r#type: "string".to_string(),
                    ..CubeMetaDimension::default()
                },
            ],
            measures: vec![
                CubeMetaMeasure {
                    name: "Logs.agentCount".to_string(),
                    title: None,
                    short_title: None,
                    description: None,
                    r#type: "number".to_string(),
                    agg_type: Some("countDistinct".to_string()),
                    meta: None,
                    alias_member: None,
                    format: None,
                    format_description: None,
                    currency: None,
                    cumulative: None,
                    synthetic: None,
                },
                CubeMetaMeasure {
                    name: "Logs.agentCountApprox".to_string(),
                    title: None,
                    short_title: None,
                    description: None,
                    r#type: "number".to_string(),
                    agg_type: Some("countDistinctApprox".to_string()),
                    meta: None,
                    alias_member: None,
                    format: None,
                    format_description: None,
                    currency: None,
                    cumulative: None,
                    synthetic: None,
                },
            ],
            segments: vec![],
            joins: Some(vec![CubeMetaJoin {
                name: "NumberCube".to_string(),
                relationship: "belongsTo".to_string(),
            }]),
            folders: None,
            nested_folders: None,
            hierarchies: None,
            meta: None,
        },
        CubeMeta {
            name: "NumberCube".to_string(),
            description: None,
            title: None,
            r#type: V1CubeMetaType::Cube,
            dimensions: vec![],
            measures: vec![CubeMetaMeasure {
                name: "NumberCube.someNumber".to_string(),
                title: None,
                short_title: None,
                description: None,
                r#type: "number".to_string(),
                agg_type: Some("number".to_string()),
                meta: None,
                alias_member: None,
                format: None,
                format_description: None,
                currency: None,
                cumulative: None,
                synthetic: None,
            }],
            segments: vec![],
            joins: None,
            folders: None,
            nested_folders: None,
            hierarchies: None,
            meta: None,
        },
        CubeMeta {
            name: "WideCube".to_string(),
            description: None,
            title: None,
            r#type: V1CubeMetaType::Cube,
            dimensions: (0..100)
                .map(|i| CubeMetaDimension {
                    name: format!("WideCube.dim{}", i),
                    r#type: "number".to_string(),
                    ..CubeMetaDimension::default()
                })
                .collect(),
            measures: (0..100)
                .map(|i| CubeMetaMeasure {
                    name: format!("WideCube.measure{}", i),
                    r#type: "number".to_string(),
                    agg_type: Some("number".to_string()),
                    title: None,
                    short_title: None,
                    description: None,
                    meta: None,
                    alias_member: None,
                    format: None,
                    format_description: None,
                    currency: None,
                    cumulative: None,
                    synthetic: None,
                })
                .chain(
                    vec![
                        CubeMetaMeasure {
                            name: "WideCube.count".to_string(),
                            title: None,
                            short_title: None,
                            description: None,
                            r#type: "number".to_string(),
                            agg_type: Some("count".to_string()),
                            meta: None,
                            alias_member: None,
                            format: None,
                            format_description: None,
                            currency: None,
                            cumulative: None,
                            synthetic: None,
                        },
                        CubeMetaMeasure {
                            name: "WideCube.maxPrice".to_string(),
                            title: None,
                            short_title: None,
                            description: None,
                            r#type: "number".to_string(),
                            agg_type: Some("max".to_string()),
                            meta: None,
                            alias_member: None,
                            format: None,
                            format_description: None,
                            currency: None,
                            cumulative: None,
                            synthetic: None,
                        },
                        CubeMetaMeasure {
                            name: "WideCube.minPrice".to_string(),
                            title: None,
                            short_title: None,
                            description: None,
                            r#type: "number".to_string(),
                            agg_type: Some("min".to_string()),
                            meta: None,
                            alias_member: None,
                            format: None,
                            format_description: None,
                            currency: None,
                            cumulative: None,
                            synthetic: None,
                        },
                        CubeMetaMeasure {
                            name: "WideCube.avgPrice".to_string(),
                            title: None,
                            short_title: None,
                            description: None,
                            r#type: "number".to_string(),
                            agg_type: Some("avg".to_string()),
                            meta: None,
                            alias_member: None,
                            format: None,
                            format_description: None,
                            currency: None,
                            cumulative: None,
                            synthetic: None,
                        },
                        CubeMetaMeasure {
                            name: "WideCube.countDistinct".to_string(),
                            title: None,
                            short_title: None,
                            description: None,
                            r#type: "number".to_string(),
                            agg_type: Some("countDistinct".to_string()),
                            meta: None,
                            alias_member: None,
                            format: None,
                            format_description: None,
                            currency: None,
                            cumulative: None,
                            synthetic: None,
                        },
                    ]
                    .into_iter(),
                )
                .collect(),
            segments: Vec::new(),
            joins: Some(Vec::new()),
            folders: None,
            nested_folders: None,
            hierarchies: None,
            meta: None,
        },
        CubeMeta {
            name: "MultiTypeCube".to_string(),
            description: Some("Test cube with a little bit of everything".to_string()),
            title: None,
            r#type: V1CubeMetaType::Cube,
            dimensions: (0..10)
                .flat_map(|i| {
                    [
                        CubeMetaDimension {
                            name: format!("MultiTypeCube.dim_num{}", i),
                            description: Some(format!("Test numeric dimention {i}")),
                            r#type: "number".to_string(),
                            ..CubeMetaDimension::default()
                        },
                        CubeMetaDimension {
                            name: format!("MultiTypeCube.dim_str{}", i),
                            description: Some(format!("Test string dimention {i}")),
                            r#type: "string".to_string(),
                            ..CubeMetaDimension::default()
                        },
                        CubeMetaDimension {
                            name: format!("MultiTypeCube.dim_date{}", i),
                            description: Some(format!("Test time dimention {i}")),
                            r#type: "time".to_string(),
                            ..CubeMetaDimension::default()
                        },
                    ]
                })
                .collect(),
            measures: (0..10)
                .flat_map(|i| {
                    [
                        CubeMetaMeasure {
                            name: format!("MultiTypeCube.measure_num{}", i),
                            r#type: "number".to_string(),
                            agg_type: Some("number".to_string()),
                            title: None,
                            short_title: None,
                            description: Some(format!("Test number measure {i}")),
                            meta: None,
                            alias_member: None,
                            format: None,
                            format_description: None,
                            currency: None,
                            cumulative: None,
                            synthetic: None,
                        },
                        CubeMetaMeasure {
                            name: format!("MultiTypeCube.measure_str{}", i),
                            r#type: "string".to_string(),
                            agg_type: Some("max".to_string()),
                            title: None,
                            short_title: None,
                            description: Some(format!("Test max(string) measure {i}")),
                            meta: None,
                            alias_member: None,
                            format: None,
                            format_description: None,
                            currency: None,
                            cumulative: None,
                            synthetic: None,
                        },
                        CubeMetaMeasure {
                            name: format!("MultiTypeCube.measure_date{}", i),
                            r#type: "time".to_string(),
                            agg_type: Some("max".to_string()),
                            title: None,
                            short_title: None,
                            description: Some(format!("Test max(time) measure {i}")),
                            meta: None,
                            alias_member: None,
                            format: None,
                            format_description: None,
                            currency: None,
                            cumulative: None,
                            synthetic: None,
                        },
                    ]
                })
                .chain(
                    vec![
                        CubeMetaMeasure {
                            name: "MultiTypeCube.count".to_string(),
                            title: None,
                            short_title: None,
                            description: Some("Test count measure".to_string()),
                            r#type: "number".to_string(),
                            agg_type: Some("count".to_string()),
                            meta: None,
                            alias_member: None,
                            format: None,
                            format_description: None,
                            currency: None,
                            cumulative: None,
                            synthetic: None,
                        },
                        CubeMetaMeasure {
                            name: "MultiTypeCube.maxPrice".to_string(),
                            title: None,
                            short_title: None,
                            description: Some("Test maxPrice measure".to_string()),
                            r#type: "number".to_string(),
                            agg_type: Some("max".to_string()),
                            meta: None,
                            alias_member: None,
                            format: None,
                            format_description: None,
                            currency: None,
                            cumulative: None,
                            synthetic: None,
                        },
                        CubeMetaMeasure {
                            name: "MultiTypeCube.minPrice".to_string(),
                            title: None,
                            short_title: None,
                            description: Some("Test minPrice measure".to_string()),
                            r#type: "number".to_string(),
                            agg_type: Some("min".to_string()),
                            meta: None,
                            alias_member: None,
                            format: None,
                            format_description: None,
                            currency: None,
                            cumulative: None,
                            synthetic: None,
                        },
                        CubeMetaMeasure {
                            name: "MultiTypeCube.avgPrice".to_string(),
                            title: None,
                            short_title: None,
                            description: Some("Test avgPrice measure".to_string()),
                            r#type: "number".to_string(),
                            agg_type: Some("avg".to_string()),
                            meta: None,
                            alias_member: None,
                            format: None,
                            format_description: None,
                            currency: None,
                            cumulative: None,
                            synthetic: None,
                        },
                        CubeMetaMeasure {
                            name: "MultiTypeCube.countDistinct".to_string(),
                            title: None,
                            short_title: None,
                            description: Some("Test countDistinct measure".to_string()),
                            r#type: "number".to_string(),
                            agg_type: Some("countDistinct".to_string()),
                            meta: None,
                            alias_member: None,
                            format: None,
                            format_description: None,
                            currency: None,
                            cumulative: None,
                            synthetic: None,
                        },
                    ]
                    .into_iter(),
                )
                .collect(),
            segments: Vec::new(),
            joins: Some(Vec::new()),
            folders: None,
            nested_folders: None,
            hierarchies: None,
            meta: None,
        },
    ]
}

pub fn get_string_cube_meta() -> Vec<CubeMeta> {
    vec![CubeMeta {
        name: "StringCube".to_string(),
        description: None,
        title: None,
        r#type: V1CubeMetaType::Cube,
        dimensions: vec![],
        measures: vec![CubeMetaMeasure {
            name: "StringCube.someString".to_string(),
            title: None,
            short_title: None,
            description: None,
            r#type: "string".to_string(),
            agg_type: Some("string".to_string()),
            meta: None,
            format: None,
            format_description: None,
            currency: None,
            alias_member: None,
            cumulative: None,
            synthetic: None,
        }],
        segments: vec![],
        joins: None,
        folders: None,
        nested_folders: None,
        hierarchies: None,
        meta: None,
    }]
}

pub fn get_sixteen_char_member_cube() -> Vec<CubeMeta> {
    vec![CubeMeta {
        name: "SixteenChar".to_string(),
        description: None,
        title: None,
        r#type: V1CubeMetaType::Cube,
        dimensions: vec![],
        measures: vec![
            CubeMetaMeasure {
                name: "SixteenChar.sixteen_charchar".to_string(),
                title: None,
                short_title: None,
                description: None,
                r#type: "number".to_string(),
                agg_type: Some("sum".to_string()),
                meta: None,
                format: None,
                format_description: None,
                currency: None,
                alias_member: None,
                cumulative: None,
                synthetic: None,
            },
            CubeMetaMeasure {
                name: "SixteenChar.sixteen_charchar_foo".to_string(),
                title: None,
                short_title: None,
                description: None,
                r#type: "number".to_string(),
                agg_type: Some("avg".to_string()),
                meta: None,
                format: None,
                format_description: None,
                currency: None,
                alias_member: None,
                cumulative: None,
                synthetic: None,
            },
            CubeMetaMeasure {
                name: "SixteenChar.sixteen_charchar_bar".to_string(),
                title: None,
                short_title: None,
                description: None,
                r#type: "number".to_string(),
                agg_type: Some("count".to_string()),
                meta: None,
                format: None,
                format_description: None,
                currency: None,
                alias_member: None,
                cumulative: None,
                synthetic: None,
            },
        ],
        segments: vec![],
        joins: None,
        folders: None,
        nested_folders: None,
        hierarchies: None,
        meta: None,
    }]
}

#[derive(Debug)]
pub struct SqlGeneratorMock {
    pub sql_templates: Arc<SqlTemplates>,
}

#[async_trait]
impl SqlGenerator for SqlGeneratorMock {
    fn get_sql_templates(&self) -> Arc<SqlTemplates> {
        self.sql_templates.clone()
    }

    async fn call_template(
        &self,
        _name: String,
        _params: HashMap<String, String>,
    ) -> Result<String, CubeError> {
        todo!()
    }
}

pub fn get_test_tenant_ctx() -> Arc<MetaContext> {
    get_test_tenant_ctx_customized(Vec::new())
}

pub fn get_test_tenant_ctx_customized(custom_templates: Vec<(String, String)>) -> Arc<MetaContext> {
    let meta = get_test_meta();
    get_test_tenant_ctx_with_meta_and_templates(meta, custom_templates)
}

/// The standard test meta with a SQL generator for Cube Store on top of the one for
/// `default`, so a wrapped query can be rendered over a Cube Store pre-aggregation.
/// An empty template in `cube_store_templates` removes it from the Cube Store generator.
pub fn get_test_tenant_ctx_with_cube_store_templates(
    custom_templates: Vec<(String, String)>,
    cube_store_templates: Vec<(String, String)>,
) -> Arc<MetaContext> {
    // One rollup per cube holding every member of it, so any scan may read one
    let meta = get_test_meta();
    let rollups = meta
        .iter()
        .map(|cube| {
            cube.dimensions
                .iter()
                .map(|d| d.name.clone())
                .chain(cube.measures.iter().map(|m| m.name.clone()))
                .chain(cube.segments.iter().map(|s| s.name.clone()))
                .collect()
        })
        .collect();
    get_test_tenant_ctx_with_cube_store_rollups(custom_templates, cube_store_templates, rollups)
}

/// [`get_test_tenant_ctx_with_cube_store_templates`] with the given external rollups, each
/// the full names of its members
pub fn get_test_tenant_ctx_with_cube_store_rollups(
    custom_templates: Vec<(String, String)>,
    cube_store_templates: Vec<(String, String)>,
    rollups: Vec<Vec<String>>,
) -> Arc<MetaContext> {
    let meta = get_test_meta();
    let member_to_data_source = member_to_data_source_default(&meta);
    Arc::new(
        MetaContext::new(
            meta,
            member_to_data_source,
            vec![
                ("default".to_string(), sql_generator(custom_templates)),
                (
                    CUBE_STORE_DATA_SOURCE.to_string(),
                    sql_generator(cube_store_templates),
                ),
            ]
            .into_iter()
            .collect(),
            Uuid::new_v4(),
        )
        .with_external_pre_aggregation_members(rollups),
    )
}

fn member_to_data_source_default(meta: &[CubeMeta]) -> HashMap<String, String> {
    meta.iter()
        .flat_map(|cube| {
            cube.dimensions
                .iter()
                .map(|d| &d.name)
                .chain(cube.measures.iter().map(|m| &m.name))
                .chain(cube.segments.iter().map(|s| &s.name))
        })
        .map(|member| (member.clone(), "default".to_string()))
        .collect()
}

pub fn sql_generator(
    custom_templates: Vec<(String, String)>,
) -> Arc<dyn SqlGenerator + Send + Sync> {
    Arc::new(SqlGeneratorMock {
        sql_templates: Arc::new(
            SqlTemplates::new(
                vec![
                    ("functions/COALESCE".to_string(), "COALESCE({{ args_concat }})".to_string()),
                    ("functions/NULLIF".to_string(), "NULLIF({{ args_concat }})".to_string()),
                    ("functions/SUM".to_string(), "SUM({{ args_concat }})".to_string()),
                    ("functions/MIN".to_string(), "MIN({{ args_concat }})".to_string()),
                    ("functions/MAX".to_string(), "MAX({{ args_concat }})".to_string()),
                    ("functions/COUNT".to_string(), "COUNT({{ args_concat }})".to_string()),
                    (
                        "functions/COUNT_DISTINCT".to_string(),
                        "COUNT(DISTINCT {{ args_concat }})".to_string(),
                    ),
                    ("functions/AVG".to_string(), "AVG({{ args_concat }})".to_string()),
                    ("functions/APPROXDISTINCT".to_string(), "COUNTDISTINCTAPPROX({{ args_concat }})".to_string()),
                    ("functions/STRING_AGG".to_string(), "STRING_AGG({% if distinct %}DISTINCT {% endif %}{{ args_concat }})".to_string()),
                    ("functions/DATETRUNC".to_string(), "DATE_TRUNC({{ args_concat }})".to_string()),
                    ("functions/DATEPART".to_string(), "DATE_PART({{ args_concat }})".to_string()),
                    ("functions/FLOOR".to_string(), "FLOOR({{ args_concat }})".to_string()),
                    ("functions/CEIL".to_string(), "CEIL({{ args_concat }})".to_string()),
                    ("functions/TRUNC".to_string(), "TRUNC({{ args_concat }})".to_string()),
                    ("functions/LAG".to_string(), "LAG({{ args_concat }})".to_string()),
                    ("functions/LEAD".to_string(), "LEAD({{ args_concat }})".to_string()),
                    ("functions/ROW_NUMBER".to_string(), "ROW_NUMBER({{ args_concat }})".to_string()),
                    ("functions/RANK".to_string(), "RANK({{ args_concat }})".to_string()),
                    ("functions/DENSE_RANK".to_string(), "DENSE_RANK({{ args_concat }})".to_string()),
                    ("functions/PERCENT_RANK".to_string(), "PERCENT_RANK({{ args_concat }})".to_string()),
                    ("functions/CUME_DIST".to_string(), "CUME_DIST({{ args_concat }})".to_string()),
                    ("functions/NTILE".to_string(), "NTILE({{ args_concat }})".to_string()),
                    ("functions/FIRST_VALUE".to_string(), "FIRST_VALUE({{ args_concat }})".to_string()),
                    ("functions/LAST_VALUE".to_string(), "LAST_VALUE({{ args_concat }})".to_string()),
                    ("functions/NTH_VALUE".to_string(), "NTH_VALUE({{ args_concat }})".to_string()),
                    ("functions/LEAST".to_string(), "LEAST({{ args_concat }})".to_string()),
                    ("functions/DATEDIFF".to_string(), "DATEDIFF({{ date_part }}, {{ args[1] }}, {{ args[2] }})".to_string()),
                    ("functions/CURRENTDATE".to_string(), "CURRENT_DATE({{ args_concat }})".to_string()),
                    ("functions/NOW".to_string(), "NOW({{ args_concat }})".to_string()),
                    ("functions/UTCTIMESTAMP".to_string(), "(NOW() AT TIME ZONE 'UTC')".to_string()),
                    ("functions/DATE_ADD".to_string(), "DATE_ADD({{ args_concat }})".to_string()),
                    ("functions/CONCAT".to_string(), "CONCAT({{ args_concat }})".to_string()),
                    ("functions/DATE".to_string(), "DATE({{ args_concat }})".to_string()),
                    ("functions/LEFT".to_string(), "LEFT({{ args_concat }})".to_string()),
                    ("functions/RIGHT".to_string(), "RIGHT({{ args_concat }})".to_string()),
                    ("functions/LOWER".to_string(), "LOWER({{ args_concat }})".to_string()),
                    ("functions/UPPER".to_string(), "UPPER({{ args_concat }})".to_string()),
                    ("functions/PERCENTILECONT".to_string(), "PERCENTILE_CONT({{ args_concat }})".to_string()),
                    ("functions/WIDTH_BUCKET".to_string(), "WIDTH_BUCKET({{ args_concat }})".to_string()),
                    ("expressions/query_aliased".to_string(), "{{ query }} AS {{ quoted_alias }}".to_string()),
                    ("expressions/extract".to_string(), "EXTRACT({{ date_part }} FROM {{ expr }})".to_string()),
                    (
                        "statements/select".to_string(),
                        r#"SELECT {% if distinct %}DISTINCT {% endif %}
  {{ select_concat | map(attribute='aliased') | join(', ') }}
  {% if from %}
FROM (
  {{ from | indent(2) }}
) AS {{ from_alias }} {% endif %}{% for join in joins %}
{{ join }}{% endfor %}{% if filter %}
WHERE {{ filter }}{% endif %}{% if group_by %}
GROUP BY {{ group_by }}{% endif %}{% if order_by %}
ORDER BY {{ order_by | map(attribute='expr') | join(', ') }}{% endif %}{% if limit is not none %}
LIMIT {{ limit }}{% endif %}{% if offset is not none %}
OFFSET {{ offset }}{% endif %}"#.to_string(),
                    ),
                    (
                        "statements/join".to_string(),
                        "{{ join_type }} JOIN {{ source }} ON {{ condition }}".to_string(),
                    ),
                    (
                        "statements/union".to_string(),
                        r#"{% for query in queries %}(
{{ query | indent(2, true) }}
){% if not loop.last %}
UNION {% if not distinct %}ALL {% endif %}{% endif %}{% endfor %}{% if limit is not none %}
LIMIT {{ limit }}{% endif %}"#
                            .to_string(),
                    ),
                    (
                        "statements/group_by_exprs".to_string(),
                        "{{ group_by | map(attribute='index') | join(', ') }}".to_string(),
                    ),
                    (
                        "expressions/column_aliased".to_string(),
                        "{{expr}} {{quoted_alias}}".to_string(),
                    ),
                    ("expressions/binary".to_string(), "({{ left }} {{ op }} {{ right }})".to_string()),
                    ("expressions/int_division".to_string(), "({{ left }} / {{ right }})".to_string()),
                    ("expressions/is_null".to_string(), "({{ expr }} IS {% if negate %}NOT {% endif %}NULL)".to_string()),
                    ("expressions/case".to_string(), "CASE{% if expr %} {{ expr }}{% endif %}{% for when, then in when_then %} WHEN {{ when }} THEN {{ then }}{% endfor %}{% if else_expr %} ELSE {{ else_expr }}{% endif %} END".to_string()),
                    ("expressions/sort".to_string(), "{{ expr }} {% if asc %}ASC{% else %}DESC{% endif %}{% if nulls_first %} NULLS FIRST {% endif %}".to_string()),
                    ("expressions/cast".to_string(), "CAST({{ expr }} AS {{ data_type }})".to_string()),
                    ("expressions/interval".to_string(), "INTERVAL '{{ interval }}'".to_string()),
                    ("expressions/window_function".to_string(), "{{ fun_call }} OVER ({% if partition_by_concat %}PARTITION BY {{ partition_by_concat }}{% if order_by_concat or window_frame %} {% endif %}{% endif %}{% if order_by_concat %}ORDER BY {{ order_by_concat }}{% if window_frame %} {% endif %}{% endif %}{% if window_frame %}{{ window_frame }}{% endif %})".to_string()),
                    ("expressions/window_frame_bounds".to_string(), "{{ frame_type }} BETWEEN {{ frame_start }} AND {{ frame_end }}".to_string()),
                    ("expressions/in_list".to_string(), "{{ expr }} {% if negated %}NOT {% endif %}IN ({{ in_exprs_concat }})".to_string()),
                    ("expressions/subquery".to_string(), "({{ expr }})".to_string()),
                    ("expressions/in_subquery".to_string(), "{{ expr }} {% if negated %}NOT {% endif %}IN {{ subquery_expr }}".to_string()),
                    ("expressions/rollup".to_string(), "ROLLUP({{ exprs_concat }})".to_string()),
                    ("expressions/cube".to_string(), "CUBE({{ exprs_concat }})".to_string()),
                    ("expressions/negative".to_string(), "-({{ expr }})".to_string()),
                    ("expressions/not".to_string(), "NOT ({{ expr }})".to_string()),
                    ("expressions/true".to_string(), "TRUE".to_string()),
                    ("expressions/false".to_string(), "FALSE".to_string()),
                    ("expressions/timestamp_literal".to_string(), "timestamptz '{{ value }}'".to_string()),
                    ("expressions/like".to_string(), "{{ expr }} {% if negated %}NOT {% endif %}LIKE {{ pattern }}".to_string()),
                    ("expressions/ilike".to_string(), "{{ expr }} {% if negated %}NOT {% endif %}ILIKE {{ pattern }}".to_string()),
                    ("expressions/like_escape".to_string(), "{{ like_expr }} ESCAPE {{ escape_char }}".to_string()),
                    ("expressions/within_group".to_string(), "{{ fun_sql }} WITHIN GROUP (ORDER BY {{ within_group_concat }})".to_string()),
                    ("expressions/between".to_string(), "{{ expr }} {% if negated %}NOT {% endif %}BETWEEN {{ low }} AND {{ high }}".to_string()),
                    ("join_types/inner".to_string(), "INNER".to_string()),
                    ("join_types/left".to_string(), "LEFT".to_string()),
                    ("join_types/right".to_string(), "RIGHT".to_string()),
                    ("join_types/full".to_string(), "FULL".to_string()),
                    ("quotes/identifiers".to_string(), "\"".to_string()),
                    ("quotes/escape".to_string(), "\"\"".to_string()),
                    ("params/param".to_string(), "${{ param_index + 1 }}".to_string()),
                    ("window_frame_types/rows".to_string(), "ROWS".to_string()),
                    ("window_frame_types/range".to_string(), "RANGE".to_string()),
                    ("window_frame_bounds/preceding".to_string(), "{% if n is not none %}{{ n }}{% else %}UNBOUNDED{% endif %} PRECEDING".to_string()),
                    ("window_frame_bounds/current_row".to_string(), "CURRENT ROW".to_string()),
                    ("window_frame_bounds/following".to_string(), "{% if n is not none %}{{ n }}{% else %}UNBOUNDED{% endif %} FOLLOWING".to_string()),
                    ("types/string".to_string(), "STRING".to_string()),
                    ("types/boolean".to_string(), "BOOLEAN".to_string()),
                    ("types/tinyint".to_string(), "TINYINT".to_string()),
                    ("types/smallint".to_string(), "SMALLINT".to_string()),
                    ("types/integer".to_string(), "INTEGER".to_string()),
                    ("types/bigint".to_string(), "BIGINT".to_string()),
                    ("types/float".to_string(), "FLOAT".to_string()),
                    ("types/double".to_string(), "DOUBLE".to_string()),
                    ("types/decimal".to_string(), "DECIMAL({{ precision }},{{ scale }})".to_string()),
                    ("types/timestamp".to_string(), "TIMESTAMP".to_string()),
                    ("types/date".to_string(), "DATE".to_string()),
                    ("types/time".to_string(), "TIME".to_string()),
                    ("types/interval".to_string(), "INTERVAL".to_string()),
                    ("types/binary".to_string(), "BINARY".to_string()),
                ]
                    .into_iter().chain(custom_templates)
                    .collect::<HashMap<_, _>>()
                    .into_iter()
                    // Custom template with an empty value removes the base template,
                    // allowing tests to check behavior of data sources without it
                    .filter(|(_, value)| !value.is_empty())
                    .collect(),
                    false,
            )
                .unwrap(),
        ),
    })
}

fn get_test_tenant_ctx_with_meta_and_templates(
    meta: Vec<CubeMeta>,
    custom_templates: Vec<(String, String)>,
) -> Arc<MetaContext> {
    let member_to_data_source = member_to_data_source_default(&meta);
    Arc::new(MetaContext::new(
        meta,
        member_to_data_source,
        vec![("default".to_string(), sql_generator(custom_templates))]
            .into_iter()
            .collect(),
        Uuid::new_v4(),
    ))
}

pub fn get_test_tenant_ctx_with_meta(meta: Vec<CubeMeta>) -> Arc<MetaContext> {
    get_test_tenant_ctx_with_meta_and_templates(meta, vec![])
}

/// The standard test meta with its cubes spread across several data sources: every cube
/// named in `cube_data_sources` reaches the data source it is paired with, everything else
/// reaches `default`.
pub fn get_test_tenant_ctx_with_cube_data_sources(
    cube_data_sources: Vec<(&str, &str)>,
) -> Arc<MetaContext> {
    let data_source_for_cube = |cube: &str| {
        cube_data_sources
            .iter()
            .find(|(name, _)| *name == cube)
            .map_or("default", |(_, data_source)| *data_source)
            .to_string()
    };

    let meta = get_test_meta();
    let member_to_data_source: HashMap<_, _> = meta
        .iter()
        .flat_map(|cube| {
            let data_source = data_source_for_cube(&cube.name);
            cube.dimensions
                .iter()
                .map(|d| &d.name)
                .chain(cube.measures.iter().map(|m| &m.name))
                .chain(cube.segments.iter().map(|s| &s.name))
                .map(move |member| (member.clone(), data_source.clone()))
        })
        .collect();

    let data_source_to_sql_generator = member_to_data_source
        .values()
        .map(|data_source| (data_source.clone(), sql_generator(vec![])))
        .collect();

    Arc::new(MetaContext::new(
        meta,
        member_to_data_source,
        data_source_to_sql_generator,
        Uuid::new_v4(),
    ))
}

/// The standard test meta plus `MultiSourceView`, a view over `KibanaSampleDataEcommerce`
/// and `Logs` with `Logs` reaching a second data source. Every view member reaches the data
/// source of the member it aliases, so the view as a whole spans two data sources.
pub fn get_test_tenant_ctx_with_multi_data_source_view() -> Arc<MetaContext> {
    get_test_tenant_ctx_with_multi_data_source_view_and_templates(vec![])
}

/// [`get_test_tenant_ctx_with_multi_data_source_view`] with custom templates per data source
/// (`default` and `other`), so an empty template removes it from that data source only.
pub fn get_test_tenant_ctx_with_multi_data_source_view_and_templates(
    custom_templates: Vec<(&str, Vec<(String, String)>)>,
) -> Arc<MetaContext> {
    let view_dimension = |name: &str, alias_member: &str, r#type: &str| CubeMetaDimension {
        name: format!("MultiSourceView.{name}"),
        r#type: r#type.to_string(),
        alias_member: Some(alias_member.to_string()),
        ..CubeMetaDimension::default()
    };
    let view_measure = |name: &str, alias_member: &str, agg_type: &str| CubeMetaMeasure {
        name: format!("MultiSourceView.{name}"),
        title: None,
        short_title: None,
        description: None,
        r#type: "number".to_string(),
        agg_type: Some(agg_type.to_string()),
        meta: None,
        alias_member: Some(alias_member.to_string()),
        format: None,
        format_description: None,
        currency: None,
        cumulative: None,
        synthetic: None,
    };

    let mut meta = get_test_meta();
    meta.push(CubeMeta {
        name: "MultiSourceView".to_string(),
        description: None,
        title: None,
        r#type: V1CubeMetaType::View,
        dimensions: vec![
            view_dimension(
                "customer_gender",
                "KibanaSampleDataEcommerce.customer_gender",
                "string",
            ),
            view_dimension("order_date", "KibanaSampleDataEcommerce.order_date", "time"),
            view_dimension("content", "Logs.content", "string"),
        ],
        measures: vec![
            view_measure("sumPrice", "KibanaSampleDataEcommerce.sumPrice", "sum"),
            view_measure("agentCount", "Logs.agentCount", "countDistinct"),
        ],
        segments: vec![],
        joins: None,
        folders: None,
        nested_folders: None,
        hierarchies: None,
        meta: None,
    });

    let data_source_for_cube = |cube: &str| if cube == "Logs" { "other" } else { "default" };
    // A member reaches the data source of the cube that owns it, which for a view member
    // is the cube of the member it aliases
    let data_source_for_member = |name: &String, alias_member: Option<&String>| {
        let owner = alias_member.unwrap_or(name);
        let cube = owner
            .split_once('.')
            .map_or(owner.as_str(), |(cube, _)| cube);
        (name.clone(), data_source_for_cube(cube).to_string())
    };
    let member_to_data_source: HashMap<_, _> = meta
        .iter()
        .flat_map(|cube| {
            cube.dimensions
                .iter()
                .map(|d| data_source_for_member(&d.name, d.alias_member.as_ref()))
                .chain(
                    cube.measures
                        .iter()
                        .map(|m| data_source_for_member(&m.name, m.alias_member.as_ref())),
                )
                .chain(
                    cube.segments
                        .iter()
                        .map(|s| data_source_for_member(&s.name, None)),
                )
        })
        .collect();

    let data_source_to_sql_generator = member_to_data_source
        .values()
        .map(|data_source| {
            let templates = custom_templates
                .iter()
                .find(|(name, _)| *name == data_source)
                .map_or_else(Vec::new, |(_, templates)| templates.clone());
            (data_source.clone(), sql_generator(templates))
        })
        .collect();

    Arc::new(MetaContext::new(
        meta,
        member_to_data_source,
        data_source_to_sql_generator,
        Uuid::new_v4(),
    ))
}

pub async fn get_test_session(
    protocol: DatabaseProtocol,
    meta_context: Arc<MetaContext>,
) -> Arc<Session> {
    get_test_session_with_config(protocol, Arc::new(ConfigObjImpl::default()), meta_context).await
}

pub async fn get_test_session_with_config(
    protocol: DatabaseProtocol,
    config_obj: Arc<dyn ConfigObj>,
    meta_context: Arc<MetaContext>,
) -> Arc<Session> {
    get_test_session_with_config_and_transport(
        protocol,
        config_obj,
        get_test_transport(meta_context),
    )
    .await
}

async fn get_test_session_with_config_and_transport(
    protocol: DatabaseProtocol,
    config_obj: Arc<dyn ConfigObj>,
    test_transport: Arc<dyn TransportService>,
) -> Arc<Session> {
    get_test_session_with_options(
        protocol,
        config_obj,
        test_transport,
        SessionOptions::default(),
    )
    .await
}

async fn get_test_session_with_options(
    protocol: DatabaseProtocol,
    config_obj: Arc<dyn ConfigObj>,
    test_transport: Arc<dyn TransportService>,
    options: SessionOptions,
) -> Arc<Session> {
    let server = Arc::new(ServerManager::new(
        get_test_auth(),
        test_transport.clone(),
        Arc::new(PostgresAuthServiceDefaultImpl::new()),
        Arc::new(CompilerCacheImpl::new(config_obj.clone(), test_transport)),
        None,
        config_obj,
    ));

    let session_manager = Arc::new(SessionManager::new(server.clone()));
    let session = session_manager
        .create_session_with_options(protocol, "127.0.0.1".to_string(), 1234, None, options)
        .await
        .unwrap();

    // Populate like shims
    session.state.set_database(Some("cubedb".to_string()));
    session.state.set_user(Some("ovr".to_string()));
    session.state.set_original_user(Some("ovr".to_string()));

    let auth_ctx = HttpAuthContext {
        access_token: "access_token".to_string(),
        base_path: "base_path".to_string(),
    };

    session.state.set_auth_context(Some(Arc::new(auth_ctx)));

    session
}

pub fn get_test_auth() -> Arc<dyn SqlAuthService> {
    #[derive(Debug)]
    struct TestSqlAuth {}

    #[async_trait]
    impl SqlAuthService for TestSqlAuth {
        async fn authenticate(
            &self,
            _request: SqlAuthServiceAuthenticateRequest,
            _user: Option<String>,
            password: Option<String>,
        ) -> Result<AuthenticateResponse, CubeError> {
            Ok(AuthenticateResponse {
                context: Arc::new(HttpAuthContext {
                    access_token: "fake".to_string(),
                    base_path: "fake".to_string(),
                }),
                password,
                skip_password_check: false,
            })
        }
    }

    Arc::new(TestSqlAuth {})
}

#[derive(Clone, Debug)]
pub struct TestTransportLoadCall {
    pub query: TransportLoadRequestQuery,
    pub sql_query: Option<SqlQuery>,
    pub ctx: AuthContextRef,
    pub meta: LoadRequestMeta,
}

/// One `sql()` call the test transport has served
#[derive(Debug, Clone)]
pub struct TestTransportSqlCall {
    pub query: TransportLoadRequestQuery,
    pub meta: LoadRequestMeta,
}

#[derive(Debug)]
struct TestConnectionTransport {
    // Replaced to simulate a model compiled again
    meta_context: std::sync::RwLock<Arc<MetaContext>>,
    load_mocks: tokio::sync::Mutex<Vec<(TransportLoadRequestQuery, TransportLoadResponseColumnar)>>,
    load_calls: tokio::sync::Mutex<Vec<TestTransportLoadCall>>,
    // Cube queries that Cube would serve from a Cube Store pre-aggregation, with the
    // description of that pre-aggregation; `None` matches every query
    cube_store_pre_aggregation_mocks:
        tokio::sync::Mutex<Vec<(Option<TransportLoadRequestQuery>, serde_json::Value)>>,
    // Cubes that Cube would serve from a pre-aggregation in the data source, with the
    // description of that pre-aggregation
    source_pre_aggregation_mocks: tokio::sync::Mutex<Vec<(String, serde_json::Value)>>,
    sql_calls: tokio::sync::Mutex<Vec<TestTransportSqlCall>>,
    // The batches of Cube queries the rewrite asked about, in order
    pre_aggregation_match_calls: tokio::sync::Mutex<Vec<Vec<TransportLoadRequestQuery>>>,
    // The events logged for a request with their properties, in order
    load_state_events: tokio::sync::Mutex<Vec<(String, serde_json::Value)>>,
}

impl TestConnectionTransport {
    pub fn new(meta_context: Arc<MetaContext>) -> Self {
        Self {
            meta_context: std::sync::RwLock::new(meta_context),
            load_mocks: tokio::sync::Mutex::new(vec![]),
            load_calls: tokio::sync::Mutex::new(vec![]),
            cube_store_pre_aggregation_mocks: tokio::sync::Mutex::new(vec![]),
            source_pre_aggregation_mocks: tokio::sync::Mutex::new(vec![]),
            sql_calls: tokio::sync::Mutex::new(vec![]),
            pre_aggregation_match_calls: tokio::sync::Mutex::new(vec![]),
            load_state_events: tokio::sync::Mutex::new(vec![]),
        }
    }

    pub async fn pre_aggregation_match_calls(&self) -> Vec<Vec<TransportLoadRequestQuery>> {
        self.pre_aggregation_match_calls.lock().await.clone()
    }

    async fn cube_store_pre_aggregation_for(
        &self,
        query: &TransportLoadRequestQuery,
    ) -> Option<serde_json::Value> {
        self.cube_store_pre_aggregation_mocks
            .lock()
            .await
            .iter()
            .find(|(req, _)| req.as_ref().is_none_or(|req| req == query))
            .map(|(_, pre_aggregation)| pre_aggregation.clone())
    }

    pub async fn load_calls(&self) -> Vec<TestTransportLoadCall> {
        self.load_calls.lock().await.clone()
    }

    pub async fn sql_calls(&self) -> Vec<TestTransportSqlCall> {
        self.sql_calls.lock().await.clone()
    }

    pub async fn load_state_events(&self) -> Vec<String> {
        self.load_state_events
            .lock()
            .await
            .iter()
            .map(|(event, _)| event.clone())
            .collect()
    }

    pub async fn load_state_events_with_properties(&self) -> Vec<(String, serde_json::Value)> {
        self.load_state_events.lock().await.clone()
    }

    /// The same model under a new compiler id, as after a recompile
    pub fn recompile(&self) {
        let mut meta_context = self.meta_context.write().unwrap();
        let mut recompiled = MetaContext::new(
            meta_context.cubes.clone(),
            meta_context.member_to_data_source.clone(),
            meta_context.data_source_to_sql_generator.clone(),
            Uuid::new_v4(),
        );
        recompiled.external_pre_aggregation_members =
            meta_context.external_pre_aggregation_members.clone();
        *meta_context = Arc::new(recompiled);
    }

    pub async fn add_cube_store_pre_aggregation_mock(
        &self,
        req: Option<TransportLoadRequestQuery>,
        pre_aggregation: serde_json::Value,
    ) {
        self.cube_store_pre_aggregation_mocks
            .lock()
            .await
            .push((req, pre_aggregation));
    }

    async fn source_pre_aggregations_for(
        &self,
        query: &TransportLoadRequestQuery,
    ) -> Vec<serde_json::Value> {
        // A member is a path or, pushed to Cube, an expression naming its cube
        let cubes = query
            .measures
            .iter()
            .chain(query.dimensions.iter())
            .flatten()
            .filter_map(
                |member| match serde_json::from_str::<serde_json::Value>(member) {
                    Ok(expr) => expr.get("cubeName")?.as_str().map(str::to_string),
                    Err(_) => member.split('.').next().map(str::to_string),
                },
            )
            .collect::<std::collections::HashSet<_>>();
        self.source_pre_aggregation_mocks
            .lock()
            .await
            .iter()
            .filter(|(cube, _)| cubes.contains(cube))
            .map(|(_, pre_aggregation)| pre_aggregation.clone())
            .collect()
    }

    pub async fn add_source_pre_aggregation_mock(
        &self,
        cube: String,
        pre_aggregation: serde_json::Value,
    ) {
        self.source_pre_aggregation_mocks
            .lock()
            .await
            .push((cube, pre_aggregation));
    }

    pub async fn add_cube_load_mock(
        &self,
        req: TransportLoadRequestQuery,
        res: TransportLoadResponseColumnar,
    ) {
        self.load_mocks.lock().await.push((req, res));
    }
}

#[async_trait]
impl TransportService for TestConnectionTransport {
    // Load meta information about cubes
    async fn meta(&self, _ctx: AuthContextRef) -> Result<Arc<MetaContext>, CubeError> {
        Ok(self.meta_context.read().unwrap().clone())
    }

    async fn sql(
        &self,
        _span_id: Option<Arc<SpanId>>,
        query: TransportLoadRequestQuery,
        _ctx: AuthContextRef,
        meta: LoadRequestMeta,
        member_to_alias: Option<HashMap<String, String>>,
        expression_params: Option<Vec<Option<String>>>,
    ) -> Result<SqlResponse, CubeError> {
        self.sql_calls.lock().await.push(TestTransportSqlCall {
            query: query.clone(),
            meta: meta.clone(),
        });

        let pre_aggregation = if meta.external_pre_aggregations() {
            self.cube_store_pre_aggregation_for(&query).await
        } else {
            None
        };

        let inputs = serde_json::json!({
            "query": query,
            "meta": meta,
            "member_to_alias": member_to_alias,
        });
        let sql = match &pre_aggregation {
            // Shaped like Cube's rollup query: a scan of the pre-aggregation table
            Some(pre_aggregation) => format!(
                "SELECT * FROM {} AS {}",
                pre_aggregation
                    .get("tableName")
                    .and_then(|v| v.as_str())
                    .unwrap_or("pre_aggregation"),
                serde_json::to_string_pretty(&inputs).unwrap()
            ),
            None => format!(
                "SELECT * FROM {}",
                serde_json::to_string_pretty(&inputs).unwrap()
            ),
        };
        let external = pre_aggregation.is_some();
        let pre_aggregations = match pre_aggregation {
            Some(pre_aggregation) => vec![pre_aggregation],
            None => self.source_pre_aggregations_for(&query).await,
        };
        Ok(SqlResponse {
            sql: SqlQuery::new(sql, expression_params.unwrap_or_default()),
            external,
            pre_aggregations,
        })
    }

    async fn pre_aggregation_matches(
        &self,
        _span_id: Option<Arc<SpanId>>,
        queries: Vec<TransportLoadRequestQuery>,
        _ctx: AuthContextRef,
        _meta_fields: LoadRequestMeta,
    ) -> Result<Vec<bool>, CubeError> {
        self.pre_aggregation_match_calls
            .lock()
            .await
            .push(queries.clone());
        let mut matches = Vec::with_capacity(queries.len());
        for query in &queries {
            matches.push(self.cube_store_pre_aggregation_for(query).await.is_some());
        }
        Ok(matches)
    }

    // Execute load query
    async fn load(
        &self,
        _span_id: Option<Arc<SpanId>>,
        query: TransportLoadRequestQuery,
        sql_query: Option<SqlQuery>,
        ctx: AuthContextRef,
        meta: LoadRequestMeta,
        schema: SchemaRef,
        member_fields: Vec<MemberField>,
        _cache_mode: Option<CacheMode>,
        _throw_continue_wait: bool,
    ) -> Result<Vec<RecordBatch>, CubeError> {
        {
            let mut calls = self.load_calls.lock().await;
            calls.push(TestTransportLoadCall {
                query: query.clone(),
                sql_query: sql_query.clone(),
                ctx: ctx.clone(),
                meta: meta.clone(),
            });
        }

        if let Some(sql_query) = sql_query {
            return Err(CubeError::internal(format!(
                "Test transport does not support load with SQL query: {sql_query:?}"
            )));
        }

        let mocks = self.load_mocks.lock().await;
        let Some(res) = mocks
            .iter()
            .find(|(req, _res)| req == &query)
            .map(|(_req, res)| {
                convert_transport_response(res.clone(), schema.clone(), member_fields)
            })
        else {
            return Err(CubeError::internal(format!(
                "Unexpected query in test transport: {query:?}"
            )));
        };

        res
    }

    async fn load_stream(
        &self,
        _span_id: Option<Arc<SpanId>>,
        _query: TransportLoadRequestQuery,
        _sql_query: Option<SqlQuery>,
        _ctx: AuthContextRef,
        _meta_fields: LoadRequestMeta,
        _schema: SchemaRef,
        _member_fields: Vec<MemberField>,
        _throw_continue_wait: bool,
    ) -> Result<CubeStreamReceiver, CubeError> {
        panic!("It's a fake transport");
    }

    async fn can_switch_user_for_session(
        &self,
        _ctx: AuthContextRef,
        to_user: String,
    ) -> Result<bool, CubeError> {
        if matches!(to_user.as_str(), "good_user" | "ovr") {
            Ok(true)
        } else {
            Ok(false)
        }
    }

    async fn log_load_state(
        &self,
        span_id: Option<Arc<SpanId>>,
        ctx: AuthContextRef,
        meta_fields: LoadRequestMeta,
        event: String,
        properties: serde_json::Value,
    ) -> Result<(), CubeError> {
        println!(
            "Load state: {:?} {:?} {:?} {} {:?}",
            span_id, ctx, meta_fields, event, properties
        );
        self.load_state_events
            .lock()
            .await
            .push((event, properties));
        Ok(())
    }
}

fn get_test_transport_priv(meta_context: Arc<MetaContext>) -> Arc<TestConnectionTransport> {
    Arc::new(TestConnectionTransport::new(meta_context))
}

pub fn get_test_transport(meta_context: Arc<MetaContext>) -> Arc<dyn TransportService> {
    get_test_transport_priv(meta_context)
}

pub async fn execute_query_with_flags(
    query: String,
    db: DatabaseProtocol,
) -> Result<(String, StatusFlags), CubeError> {
    TestContext::new(db)
        .await
        .execute_query_with_flags(query)
        .await
}

pub async fn execute_queries_with_flags(
    queries: Vec<String>,
    db: DatabaseProtocol,
) -> Result<(String, StatusFlags), CubeError> {
    TestContext::new(db)
        .await
        .execute_queries_with_flags(queries)
        .await
}

pub async fn execute_query(query: String, db: DatabaseProtocol) -> Result<String, CubeError> {
    TestContext::new(db).await.execute_query(query).await
}

pub struct TestContext {
    meta: Arc<MetaContext>,
    transport: Arc<TestConnectionTransport>,
    config_obj: Arc<dyn ConfigObj>,
    session: Arc<Session>,
}

impl TestContext {
    pub async fn new(db: DatabaseProtocol) -> Self {
        Self::with_config(db, Arc::new(ConfigObjImpl::default())).await
    }

    pub async fn with_custom_templates(
        db: DatabaseProtocol,
        custom_templates: Vec<(String, String)>,
    ) -> Self {
        Self::with_config_and_custom_templates(
            db,
            Arc::new(ConfigObjImpl::default()),
            custom_templates,
        )
        .await
    }

    pub async fn with_config(db: DatabaseProtocol, config_obj: Arc<dyn ConfigObj>) -> Self {
        Self::with_config_and_custom_templates(db, config_obj, vec![]).await
    }

    pub async fn with_config_and_custom_templates(
        db: DatabaseProtocol,
        config_obj: Arc<dyn ConfigObj>,
        custom_templates: Vec<(String, String)>,
    ) -> Self {
        Self::with_config_and_meta(
            db,
            config_obj,
            get_test_tenant_ctx_customized(custom_templates),
        )
        .await
    }

    pub async fn with_config_and_meta(
        db: DatabaseProtocol,
        config_obj: Arc<dyn ConfigObj>,
        meta: Arc<MetaContext>,
    ) -> Self {
        Self::with_config_meta_and_session_options(db, config_obj, meta, SessionOptions::default())
            .await
    }

    pub async fn with_session_options(db: DatabaseProtocol, options: SessionOptions) -> Self {
        Self::with_config_meta_and_session_options(
            db,
            Arc::new(ConfigObjImpl::default()),
            get_test_tenant_ctx_customized(vec![]),
            options,
        )
        .await
    }

    async fn with_config_meta_and_session_options(
        db: DatabaseProtocol,
        config_obj: Arc<dyn ConfigObj>,
        meta: Arc<MetaContext>,
        options: SessionOptions,
    ) -> Self {
        // TODO setenv is not thread-safe, remove this
        env::set_var("TZ", "UTC");

        let transport = get_test_transport_priv(meta.clone());
        let session =
            get_test_session_with_options(db, config_obj.clone(), transport.clone(), options).await;

        TestContext {
            meta,
            transport,
            config_obj,
            session,
        }
    }

    pub fn with_session(&self, session: Arc<Session>) -> Self {
        TestContext {
            meta: self.meta.clone(),
            transport: self.transport.clone(),
            config_obj: self.config_obj.clone(),
            session,
        }
    }

    pub fn session(&self) -> &Arc<Session> {
        &self.session
    }

    pub async fn add_cube_load_mock(
        &self,
        mut req: TransportLoadRequestQuery,
        res: TransportLoadResponseColumnar,
    ) {
        // Fill in default limit to simplify passing queries as they were in logical plan
        let config_limit = self.config_obj.non_streaming_query_max_row_limit();
        req.limit = req
            .limit
            .map(|req_limit| req_limit.min(config_limit))
            .or(Some(config_limit));
        self.transport.add_cube_load_mock(req, res).await
    }
    pub async fn load_calls(&self) -> Vec<TestTransportLoadCall> {
        self.transport.load_calls().await
    }

    pub async fn sql_calls(&self) -> Vec<TestTransportSqlCall> {
        self.transport.sql_calls().await
    }

    pub async fn load_state_events(&self) -> Vec<String> {
        self.transport.load_state_events().await
    }

    pub async fn load_state_events_with_properties(&self) -> Vec<(String, serde_json::Value)> {
        self.transport.load_state_events_with_properties().await
    }

    pub fn recompile_model(&self) {
        self.transport.recompile()
    }

    pub async fn pre_aggregation_match_calls(&self) -> Vec<Vec<TransportLoadRequestQuery>> {
        self.transport.pre_aggregation_match_calls().await
    }

    /// Makes the transport answer `sql()` for `req` with a query over a Cube Store
    /// pre-aggregation described by `pre_aggregation`, when asked for one
    pub async fn add_cube_store_pre_aggregation_mock(
        &self,
        req: TransportLoadRequestQuery,
        pre_aggregation: serde_json::Value,
    ) {
        self.transport
            .add_cube_store_pre_aggregation_mock(Some(req), pre_aggregation)
            .await
    }

    /// Makes the transport answer every `sql()` asked for one with a query over the
    /// Cube Store pre-aggregation described by `pre_aggregation`
    pub async fn add_cube_store_pre_aggregation_mock_for_any_query(
        &self,
        pre_aggregation: serde_json::Value,
    ) {
        self.transport
            .add_cube_store_pre_aggregation_mock(None, pre_aggregation)
            .await
    }

    /// Makes the transport answer `sql()` for a query over `cube` with the pre-aggregation
    /// in the data source described by `pre_aggregation`
    pub async fn add_source_pre_aggregation_mock(
        &self,
        cube: &str,
        pre_aggregation: serde_json::Value,
    ) {
        self.transport
            .add_source_pre_aggregation_mock(cube.to_string(), pre_aggregation)
            .await
    }

    pub async fn convert_sql_to_cube_query(&self, query: &str) -> CompilationResult<QueryPlan> {
        // TODO push to_string() deeper
        convert_sql_to_cube_query(&query.to_string(), self.meta.clone(), self.session.clone()).await
    }

    pub async fn execute_query_with_flags(
        &self,
        query: impl Deref<Target = str>,
    ) -> Result<(String, StatusFlags), CubeError> {
        self.execute_queries_with_flags([query]).await
    }

    pub async fn execute_queries_with_flags(
        &self,
        queries: impl IntoIterator<Item: Deref<Target = str>>,
    ) -> Result<(String, StatusFlags), CubeError> {
        let mut output: Vec<String> = Vec::new();
        let mut output_flags = StatusFlags::empty();

        for query in queries {
            let query = self.convert_sql_to_cube_query(&query).await.map_err(|e| {
                let mut error = CubeError::from(e);
                error.cause = CubeErrorCauseType::Planning(error.cause.meta().cloned());
                error
            })?;
            match query {
                QueryPlan::DataFusionSelect(plan, ctx) => {
                    let df = DFDataFrame::new(ctx.state, &plan);
                    let batches = df.collect().await?;
                    let frame = batches_to_dataframe(&df.schema().into(), batches)?;

                    output.push(frame.print()?);
                }
                QueryPlan::MetaTabular(flags, frame) => {
                    output.push(frame.print()?);
                    output_flags = flags;
                }
                QueryPlan::CreateTempTable(_, _, _, _, _)
                | QueryPlan::CopyFrom(_)
                | QueryPlan::CreateEmptyTempTable(_) => {
                    // nothing to do
                }
                QueryPlan::MetaOk(flags, _) => {
                    output_flags = flags;
                }
            }
        }

        Ok((output.join("\n").to_string(), output_flags))
    }

    pub async fn execute_query(
        &self,
        query: impl Deref<Target = str>,
    ) -> Result<String, CubeError> {
        Ok(self.execute_query_with_flags(query).await?.0)
    }
}

static TEST_LOGGING_INITIALIZED: std::sync::Once = std::sync::Once::new();

pub fn init_testing_logger() {
    TEST_LOGGING_INITIALIZED.call_once(|| {
        let log_level = log::Level::Trace;
        let logger = simple_logger::SimpleLogger::new()
            .with_level(log::Level::Error.to_level_filter())
            .with_module_level("cubeclient", log_level.to_level_filter())
            .with_module_level("cubesql", log_level.to_level_filter())
            .with_module_level("datafusion", log::Level::Warn.to_level_filter())
            .with_module_level("pg-srv", log::Level::Warn.to_level_filter());

        log::set_boxed_logger(Box::new(logger)).unwrap();
        log::set_max_level(log_level.to_level_filter());
    });
}

pub async fn convert_select_to_query_plan_customized(
    query: String,
    db: DatabaseProtocol,
    custom_templates: Vec<(String, String)>,
) -> QueryPlan {
    TestContext::with_custom_templates(db, custom_templates)
        .await
        .convert_sql_to_cube_query(&query)
        .await
        .unwrap()
}

pub async fn convert_select_to_query_plan(query: String, db: DatabaseProtocol) -> QueryPlan {
    convert_select_to_query_plan_customized(query, db, vec![]).await
}

pub async fn convert_select_to_query_plan_with_config(
    query: String,
    db: DatabaseProtocol,
    config_obj: Arc<dyn ConfigObj>,
) -> QueryPlan {
    TestContext::with_config(db, config_obj)
        .await
        .convert_sql_to_cube_query(&query)
        .await
        .unwrap()
}

pub async fn convert_select_to_query_plan_with_meta(
    query: String,
    meta: Vec<CubeMeta>,
) -> QueryPlan {
    env::set_var("TZ", "UTC");

    let meta_context = get_test_tenant_ctx_with_meta(meta);
    let query = convert_sql_to_cube_query(
        &query,
        meta_context.clone(),
        get_test_session(DatabaseProtocol::PostgreSQL, meta_context).await,
    )
    .await;

    query.unwrap()
}

pub struct AsyncTestOptions {
    stack_bytes: usize,
}

impl Default for AsyncTestOptions {
    fn default() -> Self {
        Self {
            // By default tokio stack size is aligned with OS default:
            // 1mb for Windows, 2mb for macOS, 8mb for linux
            // Let's align everything to 8mb
            stack_bytes: 8 * 1024 * 1024,
        }
    }
}

pub fn run_async_test<F>(fut: F)
where
    F: Future<Output = ()> + Send + 'static,
{
    run_async_test_opt(AsyncTestOptions::default(), fut)
}

pub fn run_async_test_opt<F>(opts: AsyncTestOptions, fut: F)
where
    F: Future<Output = ()> + Send + 'static,
{
    std::thread::Builder::new()
        .name("test-rt".into())
        .stack_size(opts.stack_bytes)
        .spawn(|| {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .unwrap();

            rt.block_on(fut);
        })
        .unwrap()
        .join()
        .unwrap();
}
