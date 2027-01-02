use super::join_graph::{JoinGraph, NativeJoinGraph};
use super::join_hints::JoinHintItem;
use super::options_member::OptionsMember;
use super::security_context::{NativeSecurityContext, SecurityContext};
use super::subquery_join::{NativeSubqueryJoin, SubqueryJoin};
use crate::cube_bridge::base_tools::{BaseTools, NativeBaseTools};
use crate::cube_bridge::evaluator::{CubeEvaluator, NativeCubeEvaluator};
use cubenativeutils::wrappers::serializer::{
    NativeDeserialize, NativeDeserializer, NativeSerialize,
};
use cubenativeutils::wrappers::{NativeArray, NativeContextHolder, NativeObjectHandle};
use cubenativeutils::CubeError;
use serde::de::Visitor;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::any::Any;
use std::collections::HashMap;
use std::fmt;
use std::rc::Rc;

/// A single value of a filter (`equals`, `in`, `gt`, …).
#[derive(Debug, Clone, PartialEq)]
pub enum FilterValue {
    Str(String),
    Bool(bool),
    Num(f64),
    Null,
}

impl FilterValue {
    pub fn is_null(&self) -> bool {
        matches!(self, FilterValue::Null)
    }

    /// Canonical string representation bound as a SQL parameter. `Null` yields
    /// `None` (the value is dropped / handled as `IS NULL`). Whole numbers are
    /// rendered without a trailing `.0` (`42.0` → `"42"`).
    pub fn to_param_string(&self) -> Option<String> {
        match self {
            FilterValue::Str(s) => Some(s.clone()),
            FilterValue::Bool(b) => Some(b.to_string()),
            FilterValue::Num(n) => Some(Self::format_number(*n)),
            FilterValue::Null => None,
        }
    }

    pub fn to_debug_string(&self) -> String {
        match self {
            FilterValue::Str(s) => format!("'{}'", s),
            FilterValue::Bool(b) => b.to_string(),
            FilterValue::Num(n) => Self::format_number(*n),
            FilterValue::Null => "NULL".to_string(),
        }
    }

    fn format_number(n: f64) -> String {
        if n.is_finite() && n.fract() == 0.0 && n.abs() < 1e15 {
            format!("{}", n as i64)
        } else {
            format!("{}", n)
        }
    }
}

impl From<Option<String>> for FilterValue {
    fn from(value: Option<String>) -> Self {
        match value {
            Some(s) => FilterValue::Str(s),
            None => FilterValue::Null,
        }
    }
}

impl From<String> for FilterValue {
    fn from(value: String) -> Self {
        FilterValue::Str(value)
    }
}

impl Serialize for FilterValue {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match self {
            FilterValue::Str(s) => serializer.serialize_str(s),
            FilterValue::Bool(b) => serializer.serialize_bool(*b),
            FilterValue::Num(n) => serializer.serialize_f64(*n),
            FilterValue::Null => serializer.serialize_none(),
        }
    }
}

impl<'de> Deserialize<'de> for FilterValue {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct FilterValueVisitor;

        impl<'de> Visitor<'de> for FilterValueVisitor {
            type Value = FilterValue;

            fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
                formatter.write_str("a string, boolean, number, or null")
            }

            fn visit_bool<E>(self, v: bool) -> Result<Self::Value, E> {
                Ok(FilterValue::Bool(v))
            }

            fn visit_i64<E>(self, v: i64) -> Result<Self::Value, E> {
                Ok(FilterValue::Num(v as f64))
            }

            fn visit_u64<E>(self, v: u64) -> Result<Self::Value, E> {
                Ok(FilterValue::Num(v as f64))
            }

            fn visit_f64<E>(self, v: f64) -> Result<Self::Value, E> {
                Ok(FilterValue::Num(v))
            }

            fn visit_str<E>(self, v: &str) -> Result<Self::Value, E> {
                Ok(FilterValue::Str(v.to_string()))
            }

            fn visit_string<E>(self, v: String) -> Result<Self::Value, E> {
                Ok(FilterValue::Str(v))
            }

            fn visit_unit<E>(self) -> Result<Self::Value, E> {
                Ok(FilterValue::Null)
            }

            fn visit_none<E>(self) -> Result<Self::Value, E> {
                Ok(FilterValue::Null)
            }

            fn visit_some<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
            where
                D: Deserializer<'de>,
            {
                deserializer.deserialize_any(self)
            }
        }

        deserializer.deserialize_any(FilterValueVisitor)
    }
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct MaskedMemberItem {
    pub member: String,
    pub filter: Option<FilterItem>,
}

/// A filter the sub-query of a `sub_query` dimension always applies, whatever
/// the query filters by.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct SubQueryFilterItem {
    pub dimension: String,
    pub filter: FilterItem,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct TimeDimension {
    pub dimension: String,
    pub granularity: Option<String>,
    #[serde(rename = "dateRange")]
    pub date_range: Option<Vec<String>>,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct FilterItem {
    pub or: Option<Vec<FilterItem>>,
    pub and: Option<Vec<FilterItem>>,
    pub member: Option<String>,
    pub dimension: Option<String>,
    pub operator: Option<String>,
    pub values: Option<Vec<FilterValue>>,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct OrderByItem {
    pub id: String,
    pub desc: Option<bool>,
}

impl OrderByItem {
    pub fn is_desc(&self) -> bool {
        self.desc.unwrap_or(false)
    }
}

impl FilterItem {
    pub fn member(&self) -> Option<&String> {
        self.member.as_ref().or(self.dimension.as_ref())
    }
}

#[derive(Serialize, Deserialize, Debug, nativebridge::NativeBridgeStatic)]
pub struct BaseQueryOptionsStatic {
    #[serde(rename = "timeDimensions")]
    pub time_dimensions: Option<Vec<TimeDimension>>,
    pub timezone: Option<String>,
    pub filters: Option<Vec<FilterItem>>,
    pub order: Option<Vec<OrderByItem>>,
    pub limit: Option<String>,
    #[serde(rename = "rowLimit")]
    pub row_limit: Option<String>,
    pub offset: Option<String>,
    pub ungrouped: Option<bool>,
    #[serde(rename = "exportAnnotatedSql")]
    pub export_annotated_sql: bool,
    #[serde(rename = "preAggregationQuery")]
    pub pre_aggregation_query: Option<bool>,
    #[serde(rename = "preAggregationsMatchOnly")]
    pub pre_aggregations_match_only: Option<bool>,
    #[serde(rename = "useOriginalSqlPreAggregationsInPreAggregation")]
    pub use_original_sql_pre_aggregations_in_pre_aggregation: Option<bool>,
    #[serde(rename = "totalQuery")]
    pub total_query: Option<bool>,
    #[serde(rename = "cubestoreSupportMultistage")]
    pub cubestore_support_multistage: Option<bool>,
    #[serde(rename = "multiStageLeafMerge")]
    pub multi_stage_leaf_merge: Option<bool>,
    #[serde(rename = "multiStageScanSharing")]
    pub multi_stage_scan_sharing: Option<bool>,
    #[serde(rename = "cubestoreUnionFullKeyAggregate")]
    pub cubestore_union_full_key_aggregate: Option<bool>,
    #[serde(rename = "unionFullKeyAggregate")]
    pub union_full_key_aggregate: Option<bool>,
    #[serde(rename = "maxMultiStageDepth")]
    pub max_multi_stage_depth: Option<usize>,
    #[serde(rename = "maxMultiStageStages")]
    pub max_multi_stage_stages: Option<usize>,
    #[serde(rename = "maxMemberResolutionDepth")]
    pub max_member_resolution_depth: Option<usize>,
    #[serde(rename = "disableExternalPreAggregations")]
    pub disable_external_pre_aggregations: bool,
    // Plans the query on the cubes' own SQL: no rollup is matched. A rollup
    // that falls back to the source when a query reads outside its build range
    // needs the same query without it.
    #[serde(rename = "disableRollupPreAggregations", default)]
    pub disable_rollup_pre_aggregations: Option<bool>,
    #[serde(rename = "preAggregationId")]
    pub pre_aggregation_id: Option<String>,
    #[serde(rename = "convertTzForRawTimeDimension")]
    pub convert_tz_for_raw_time_dimension: Option<bool>,
    #[serde(rename = "maskedMembers")]
    pub masked_members: Option<Vec<MaskedMemberItem>>,
    #[serde(rename = "subQueryFilters", default)]
    pub sub_query_filters: Option<Vec<SubQueryFilterItem>>,
    #[serde(rename = "memberToAlias", default)]
    pub member_to_alias: Option<HashMap<String, String>>,
    /// The data source whose dialect builds the query: its compiled templates are cached
    /// under it. `None` doesn't cache.
    #[serde(rename = "dataSource", default)]
    pub data_source: Option<String>,
    /// Set on `declared_rollup`: the rollup's dimensions, time dimensions and segments in
    /// the order they are declared in, which is the order the rollup is matched by.
    #[serde(rename = "rollupJoinMembers", default)]
    pub rollup_join_members: Option<Vec<String>>,
}

#[nativebridge::native_bridge(BaseQueryOptionsStatic, with_static_meta)]
pub trait BaseQueryOptions {
    #[nbridge(field, optional, vec)]
    fn measures(&self) -> Result<Option<Vec<OptionsMember>>, CubeError>;
    #[nbridge(field, optional, vec)]
    fn dimensions(&self) -> Result<Option<Vec<OptionsMember>>, CubeError>;
    #[nbridge(field, optional, vec)]
    fn segments(&self) -> Result<Option<Vec<OptionsMember>>, CubeError>;
    #[nbridge(field)]
    fn cube_evaluator(&self) -> Result<Rc<dyn CubeEvaluator>, CubeError>;
    #[nbridge(field)]
    fn base_tools(&self) -> Result<Rc<dyn BaseTools>, CubeError>;
    #[nbridge(field)]
    fn join_graph(&self) -> Result<Rc<dyn JoinGraph>, CubeError>;
    #[nbridge(field)]
    fn security_context(&self) -> Result<Rc<dyn SecurityContext>, CubeError>;
    #[nbridge(field, optional, vec)]
    fn join_hints(&self) -> Result<Option<Vec<JoinHintItem>>, CubeError>;
    #[nbridge(field, optional, vec)]
    fn subquery_joins(&self) -> Result<Option<Vec<Rc<dyn SubqueryJoin>>>, CubeError>;
    /// The same query with the members of the rollup it builds as they are declared.
    /// Planned instead of this one when it joins cubes another way.
    #[nbridge(field, optional)]
    fn declared_rollup(&self) -> Result<Option<Rc<dyn BaseQueryOptions>>, CubeError>;
}

#[cfg(test)]
mod tests {
    use super::FilterValue;

    #[test]
    fn deserializes_native_boolean() {
        let values: Vec<FilterValue> = serde_json::from_str("[true, false]").unwrap();
        assert_eq!(
            values,
            vec![FilterValue::Bool(true), FilterValue::Bool(false)]
        );
    }

    #[test]
    fn deserializes_native_integer() {
        let values: Vec<FilterValue> = serde_json::from_str("[42]").unwrap();
        assert_eq!(values, vec![FilterValue::Num(42.0)]);
    }

    #[test]
    fn deserializes_native_fractional_number() {
        let values: Vec<FilterValue> = serde_json::from_str("[42.5]").unwrap();
        assert_eq!(values, vec![FilterValue::Num(42.5)]);
    }

    #[test]
    fn deserializes_quoted_value_as_string() {
        let values: Vec<FilterValue> = serde_json::from_str(r#"["42"]"#).unwrap();
        assert_eq!(values, vec![FilterValue::Str("42".to_string())]);
    }

    #[test]
    fn deserializes_null() {
        let values: Vec<FilterValue> = serde_json::from_str("[null]").unwrap();
        assert_eq!(values, vec![FilterValue::Null]);
    }

    #[test]
    fn deserializes_mixed_value_array() {
        let values: Vec<FilterValue> = serde_json::from_str(r#"[true, 42, "x", null]"#).unwrap();
        assert_eq!(
            values,
            vec![
                FilterValue::Bool(true),
                FilterValue::Num(42.0),
                FilterValue::Str("x".to_string()),
                FilterValue::Null,
            ]
        );
    }

    #[test]
    fn to_param_string_renders_canonical_form() {
        assert_eq!(
            FilterValue::Bool(true).to_param_string().as_deref(),
            Some("true")
        );
        assert_eq!(
            FilterValue::Num(42.0).to_param_string().as_deref(),
            Some("42")
        );
        assert_eq!(
            FilterValue::Num(42.5).to_param_string().as_deref(),
            Some("42.5")
        );
        assert_eq!(
            FilterValue::Str("42".to_string())
                .to_param_string()
                .as_deref(),
            Some("42")
        );
        assert_eq!(FilterValue::Null.to_param_string(), None);
    }
}
