use super::access_policy_definition::{AccessPolicyDefinition, NativeAccessPolicyDefinition};
use super::cube_definition::{CubeDefinition, NativeCubeDefinition};
use super::dimension_definition::{DimensionDefinition, NativeDimensionDefinition};
use super::measure_definition::{MeasureDefinition, NativeMeasureDefinition};
use super::member_sql::{MemberSql, NativeMemberSql};
use super::pre_aggregation_description::{
    NativePreAggregationDescription, PreAggregationDescription,
};
use super::segment_definition::{NativeSegmentDefinition, SegmentDefinition};
use crate::cube_bridge::granularity_definition::{
    GranularityDefinition, NativeGranularityDefinition,
};
use cubenativeutils::wrappers::serializer::{
    NativeDeserialize, NativeDeserializer, NativeSerialize,
};
use cubenativeutils::wrappers::NativeArray;
use cubenativeutils::wrappers::NativeContextHolder;
use cubenativeutils::wrappers::NativeObjectHandle;
use cubenativeutils::CubeError;
use serde::{Deserialize, Serialize};
use std::any::Any;
use std::collections::HashMap;
use std::rc::Rc;

#[derive(Serialize, Deserialize, Debug, nativebridge::NativeBridgeStatic)]
pub struct CubeEvaluatorStatic {
    #[serde(rename = "primaryKeys")]
    pub primary_keys: HashMap<String, Vec<String>>,
}

#[derive(Deserialize, Clone, Debug, PartialEq, Eq, Hash)]
pub struct CallDep {
    pub name: String,
    pub parent: Option<usize>,
}

#[nativebridge::native_bridge(CubeEvaluatorStatic, with_static_meta)]
pub trait CubeEvaluator {
    fn parse_path(&self, path_type: String, path: String) -> Result<Vec<String>, CubeError>;
    fn measure_by_path(&self, measure_path: String)
        -> Result<Rc<dyn MeasureDefinition>, CubeError>;
    fn dimension_by_path(
        &self,
        dimension_path: String,
    ) -> Result<Rc<dyn DimensionDefinition>, CubeError>;
    fn segment_by_path(&self, segment_path: String)
        -> Result<Rc<dyn SegmentDefinition>, CubeError>;
    fn cube_from_path(&self, cube_path: String) -> Result<Rc<dyn CubeDefinition>, CubeError>;
    fn is_measure(&self, path: Vec<String>) -> Result<bool, CubeError>;
    fn is_dimension(&self, path: Vec<String>) -> Result<bool, CubeError>;
    fn is_segment(&self, path: Vec<String>) -> Result<bool, CubeError>;
    fn cube_exists(&self, name: String) -> Result<bool, CubeError>;
    fn resolve_granularity(
        &self,
        path: Vec<String>,
    ) -> Result<Rc<dyn GranularityDefinition>, CubeError>;
    #[nbridge(vec)]
    fn access_policies_for_cube(
        &self,
        cube_name: String,
    ) -> Result<Vec<Rc<dyn AccessPolicyDefinition>>, CubeError>;
    #[nbridge(vec)]
    fn pre_aggregations_for_cube_as_array(
        &self,
        cube_name: String,
    ) -> Result<Vec<Rc<dyn PreAggregationDescription>>, CubeError>;
    #[nbridge(optional)]
    fn pre_aggregation_description_by_name(
        &self,
        cube_name: String,
        name: String,
    ) -> Result<Option<Rc<dyn PreAggregationDescription>>, CubeError>;
    #[nbridge(vec)]
    fn evaluate_rollup_references(
        &self,
        cube: String,
        sql: Rc<dyn MemberSql>,
    ) -> Result<Vec<String>, CubeError>;
}
