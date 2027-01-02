use super::case_variant::CaseVariant;
use super::geo_item::{GeoItem, NativeGeoItem};
use super::member_sql::{MemberSql, NativeMemberSql};
use super::multi_stage_filter::{MultiStageFilterReferences, NativeMultiStageFilterReferences};
use crate::cube_bridge::timeshift_definition::{NativeTimeShiftDefinition, TimeShiftDefinition};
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
pub struct DimensionDefinitionStatic {
    #[serde(rename = "type")]
    pub dimension_type: String,
    #[serde(rename = "ownedByCube")]
    pub owned_by_cube: Option<bool>,
    #[serde(rename = "multiStage")]
    pub multi_stage: Option<bool>,
    #[serde(rename = "addGroupByReferences")]
    pub add_group_by_references: Option<Vec<String>>,
    #[serde(rename = "subQuery")]
    pub sub_query: Option<bool>,
    #[serde(rename = "propagateFiltersToSubQuery")]
    pub propagate_filters_to_sub_query: Option<bool>,
    pub values: Option<Vec<String>>,
    #[serde(rename = "primaryKey")]
    pub primary_key: Option<bool>,
    #[serde(rename = "fieldType")]
    pub field_type: Option<String>,
    /// The column holds wall-clock local time, which no query timezone converts.
    #[serde(rename = "localTime")]
    pub local_time: Option<bool>,
    /// Re-exported by a view from its `includes`, rather than declared by it.
    pub included: Option<bool>,
    /// A view dimension each include of the view remaps to a dimension of its own.
    pub shared: Option<bool>,
    /// Shared dimension name -> full path of the dimension it stands for in this member's include.
    #[serde(rename = "dimensionRemap")]
    pub dimension_remap: Option<HashMap<String, String>>,
}

#[nativebridge::native_bridge(DimensionDefinitionStatic, with_static_meta)]
pub trait DimensionDefinition {
    #[nbridge(field, optional)]
    fn sql(&self) -> Result<Option<Rc<dyn MemberSql>>, CubeError>;

    #[nbridge(field, optional)]
    fn case(&self) -> Result<Option<CaseVariant>, CubeError>;

    #[nbridge(field, optional)]
    fn latitude(&self) -> Result<Option<Rc<dyn GeoItem>>, CubeError>;

    #[nbridge(field, optional)]
    fn longitude(&self) -> Result<Option<Rc<dyn GeoItem>>, CubeError>;

    #[nbridge(field, vec, optional)]
    fn time_shift(&self) -> Result<Option<Vec<Rc<dyn TimeShiftDefinition>>>, CubeError>;

    #[nbridge(field, optional)]
    fn filter(&self) -> Result<Option<Rc<dyn MultiStageFilterReferences>>, CubeError>;

    #[nbridge(field, optional)]
    fn mask_sql(&self) -> Result<Option<Rc<dyn MemberSql>>, CubeError>;
}
