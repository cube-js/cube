use super::case_variant::CaseVariant;
use super::member_order_by::{MemberOrderBy, NativeMemberOrderBy};
use super::member_sql::{MemberSql, NativeMemberSql};
use super::multi_stage_filter::{MultiStageFilterReferences, NativeMultiStageFilterReferences};
use super::multi_stage_grain::{MultiStageGrainReferences, NativeMultiStageGrainReferences};
use super::struct_with_sql_member::{NativeStructWithSqlMember, StructWithSqlMember};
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

#[derive(Serialize, Deserialize, Debug, PartialEq, Eq, Clone)]
pub struct TimeShiftReference {
    pub interval: Option<String>,
    pub name: Option<String>,
    #[serde(rename = "type")]
    pub shift_type: Option<String>,
    #[serde(rename = "timeDimension")]
    pub time_dimension: Option<String>,
}

#[derive(Serialize, Deserialize, Debug, PartialEq, Eq, Clone)]
pub struct RollingWindow {
    pub trailing: Option<String>,
    pub leading: Option<String>,
    pub offset: Option<String>,
    #[serde(rename = "type")]
    pub rolling_type: Option<String>,
    pub granularity: Option<String>,
}

#[derive(Serialize, Deserialize, Debug, nativebridge::NativeBridgeStatic)]
pub struct MeasureDefinitionStatic {
    #[serde(rename = "type")]
    pub measure_type: String,
    /// Aggregate applied to `sql` when `type` declares only the data type.
    /// On an `included` view measure it describes the source measure instead.
    #[serde(rename = "aggType")]
    pub agg_type: Option<String>,
    #[serde(rename = "ownedByCube")]
    pub owned_by_cube: Option<bool>,
    #[serde(rename = "multiStage")]
    pub multi_stage: Option<bool>,
    #[serde(rename = "reduceByReferences")]
    pub reduce_by_references: Option<Vec<String>>,
    #[serde(rename = "addGroupByReferences")]
    pub add_group_by_references: Option<Vec<String>>,
    #[serde(rename = "groupByReferences")]
    pub group_by_references: Option<Vec<String>>,
    #[serde(rename = "timeShiftReferences")]
    pub time_shift_references: Option<Vec<TimeShiftReference>>,
    #[serde(rename = "rollingWindow")]
    pub rolling_window: Option<RollingWindow>,
    /// Re-exported by a view from its `includes`, rather than declared by it.
    pub included: Option<bool>,
    /// Shared dimension name -> full path of the dimension it stands for in this member's include.
    #[serde(rename = "dimensionRemap")]
    pub dimension_remap: Option<HashMap<String, String>>,
}

#[nativebridge::native_bridge(MeasureDefinitionStatic, with_static_meta)]
pub trait MeasureDefinition {
    #[nbridge(field, optional)]
    fn sql(&self) -> Result<Option<Rc<dyn MemberSql>>, CubeError>;

    #[nbridge(field, optional)]
    fn case(&self) -> Result<Option<CaseVariant>, CubeError>;

    #[nbridge(field, optional, vec)]
    fn filters(&self) -> Result<Option<Vec<Rc<dyn StructWithSqlMember>>>, CubeError>;

    #[nbridge(field, optional)]
    fn filter(&self) -> Result<Option<Rc<dyn MultiStageFilterReferences>>, CubeError>;

    #[nbridge(field, optional)]
    fn grain(&self) -> Result<Option<Rc<dyn MultiStageGrainReferences>>, CubeError>;

    #[nbridge(field, optional, vec)]
    fn drill_filters(&self) -> Result<Option<Vec<Rc<dyn StructWithSqlMember>>>, CubeError>;

    #[nbridge(field, optional, vec)]
    fn order_by(&self) -> Result<Option<Vec<Rc<dyn MemberOrderBy>>>, CubeError>;

    #[nbridge(field, optional)]
    fn mask_sql(&self) -> Result<Option<Rc<dyn MemberSql>>, CubeError>;
}
