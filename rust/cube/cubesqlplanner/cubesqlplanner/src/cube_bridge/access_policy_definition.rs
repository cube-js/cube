use super::access_policy_callback::{AccessPolicyCondition, NativeAccessPolicyCondition};
use super::access_policy_row_level::{AccessPolicyRowLevel, NativeAccessPolicyRowLevel};
use cubenativeutils::wrappers::serializer::{
    NativeDeserialize, NativeDeserializer, NativeSerialize,
};
use cubenativeutils::wrappers::NativeArray;
use cubenativeutils::wrappers::NativeContextHolder;
use cubenativeutils::wrappers::NativeObjectHandle;
use cubenativeutils::CubeError;
use serde::{Deserialize, Serialize};
use std::any::Any;
use std::rc::Rc;

/// The members an access policy's `memberLevel` or `memberMasking` covers.
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq)]
pub struct AccessPolicyMembers {
    #[serde(rename = "includesMembers", default)]
    pub includes_members: Vec<String>,
    #[serde(rename = "excludesMembers", default)]
    pub excludes_members: Vec<String>,
}

#[derive(Serialize, Deserialize, Debug, Clone, nativebridge::NativeBridgeStatic)]
pub struct AccessPolicyDefinitionStatic {
    #[serde(rename = "cubeName")]
    pub cube_name: String,
    pub group: Option<String>,
    pub groups: Option<Vec<String>>,
    #[serde(rename = "memberLevel")]
    pub member_level: Option<AccessPolicyMembers>,
    #[serde(rename = "memberMasking")]
    pub member_masking: Option<AccessPolicyMembers>,
}

#[nativebridge::native_bridge(AccessPolicyDefinitionStatic, with_static_meta)]
pub trait AccessPolicyDefinition {
    #[nbridge(field, optional, vec)]
    fn conditions(&self) -> Result<Option<Vec<Rc<dyn AccessPolicyCondition>>>, CubeError>;
    #[nbridge(field, optional)]
    fn row_level(&self) -> Result<Option<Rc<dyn AccessPolicyRowLevel>>, CubeError>;
}
