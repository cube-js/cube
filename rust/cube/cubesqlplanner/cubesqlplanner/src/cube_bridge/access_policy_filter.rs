use super::access_policy_callback::{AccessPolicyFilterValues, NativeAccessPolicyFilterValues};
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

/// A row-level filter of an access policy: a member condition, or an `and` /
/// `or` of nested filters.
#[derive(Serialize, Deserialize, Debug, Clone, nativebridge::NativeBridgeStatic)]
pub struct AccessPolicyFilterStatic {
    #[serde(rename = "memberReference")]
    pub member_reference: Option<String>,
    pub operator: Option<String>,
}

#[nativebridge::native_bridge(AccessPolicyFilterStatic, with_static_meta)]
pub trait AccessPolicyFilter {
    #[nbridge(field, optional)]
    fn values(&self) -> Result<Option<Rc<dyn AccessPolicyFilterValues>>, CubeError>;
    #[nbridge(field, optional, vec)]
    fn and(&self) -> Result<Option<Vec<Rc<dyn AccessPolicyFilter>>>, CubeError>;
    #[nbridge(field, optional, vec)]
    fn or(&self) -> Result<Option<Vec<Rc<dyn AccessPolicyFilter>>>, CubeError>;
}
