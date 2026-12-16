use super::access_policy_filter::{AccessPolicyFilter, NativeAccessPolicyFilter};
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

#[derive(Serialize, Deserialize, Debug, Clone, nativebridge::NativeBridgeStatic)]
pub struct AccessPolicyRowLevelStatic {
    #[serde(rename = "allowAll")]
    pub allow_all: Option<bool>,
}

#[nativebridge::native_bridge(AccessPolicyRowLevelStatic, with_static_meta)]
pub trait AccessPolicyRowLevel {
    #[nbridge(field, optional, vec)]
    fn filters(&self) -> Result<Option<Vec<Rc<dyn AccessPolicyFilter>>>, CubeError>;
}
