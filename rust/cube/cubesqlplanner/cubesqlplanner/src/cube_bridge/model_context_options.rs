use super::access_policy_definition::{AccessPolicyDefinition, NativeAccessPolicyDefinition};
use cubenativeutils::wrappers::serializer::{
    NativeDeserialize, NativeDeserializer, NativeSerialize,
};
use cubenativeutils::wrappers::NativeArray;
use cubenativeutils::wrappers::NativeContextHolder;
use cubenativeutils::wrappers::NativeObjectHandle;
use cubenativeutils::CubeError;
use std::any::Any;
use std::rc::Rc;

/// What a compiled data model hands the planner once, for every query against it.
#[nativebridge::native_bridge]
pub trait ModelContextOptions {
    #[nbridge(field, optional, vec)]
    fn access_policies(&self) -> Result<Option<Vec<Rc<dyn AccessPolicyDefinition>>>, CubeError>;
}
