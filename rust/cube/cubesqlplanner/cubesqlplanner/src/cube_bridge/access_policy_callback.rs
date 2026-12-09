use super::base_query_options::FilterValue;
use super::security_context::{NativeSecurityContext, SecurityContext};
use cubenativeutils::wrappers::inner_types::InnerTypes;
use cubenativeutils::wrappers::object::{NativeArray, NativeBoolean, NativeFunction};
use cubenativeutils::wrappers::serializer::{NativeDeserialize, NativeSerialize};
use cubenativeutils::wrappers::{NativeContextHolder, NativeObjectHandle};
use cubenativeutils::CubeError;
use std::any::Any;
use std::rc::Rc;

/// An access policy's `conditions[].if`, evaluated against a security context.
pub trait AccessPolicyCondition {
    fn evaluate(&self, security_context: Rc<dyn SecurityContext>) -> Result<bool, CubeError>;
    fn as_any(self: Rc<Self>) -> Rc<dyn Any>;
}

/// The `values` of an access policy's row-level filter, evaluated against a
/// security context. `None` when the function returns no values.
pub trait AccessPolicyFilterValues {
    fn evaluate(
        &self,
        security_context: Rc<dyn SecurityContext>,
    ) -> Result<Option<Vec<FilterValue>>, CubeError>;
    fn as_any(self: Rc<Self>) -> Rc<dyn Any>;
}

// The function is kept with the compiled model and outlives the call that
// handed it over, so it runs in the context of the security context's call.
fn call_with_security_context<IT: InnerTypes>(
    function: &NativeObjectHandle<IT>,
    security_context: Rc<dyn SecurityContext>,
) -> Result<NativeObjectHandle<IT>, CubeError> {
    let security_context = security_context
        .as_any()
        .downcast::<NativeSecurityContext<IT>>()
        .map_err(|_| CubeError::internal("Cannot downcast security context".to_string()))?;
    let security_context = security_context.native_object().clone();
    let context = NativeContextHolder::<IT>::new(security_context.get_context());
    let function = function.try_clone_to_context_ref(context.as_holder_ref())?;
    function.to_function()?.call(vec![security_context])
}

#[derive(Clone)]
pub struct NativeAccessPolicyCondition<IT: InnerTypes> {
    native_object: NativeObjectHandle<IT>,
}

impl<IT: InnerTypes> AccessPolicyCondition for NativeAccessPolicyCondition<IT> {
    fn evaluate(&self, security_context: Rc<dyn SecurityContext>) -> Result<bool, CubeError> {
        let result = call_with_security_context(&self.native_object, security_context)?;
        result
            .to_boolean()
            .and_then(|result| result.value())
            .map_err(|_| CubeError::user("Access policy condition must return boolean".to_string()))
    }

    fn as_any(self: Rc<Self>) -> Rc<dyn Any> {
        self
    }
}

#[derive(Clone)]
pub struct NativeAccessPolicyFilterValues<IT: InnerTypes> {
    native_object: NativeObjectHandle<IT>,
}

impl<IT: InnerTypes> AccessPolicyFilterValues for NativeAccessPolicyFilterValues<IT> {
    fn evaluate(
        &self,
        security_context: Rc<dyn SecurityContext>,
    ) -> Result<Option<Vec<FilterValue>>, CubeError> {
        let result = call_with_security_context(&self.native_object, security_context)?;
        if result.is_undefined()? || result.is_null()? {
            return Ok(None);
        }
        // A single value stands for a one-element list.
        let values = match result.to_array() {
            Ok(array) => array.to_vec()?,
            Err(_) => vec![result],
        };
        let values = values
            .into_iter()
            .map(FilterValue::from_native)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Some(values))
    }

    fn as_any(self: Rc<Self>) -> Rc<dyn Any> {
        self
    }
}

macro_rules! native_callback_serialization {
    ($native:ident) => {
        impl<IT: InnerTypes> NativeSerialize<IT> for $native<IT> {
            fn to_native(
                &self,
                _context: NativeContextHolder<IT>,
            ) -> Result<NativeObjectHandle<IT>, CubeError> {
                Ok(self.native_object.clone())
            }
        }

        impl<IT: InnerTypes> NativeDeserialize<IT> for $native<IT> {
            fn from_native(native_object: NativeObjectHandle<IT>) -> Result<Self, CubeError> {
                native_object.to_function()?;
                Ok(Self { native_object })
            }
        }
    };
}

native_callback_serialization!(NativeAccessPolicyCondition);
native_callback_serialization!(NativeAccessPolicyFilterValues);
