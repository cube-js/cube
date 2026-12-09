use crate::cube_bridge::access_policy_callback::{AccessPolicyCondition, AccessPolicyFilterValues};
use crate::cube_bridge::access_policy_definition::{
    AccessPolicyDefinition, AccessPolicyDefinitionStatic, AccessPolicyMembers,
};
use crate::cube_bridge::access_policy_filter::{AccessPolicyFilter, AccessPolicyFilterStatic};
use crate::cube_bridge::access_policy_row_level::{
    AccessPolicyRowLevel, AccessPolicyRowLevelStatic,
};
use crate::cube_bridge::base_query_options::FilterValue;
use crate::cube_bridge::security_context::SecurityContext;
use cubenativeutils::CubeError;
use std::any::Any;
use std::rc::Rc;
use typed_builder::TypedBuilder;

/// A condition that evaluates to the same result for every security context.
pub struct MockAccessPolicyCondition(pub bool);

impl AccessPolicyCondition for MockAccessPolicyCondition {
    fn evaluate(&self, _security_context: Rc<dyn SecurityContext>) -> Result<bool, CubeError> {
        Ok(self.0)
    }

    fn as_any(self: Rc<Self>) -> Rc<dyn Any> {
        self
    }
}

/// Filter values that are the same for every security context.
pub struct MockAccessPolicyFilterValues(pub Option<Vec<FilterValue>>);

impl AccessPolicyFilterValues for MockAccessPolicyFilterValues {
    fn evaluate(
        &self,
        _security_context: Rc<dyn SecurityContext>,
    ) -> Result<Option<Vec<FilterValue>>, CubeError> {
        Ok(self.0.clone())
    }

    fn as_any(self: Rc<Self>) -> Rc<dyn Any> {
        self
    }
}

#[derive(Clone, Debug, TypedBuilder)]
pub struct MockAccessPolicyFilter {
    #[builder(default, setter(strip_option(fallback = member_reference_opt)))]
    member_reference: Option<String>,
    #[builder(default, setter(strip_option(fallback = operator_opt)))]
    operator: Option<String>,
    #[builder(default)]
    values: Option<Vec<FilterValue>>,
    #[builder(default)]
    and: Option<Vec<MockAccessPolicyFilter>>,
    #[builder(default)]
    or: Option<Vec<MockAccessPolicyFilter>>,
}

impl_static_data!(
    MockAccessPolicyFilter,
    AccessPolicyFilterStatic,
    member_reference,
    operator
);

fn nested_filters(
    filters: &Option<Vec<MockAccessPolicyFilter>>,
) -> Option<Vec<Rc<dyn AccessPolicyFilter>>> {
    filters.as_ref().map(|filters| {
        filters
            .iter()
            .map(|filter| Rc::new(filter.clone()) as Rc<dyn AccessPolicyFilter>)
            .collect()
    })
}

impl AccessPolicyFilter for MockAccessPolicyFilter {
    crate::impl_static_data_method!(AccessPolicyFilterStatic);

    fn has_values(&self) -> Result<bool, CubeError> {
        Ok(self.values.is_some())
    }

    fn values(&self) -> Result<Option<Rc<dyn AccessPolicyFilterValues>>, CubeError> {
        Ok(self.values.as_ref().map(|values| {
            Rc::new(MockAccessPolicyFilterValues(Some(values.clone())))
                as Rc<dyn AccessPolicyFilterValues>
        }))
    }

    fn has_and(&self) -> Result<bool, CubeError> {
        Ok(self.and.is_some())
    }

    fn and(&self) -> Result<Option<Vec<Rc<dyn AccessPolicyFilter>>>, CubeError> {
        Ok(nested_filters(&self.and))
    }

    fn has_or(&self) -> Result<bool, CubeError> {
        Ok(self.or.is_some())
    }

    fn or(&self) -> Result<Option<Vec<Rc<dyn AccessPolicyFilter>>>, CubeError> {
        Ok(nested_filters(&self.or))
    }

    fn as_any(self: Rc<Self>) -> Rc<dyn Any> {
        self
    }
}

#[derive(Clone, Debug, TypedBuilder)]
pub struct MockAccessPolicyRowLevel {
    #[builder(default)]
    allow_all: Option<bool>,
    #[builder(default)]
    filters: Option<Vec<MockAccessPolicyFilter>>,
}

impl_static_data!(
    MockAccessPolicyRowLevel,
    AccessPolicyRowLevelStatic,
    allow_all
);

impl AccessPolicyRowLevel for MockAccessPolicyRowLevel {
    crate::impl_static_data_method!(AccessPolicyRowLevelStatic);

    fn has_filters(&self) -> Result<bool, CubeError> {
        Ok(self.filters.is_some())
    }

    fn filters(&self) -> Result<Option<Vec<Rc<dyn AccessPolicyFilter>>>, CubeError> {
        Ok(nested_filters(&self.filters))
    }

    fn as_any(self: Rc<Self>) -> Rc<dyn Any> {
        self
    }
}

#[derive(Clone, Debug, TypedBuilder)]
pub struct MockAccessPolicyDefinition {
    #[builder(setter(into))]
    cube_name: String,
    #[builder(default)]
    group: Option<String>,
    #[builder(default)]
    groups: Option<Vec<String>>,
    #[builder(default)]
    member_level: Option<AccessPolicyMembers>,
    #[builder(default)]
    member_masking: Option<AccessPolicyMembers>,
    #[builder(default)]
    conditions: Vec<bool>,
    #[builder(default)]
    row_level: Option<MockAccessPolicyRowLevel>,
}

impl_static_data!(
    MockAccessPolicyDefinition,
    AccessPolicyDefinitionStatic,
    cube_name,
    group,
    groups,
    member_level,
    member_masking
);

impl AccessPolicyDefinition for MockAccessPolicyDefinition {
    crate::impl_static_data_method!(AccessPolicyDefinitionStatic);

    fn has_conditions(&self) -> Result<bool, CubeError> {
        Ok(!self.conditions.is_empty())
    }

    fn conditions(&self) -> Result<Option<Vec<Rc<dyn AccessPolicyCondition>>>, CubeError> {
        Ok(Some(
            self.conditions
                .iter()
                .map(|result| {
                    Rc::new(MockAccessPolicyCondition(*result)) as Rc<dyn AccessPolicyCondition>
                })
                .collect(),
        ))
    }

    fn has_row_level(&self) -> Result<bool, CubeError> {
        Ok(self.row_level.is_some())
    }

    fn row_level(&self) -> Result<Option<Rc<dyn AccessPolicyRowLevel>>, CubeError> {
        Ok(self
            .row_level
            .as_ref()
            .map(|row_level| Rc::new(row_level.clone()) as Rc<dyn AccessPolicyRowLevel>))
    }

    fn as_any(self: Rc<Self>) -> Rc<dyn Any> {
        self
    }
}
