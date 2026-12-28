//! Steps that do the work of a DataFusion step, which stays in the plan as their only child.

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::Statistics;
use datafusion::error::{DataFusionError, Result};
use datafusion::physical_plan::ExecutionPlan;
use std::sync::Arc;

pub trait WrappedStep: ExecutionPlan + Sized + 'static {
    const NAME: &'static str;

    fn supports(plan: &dyn ExecutionPlan) -> bool;

    /// Only for plans that are supported.
    fn wrap(plan: Arc<dyn ExecutionPlan>) -> Self;

    fn try_new(plan: Arc<dyn ExecutionPlan>) -> Result<Self> {
        if !Self::supports(plan.as_ref()) {
            let message = format!("{} can't run {}", Self::NAME, plan.name());
            return Err(DataFusionError::Internal(message));
        }
        Ok(Self::wrap(plan))
    }

    fn wrap_all(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|plan| {
            if !Self::supports(plan.as_ref()) {
                return Ok(Transformed::no(plan));
            }
            Ok(Transformed::yes(Arc::new(Self::wrap(plan)) as _))
        })
        .data()
    }

    fn with_child(mut children: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
        match (children.pop(), children.is_empty()) {
            // The planner may have turned it into one that doesn't need this step.
            (Some(plan), true) if !Self::supports(plan.as_ref()) => Ok(plan),
            (Some(plan), true) => Ok(Arc::new(Self::wrap(plan))),
            _ => Err(DataFusionError::Internal(format!(
                "{} needs exactly one child",
                Self::NAME
            ))),
        }
    }
}

/// Of a step that returns the same rows as its child.
pub fn child_statistics(children: &[Arc<Statistics>], schema: &SchemaRef) -> Arc<Statistics> {
    let child = children.first().cloned();
    child.unwrap_or_else(|| Arc::new(Statistics::new_unknown(schema)))
}
