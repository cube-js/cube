use crate::iceberg::broadcast_join::BroadcastJoinExec;
use crate::iceberg::spilling_join::SpillingJoinExec;
use crate::iceberg::step_wrapper::WrappedStep;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::config::ConfigOptions;
use datafusion::error::Result;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::joins::{
    CrossJoinExec, HashJoinExec, NestedLoopJoinExec, SortMergeJoinExec,
};
use datafusion::physical_plan::unnest::UnnestExec;
use datafusion::physical_plan::ExecutionPlan;
use std::sync::Arc;

/// Lets partitioned hash joins use the disk, lets broadcast joins send their keys, and lets a query
/// stop inside a step that makes many rows of a few. DataFusion checks for that only where rows
/// enter a plan, so a cancelled cross join would keep its thread until it is done.
#[derive(Debug)]
pub struct CooperativeJoins;

impl PhysicalOptimizerRule for CooperativeJoins {
    fn name(&self) -> &str {
        "CooperativeJoins"
    }

    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|plan| {
            let plan = if SpillingJoinExec::supports(plan.as_ref()) {
                Arc::new(SpillingJoinExec::try_new(plan)?)
            } else if BroadcastJoinExec::supports(plan.as_ref()) {
                Arc::new(BroadcastJoinExec::try_new(plan)?)
            } else {
                plan
            };
            if multiplies_rows(plan.as_ref()) {
                Ok(Transformed::yes(Arc::new(CooperativeExec::new(plan)) as _))
            } else {
                Ok(Transformed::no(plan))
            }
        })
        .data()
    }

    fn schema_check(&self) -> bool {
        true
    }
}

fn multiplies_rows(plan: &dyn ExecutionPlan) -> bool {
    plan.is::<CrossJoinExec>()
        || plan.is::<NestedLoopJoinExec>()
        || plan.is::<HashJoinExec>()
        || plan.is::<SpillingJoinExec>()
        || plan.is::<BroadcastJoinExec>()
        || plan.is::<SortMergeJoinExec>()
        || plan.is::<UnnestExec>()
}
