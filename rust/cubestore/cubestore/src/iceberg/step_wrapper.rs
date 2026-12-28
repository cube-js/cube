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

#[cfg(test)]
pub mod tests {
    use super::*;
    use crate::iceberg::memory_pool::SharedPool;
    use datafusion::arrow::array::RecordBatch;
    use datafusion::execution::memory_pool::MemoryPool;
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::execution::TaskContext;
    use datafusion::prelude::SessionConfig;
    use futures::TryStreamExt;
    use std::time::Duration;

    /// Runs the first partition of a step, which must free its memory.
    pub async fn run_with_memory(
        plan: &dyn ExecutionPlan,
        memory: usize,
        batch_size: usize,
    ) -> Result<Vec<RecordBatch>> {
        let pool = Arc::new(SharedPool::new(memory)) as Arc<dyn MemoryPool>;
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(pool.clone())
            .build_arc()?;
        let context = TaskContext::default()
            .with_session_config(SessionConfig::new().with_batch_size(batch_size))
            .with_runtime(runtime);
        let batches = plan.execute(0, Arc::new(context))?.try_collect().await;
        // Tasks that read ahead stop a little later than those who wait for them.
        for _ in 0..1000 {
            if pool.reserved() == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(pool.reserved(), 0);
        batches
    }
}
