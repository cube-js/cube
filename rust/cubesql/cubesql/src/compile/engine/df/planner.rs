use std::sync::Arc;

use crate::config::ConfigObj;
use async_trait::async_trait;
use datafusion::{
    error::{DataFusionError, Result},
    execution::context::{QueryPlanner, SessionState},
    logical_plan::{plan::Aggregate, Expr, LogicalPlan},
    physical_plan::{planner::DefaultPhysicalPlanner, ExecutionPlan, PhysicalPlanner},
};

use crate::{
    compile::engine::udf::{MEASURE_NOT_PUSHED_DOWN_ERROR, MEASURE_UDAF_NAME},
    transport::{LoadRequestMeta, TransportService},
};

use super::{
    scan::{CubeScanExtensionPlanner, CubeScanNode},
    wrapper::{CubeScanWrappedSqlNode, CubeScanWrapperNode},
};

pub struct CubeQueryPlanner {
    pub transport: Arc<dyn TransportService>,
    pub meta: LoadRequestMeta,
    pub config_obj: Arc<dyn ConfigObj>,
}

impl CubeQueryPlanner {
    pub fn new(
        transport: Arc<dyn TransportService>,
        meta: LoadRequestMeta,
        config_obj: Arc<dyn ConfigObj>,
    ) -> Self {
        Self {
            transport,
            meta,
            config_obj,
        }
    }
}

#[async_trait]
impl QueryPlanner for CubeQueryPlanner {
    /// Given a `LogicalPlan` created from above, create an
    /// `ExecutionPlan` suitable for execution
    async fn create_physical_plan(
        &self,
        logical_plan: &LogicalPlan,
        session_state: &SessionState,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // The accumulator of such a MEASURE() always fails, but it is only created once the scan
        // below has started a query in the data source, which can outlive the error
        if has_post_processed_measure(logical_plan) {
            return Err(DataFusionError::Execution(
                MEASURE_NOT_PUSHED_DOWN_ERROR.to_string(),
            ));
        }

        let physical_planner = DefaultPhysicalPlanner::with_extension_planners(vec![Arc::new(
            CubeScanExtensionPlanner {
                transport: self.transport.clone(),
                meta: self.meta.clone(),
                config_obj: self.config_obj.clone(),
            },
        )]);
        // Delegate most work of physical planning to the default physical planner
        physical_planner
            .create_physical_plan(logical_plan, session_state)
            .await
    }
}

/// Whether executing the plan computes `MEASURE()` outside of the queries sent to Cube
fn has_post_processed_measure(plan: &LogicalPlan) -> bool {
    match plan {
        // Shows the plan without executing it
        LogicalPlan::Explain(_) => return false,
        LogicalPlan::Extension(ext) => {
            let node = ext.node.as_any();
            if node.is::<CubeScanNode>()
                || node.is::<CubeScanWrapperNode>()
                || node.is::<CubeScanWrappedSqlNode>()
            {
                return false;
            }
        }
        LogicalPlan::Aggregate(Aggregate { aggr_expr, .. }) => {
            if aggr_expr.iter().any(is_measure_call) {
                return true;
            }
        }
        _ => {}
    }

    plan.inputs().into_iter().any(has_post_processed_measure)
}

fn is_measure_call(expr: &Expr) -> bool {
    match expr {
        Expr::Alias(expr, _) => is_measure_call(expr),
        Expr::AggregateUDF { fun, .. } => fun.name == MEASURE_UDAF_NAME,
        _ => false,
    }
}
