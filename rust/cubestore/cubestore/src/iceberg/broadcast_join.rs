use crate::iceberg::distributed::iceberg_scan;
use crate::iceberg::join_filters::BuildKeys;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{internal_err, Statistics};
use datafusion::error::Result;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::metrics::MetricsSet;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use datafusion_distributed::{DistributedLeafExec, NetworkBoundaryExt};
use std::fmt::Formatter;
use std::sync::{Arc, OnceLock};

/// Runs a hash join whose build side goes to all workers. The filter that such a join sets looks
/// keys up in its hash table, which other workers don't have: they would get only the smallest and
/// the largest key. For scans in other stages this step sends a set of the keys.
#[derive(Debug)]
pub struct BroadcastJoinExec {
    join: Arc<dyn ExecutionPlan>,
    /// The join that runs, shared by all partitions.
    running: OnceLock<Arc<dyn ExecutionPlan>>,
}

impl BroadcastJoinExec {
    pub fn try_new(join: Arc<dyn ExecutionPlan>) -> Result<Self> {
        if !Self::supports(join.as_ref()) {
            return internal_err!("BroadcastJoinExec can't run {}", join.name());
        }
        Ok(Self {
            join,
            running: OnceLock::new(),
        })
    }

    pub fn supports(plan: &dyn ExecutionPlan) -> bool {
        plan.downcast_ref::<HashJoinExec>().is_some_and(|join| {
            *join.partition_mode() == PartitionMode::CollectLeft
                && !join.null_aware
                && join.dynamic_filter_expr().is_some()
        })
    }

    fn start(&self) -> Result<Arc<dyn ExecutionPlan>> {
        let as_planned = || Ok(self.join.clone());
        let Some(join) = self.join.downcast_ref::<HashJoinExec>() else {
            return as_planned();
        };
        if has_scan_with_filter(join)? {
            return as_planned();
        }
        let Some(keys) = BuildKeys::of(join) else {
            return as_planned();
        };
        let build = Arc::new(ObservedExec {
            input: join.left().clone(),
            keys,
        });
        // Without the filter, which this step sets.
        let running = join.builder().reset_state();
        running
            .with_new_children(vec![build, join.right().clone()])?
            .build_exec()
    }
}

/// Whether a scan in the same stage uses the filter. It can look keys up in the hash table.
fn has_scan_with_filter(join: &HashJoinExec) -> Result<bool> {
    let id = join.dynamic_filter_expr().and_then(|f| f.expression_id());
    let mut found = false;
    join.right().apply(|plan| {
        if plan.is_network_boundary() {
            return Ok(TreeNodeRecursion::Jump);
        }
        let leaf = plan.downcast_ref::<DistributedLeafExec>();
        let scan = iceberg_scan(leaf.map_or(plan, |leaf| leaf.original()).as_ref());
        let mut filters = scan.iter().flat_map(|(scan, _)| scan.filters().exprs());
        found |= filters.any(|filter| filter.expression_id() == id);
        Ok(match found {
            true => TreeNodeRecursion::Stop,
            false => TreeNodeRecursion::Continue,
        })
    })?;
    Ok(found)
}

impl DisplayAs for BroadcastJoinExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "BroadcastJoinExec")
    }
}

impl ExecutionPlan for BroadcastJoinExec {
    fn name(&self) -> &str {
        "BroadcastJoinExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.join.properties()
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.join]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        match (children.pop(), children.is_empty()) {
            // The planner may have turned the join into one that doesn't need this step.
            (Some(join), true) if !Self::supports(join.as_ref()) => Ok(join),
            (Some(join), true) => Ok(Arc::new(Self::try_new(join)?)),
            _ => internal_err!("BroadcastJoinExec needs exactly one child"),
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let running = match self.running.get() {
            Some(running) => running,
            None => {
                let new = self.start()?;
                self.running.get_or_init(|| new)
            }
        };
        running.execute(partition, context)
    }

    fn metrics(&self) -> Option<MetricsSet> {
        let running = self.running.get()?;
        // Those of the join as planned are shown with it.
        (!Arc::ptr_eq(running, &self.join)).then(|| running.metrics())?
    }

    fn partition_statistics(&self, partition: Option<usize>) -> Result<Arc<Statistics>> {
        self.join.partition_statistics(partition)
    }
}

/// Takes the keys of the build side while the join reads it. Exists only while a join runs.
#[derive(Debug)]
struct ObservedExec {
    input: Arc<dyn ExecutionPlan>,
    keys: Arc<BuildKeys>,
}

impl DisplayAs for ObservedExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "ObservedExec")
    }
}

impl ExecutionPlan for ObservedExec {
    fn name(&self) -> &str {
        "ObservedExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        match (children.pop(), children.is_empty()) {
            (Some(input), true) => Ok(Arc::new(Self {
                input,
                keys: self.keys.clone(),
            })),
            _ => internal_err!("ObservedExec needs exactly one child"),
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let rows = self.input.execute(partition, context.clone())?;
        self.keys.clone().observe(partition, rows, &context)
    }
}
