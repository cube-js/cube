mod check_memory;
mod distributed_partial_aggregate;
pub mod flatten_union;
mod inline_aggregate_rewriter;
pub mod is_not_distinct_from_join_keys;
mod nested_aggregate_pushdown;
pub mod prune_union_columns;
pub mod rewrite_plan;
pub mod rolling_optimizer;
mod trace_data_loaded;

use super::serialized_plan::PreSerializedPlan;
use crate::cluster::{Cluster, PlanningFlags};
use crate::queryplanner::optimizations::distributed_partial_aggregate::{
    add_limit_to_workers, drop_sort_merge_under_global_aggregate, ensure_partition_merge,
    push_aggregate_to_workers, push_sorted_partial_aggregate_below_merge,
    push_worker_sort_and_limit, replace_suboptimal_merge_sorts,
};
use crate::queryplanner::optimizations::inline_aggregate_rewriter::replace_with_inline_aggregate;
use crate::queryplanner::optimizations::nested_aggregate_pushdown::push_nested_aggregate_to_workers;
use crate::queryplanner::planning::CubeExtensionPlanner;
use crate::queryplanner::pretty_printers::{pp_phys_plan_ext, PPOptions};
use crate::queryplanner::rolling::RollingWindowPlanner;
use crate::queryplanner::trace_data_loaded::DataLoadedSize;
use crate::util::memory::MemoryHandler;
use async_trait::async_trait;
use check_memory::add_check_memory_exec;
use datafusion::config::ConfigOptions;
use datafusion::error::DataFusionError;
use datafusion::execution::context::QueryPlanner;
use datafusion::execution::SessionState;
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_planner::{DefaultPhysicalPlanner, PhysicalPlanner};
use distributed_partial_aggregate::ensure_partition_merge_with_acceptable_parent;
use rewrite_plan::rewrite_physical_plan;
use std::fmt::{Debug, Formatter};
use std::sync::Arc;
use trace_data_loaded::add_trace_data_loaded_exec;

pub struct CubeQueryPlanner {
    /// Set on the router
    cluster: Option<Arc<dyn Cluster>>,
    /// Set on the worker
    worker_partition_count: Option<usize>,
    serialized_plan: Arc<PreSerializedPlan>,
    memory_handler: Arc<dyn MemoryHandler>,
    data_loaded_size: Option<Arc<DataLoadedSize>>,
    /// On the router, this node's own configuration; on a worker, what the router sent.
    planning_flags: PlanningFlags,
    group_by_limit_per_partition: bool,
}

impl CubeQueryPlanner {
    pub fn new_on_router(
        cluster: Arc<dyn Cluster>,
        serialized_plan: Arc<PreSerializedPlan>,
        memory_handler: Arc<dyn MemoryHandler>,
        planning_flags: PlanningFlags,
        group_by_limit_per_partition: bool,
    ) -> CubeQueryPlanner {
        CubeQueryPlanner {
            cluster: Some(cluster),
            worker_partition_count: None,
            serialized_plan,
            memory_handler,
            data_loaded_size: None,
            planning_flags,
            group_by_limit_per_partition,
        }
    }

    /// The worker plans from the flags the router sent, not from its own configuration: the two
    /// halves of a split plan only fit together when both were planned from the same values.
    pub fn new_on_worker(
        serialized_plan: Arc<PreSerializedPlan>,
        worker_partition_count: usize,
        memory_handler: Arc<dyn MemoryHandler>,
        data_loaded_size: Option<Arc<DataLoadedSize>>,
        planning_flags: PlanningFlags,
        group_by_limit_per_partition: bool,
    ) -> CubeQueryPlanner {
        CubeQueryPlanner {
            serialized_plan,
            cluster: None,
            worker_partition_count: Some(worker_partition_count),
            memory_handler,
            data_loaded_size,
            planning_flags,
            group_by_limit_per_partition,
        }
    }
}

impl CubeQueryPlanner {
    pub fn planning_flags(&self) -> PlanningFlags {
        self.planning_flags
    }
}

impl Debug for CubeQueryPlanner {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "CubeQueryPlanner")
    }
}

#[async_trait]
impl QueryPlanner for CubeQueryPlanner {
    async fn create_physical_plan(
        &self,
        logical_plan: &LogicalPlan,
        ctx_state: &SessionState,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let p = DefaultPhysicalPlanner::with_extension_planners(vec![
            Arc::new(CubeExtensionPlanner {
                cluster: self.cluster.clone(),
                worker_partition_count: self.worker_partition_count,
                serialized_plan: self.serialized_plan.clone(),
                planning_flags: self.planning_flags,
            }),
            Arc::new(RollingWindowPlanner {}),
        ])
        .create_physical_plan(logical_plan, ctx_state)
        .await?;
        let result = finalize_physical_plan(
            p,
            self.memory_handler.clone(),
            self.data_loaded_size.clone(),
            ctx_state.config().options(),
            self.planning_flags.group_by_limit_factor,
            self.group_by_limit_per_partition,
        );
        result
    }
}

#[derive(Debug)]
pub struct PreOptimizeRule {
    push_partial_aggregate_below_merge: bool,
    coalesce_under_hash_aggregate: bool,
    nested_aggregate_pushdown: bool,
}

impl PreOptimizeRule {
    pub fn new(
        push_partial_aggregate_below_merge: bool,
        coalesce_under_hash_aggregate: bool,
        nested_aggregate_pushdown: bool,
    ) -> Self {
        Self {
            push_partial_aggregate_below_merge,
            coalesce_under_hash_aggregate,
            nested_aggregate_pushdown,
        }
    }
}

impl PhysicalOptimizerRule for PreOptimizeRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        pre_optimize_physical_plan(
            plan,
            self.push_partial_aggregate_below_merge,
            self.coalesce_under_hash_aggregate,
            self.nested_aggregate_pushdown,
        )
    }

    fn name(&self) -> &str {
        "PreOptimizeRule"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

fn pre_optimize_physical_plan(
    p: Arc<dyn ExecutionPlan>,
    push_partial_aggregate_below_merge: bool,
    coalesce_under_hash_aggregate: bool,
    nested_aggregate_pushdown: bool,
) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
    let p = rewrite_physical_plan(p, &mut |p| push_aggregate_to_workers(p))?;
    let p = if nested_aggregate_pushdown {
        rewrite_physical_plan(p, &mut |p| push_nested_aggregate_to_workers(p))?
    } else {
        p
    };

    // Handles non-root-node cases
    let p = rewrite_physical_plan(p, &mut |p| ensure_partition_merge_with_acceptable_parent(p))?;
    // Handles the root node case
    let p = ensure_partition_merge(p)?;

    // Make the merge carry partial aggregate states instead of all raw rows
    let p = if push_partial_aggregate_below_merge {
        rewrite_physical_plan(p, &mut |p| push_sorted_partial_aggregate_below_merge(p))?
    } else {
        p
    };

    // Global (no GROUP BY) aggregates -- and, when enabled, grouped hash aggregates -- don't need
    // their input merged in the sort order.
    let p = rewrite_physical_plan(p, &mut |p| {
        drop_sort_merge_under_global_aggregate(p, coalesce_under_hash_aggregate)
    })?;

    // Replace sorted AggregateExec with InlineAggregateExec for better performance
    let p = rewrite_physical_plan(p, &mut |p| replace_with_inline_aggregate(p))?;

    Ok(p)
}

// These really could just be physical plan optimizers appended to the DF list.
fn finalize_physical_plan(
    p: Arc<dyn ExecutionPlan>,
    memory_handler: Arc<dyn MemoryHandler>,
    data_loaded_size: Option<Arc<DataLoadedSize>>,
    config: &ConfigOptions,
    group_by_limit_factor: usize,
    group_by_limit_per_partition: bool,
) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
    let p = rewrite_physical_plan(p, &mut |p| add_check_memory_exec(p, memory_handler.clone()))?;
    log::trace!(
        "Rewrote physical plan by add_check_memory_exec:\n{}",
        pp_phys_plan_ext(p.as_ref(), &PPOptions::show_nonmeta())
    );
    let p = if let Some(data_loaded_size) = data_loaded_size {
        rewrite_physical_plan(p, &mut |p| add_trace_data_loaded_exec(p, &data_loaded_size))?
    } else {
        p
    };
    log::trace!(
        "Rewrote physical plan by add_trace_data_loaded_exec:\n{}",
        pp_phys_plan_ext(p.as_ref(), &PPOptions::show_nonmeta())
    );
    let p = rewrite_physical_plan(p, &mut |p| add_limit_to_workers(p, config))?;
    log::trace!(
        "Rewrote physical plan by add_limit_to_workers:\n{}",
        pp_phys_plan_ext(p.as_ref(), &PPOptions::show_nonmeta())
    );
    let p = rewrite_physical_plan(p, &mut |p| replace_suboptimal_merge_sorts(p))?;
    log::trace!(
        "Rewrote physical plan by replace_suboptimal_merge_sorts:\n{}",
        pp_phys_plan_ext(p.as_ref(), &PPOptions::show_nonmeta())
    );
    // Last: bound worker memory for ORDER BY <group cols> LIMIT that isn't an index prefix. Runs
    // after replace_suboptimal_merge_sorts so it doesn't push the query's row limit into the
    // worker merge we add (which would cut uncombined partial rows and undercount).
    let p = rewrite_physical_plan(p, &mut |p| {
        push_worker_sort_and_limit(p, group_by_limit_factor, group_by_limit_per_partition)
    })?;
    log::trace!(
        "Rewrote physical plan by push_worker_sort_and_limit:\n{}",
        pp_phys_plan_ext(p.as_ref(), &PPOptions::show_nonmeta())
    );
    Ok(p)
}
