//! Takes back filters that cost more than they save, or never get to their scans.

use crate::iceberg::distributed::iceberg_scan;
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::{ColumnStatistics, JoinType, Statistics};
use datafusion::config::ConfigOptions;
use datafusion::datasource::source::{DataSource, DataSourceExec};
use datafusion::error::Result;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use datafusion::physical_plan::ExecutionPlan;
use datafusion_distributed::{DistributedExec, DistributedLeafExec, NetworkBoundaryExt};
use std::collections::HashSet;
use std::sync::Arc;

/// The keys of a build side with fewer rows than this part of the probe side are quickly read.
const SMALL_PART: usize = 100;

/// Without a condition on the build side of a join, it usually has all keys of the probe side, as
/// a table of orders has those of its items. Collecting many of them to skip nothing takes long,
/// and so does collecting the keys of more rows than there are to skip.
#[derive(Debug)]
pub struct UsefulFilters;

impl PhysicalOptimizerRule for UsefulFilters {
    fn name(&self) -> &str {
        "UsefulFilters"
    }

    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let mut useless = HashSet::new();
        let statistics = StatisticsContext::new();
        // Joins further up come first. Their filters can be on the build side of others.
        plan.apply(|plan| {
            if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
                find_useless(join, &statistics, &mut useless)?;
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        if useless.is_empty() {
            return Ok(plan);
        }
        without_filters(plan, &useless)
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Joins that the main node runs don't send their filters to the scans of the workers, which would
/// wait for them in vain.
pub fn without_unsent_filters(plan: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    if !plan.is::<DistributedExec>() {
        return Ok(plan);
    }
    let unsent = filters_set_by(&plan)?;
    if unsent.is_empty() {
        return Ok(plan);
    }
    plan.transform_down(|plan| {
        if !plan.is_network_boundary() {
            return Ok(Transformed::no(plan));
        }
        let plan = without_filters(plan, &unsent)?;
        Ok(Transformed::new(plan, true, TreeNodeRecursion::Jump))
    })
    .data()
}

/// Filters that the joins of a stage set.
pub fn filters_set_by(plan: &Arc<dyn ExecutionPlan>) -> Result<HashSet<u64>> {
    let mut ids = HashSet::new();
    plan.apply(|plan| {
        if plan.is_network_boundary() {
            return Ok(TreeNodeRecursion::Jump);
        }
        let filters = plan.dynamic_expressions_produced();
        ids.extend(filters.iter().filter_map(|f| f.expression_id()));
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(ids)
}

/// Takes filters off all scans of a plan.
fn without_filters(
    plan: Arc<dyn ExecutionPlan>,
    ids: &HashSet<u64>,
) -> Result<Arc<dyn ExecutionPlan>> {
    plan.transform_up(|plan| {
        if let Some(leaf) = plan.downcast_ref::<DistributedLeafExec>() {
            let variants = leaf.variants().iter().cloned();
            let variants = variants.map(|plan| without_filters(plan, ids));
            let variants = variants.collect::<Result<Vec<_>>>()?;
            let original = without_filters(leaf.original().clone(), ids)?;
            let leaf = DistributedLeafExec::try_new(original, variants)?;
            return Ok(Transformed::yes(Arc::new(leaf) as _));
        }
        let Some((scan, _)) = iceberg_scan(plan.as_ref()) else {
            return Ok(Transformed::no(plan));
        };
        let mut filters = scan.filters().clone();
        filters.retain(|filter| !is_one_of(filter, ids));
        let scan = scan.clone().with_filters(filters);
        Ok(Transformed::yes(DataSourceExec::from_data_source(scan) as _))
    })
    .data()
}

fn is_one_of(filter: &Arc<dyn PhysicalExpr>, ids: &HashSet<u64>) -> bool {
    filter.expression_id().is_some_and(|id| ids.contains(&id))
}

/// Adds the filter of a join if no scan has a use for it.
fn find_useless(
    join: &HashJoinExec,
    statistics: &StatisticsContext,
    useless: &mut HashSet<u64>,
) -> Result<()> {
    let filter = join.dynamic_filter_expr();
    let Some(id) = filter.and_then(|filter| filter.expression_id()) else {
        return Ok(());
    };
    let build = statistics.compute(join.left().as_ref(), &StatisticsArgs::new())?;
    let build_keys = join.on().iter().map(|(key, _)| column(key, &build));
    let build_keys = build_keys.collect::<Vec<_>>();
    let drops_rows = drops_rows(join.left(), useless)?;
    let mut is_useful = false;
    join.right().apply(|plan| {
        if let Some((scan, _)) = iceberg_scan(plan.as_ref()) {
            let filters = scan.filters().exprs().iter();
            let mut filters = filters.filter(|filter| filter.expression_id() == Some(id));
            if let Some(filter) = filters.next() {
                let table = scan.partition_statistics(None)?;
                let build_rows = build.num_rows.get_value();
                let rows = build_rows.zip(table.num_rows.get_value());
                is_useful |= rows.is_none_or(|(build, probe)| {
                    build < probe
                        && (drops_rows
                            || *build <= *probe / SMALL_PART
                            || !has_all_keys(&build_keys, &filter.children(), &table))
                });
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    if !is_useful {
        useless.insert(id);
    }
    Ok(())
}

/// Whether a plan returns only some rows of the tables that it reads.
fn drops_rows(plan: &Arc<dyn ExecutionPlan>, useless: &HashSet<u64>) -> Result<bool> {
    plan.exists(|plan| {
        let join = plan.downcast_ref::<HashJoinExec>();
        let is_semi = join.is_some_and(|join| {
            use JoinType::*;
            matches!(
                join.join_type(),
                LeftSemi | RightSemi | LeftAnti | RightAnti
            )
        });
        let is_filtered = iceberg_scan(plan.as_ref()).is_some_and(|(scan, _)| {
            let mut filters = scan.filters().exprs().iter();
            filters.any(|filter| !is_one_of(filter, useless))
        });
        Ok(is_semi || is_filtered || plan.is::<FilterExec>() || plan.fetch().is_some())
    })
}

fn column<'a>(key: &Arc<dyn PhysicalExpr>, of: &'a Statistics) -> Option<&'a ColumnStatistics> {
    of.column_statistics
        .get(key.downcast_ref::<Column>()?.index())
}

/// Whether the keys of a table are between those of the build side. `false` if that's not known.
fn has_all_keys(
    build_keys: &[Option<&ColumnStatistics>],
    probe_keys: &[&Arc<dyn PhysicalExpr>],
    table: &Statistics,
) -> bool {
    let mut keys = build_keys.iter().zip(probe_keys);
    keys.all(|(build, probe)| {
        let known = build.zip(column(probe, table));
        known.is_some_and(|(build, probe)| {
            is_within(&probe.min_value, &build.min_value, &build.max_value)
                && is_within(&probe.max_value, &build.min_value, &build.max_value)
        })
    })
}

fn is_within<T>(value: &Precision<T>, min: &Precision<T>, max: &Precision<T>) -> bool
where
    T: std::fmt::Debug + Clone + PartialEq + Eq + PartialOrd,
{
    match (value.get_value(), min.get_value(), max.get_value()) {
        (Some(value), Some(min), Some(max)) => min <= value && value <= max,
        _ => false,
    }
}
