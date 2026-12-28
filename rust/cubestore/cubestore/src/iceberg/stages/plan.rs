use crate::iceberg::broadcast_join::BroadcastJoinExec;
use crate::iceberg::distributed::iceberg_scan;
use crate::iceberg::spilling_aggregate::SpillingAggregateExec;
use crate::iceberg::spilling_join::SpillingJoinExec;
use crate::iceberg::spilling_sort::SpillingSortExec;
use crate::iceberg::stages::key::{hash, Steps};
use crate::iceberg::stages::parts::is_divisible;
use crate::iceberg::stages::{
    KeptFile, KeptParts, MaterializeExec, StageStore, StageTask, TaskParts,
};
use crate::metastore::iceberg_stage::IcebergStage;
use crate::CubeError;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::error::{DataFusionError, Result};
use datafusion::physical_expr::aggregate::AggregateFunctionExpr;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::ExecutionPlan;
use datafusion_distributed::{BroadcastExec, DistributedLeafExec, NetworkBoundaryExt};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use uuid::Uuid;

/// A stage of a plan. Those that it reads come before it.
struct Stage {
    number: usize,
    /// Identifies its rows, if another run would return the same.
    key: Option<String>,
    /// Whether another run surely returns the same rows. A stage with a key can return others if
    /// it stops at a limit.
    is_fixed: bool,
    /// Keys of its tasks, if their results are worth a file.
    tasks: Option<Vec<String>>,
    /// Identifies its steps without the splits, and the splits of each task, if it can aggregate
    /// each split apart from the others.
    parts: Option<(String, Vec<Vec<String>>)>,
    /// Indexes of the stages that it reads.
    inputs: Vec<usize>,
}

/// Makes stages of a distributed plan keep their results, or read those that are kept if `reuse`.
pub async fn materialize_stages(
    plan: Arc<dyn ExecutionPlan>,
    store: &Arc<StageStore>,
    reuse: bool,
) -> Result<Arc<dyn ExecutionPlan>, CubeError> {
    let mut stages = Vec::new();
    find_stages(&plan, &mut stages, &mut JoinFilters::default())?;
    let keys = stages.iter().filter(|_| reuse);
    let keys = keys.filter_map(|stage| stage.tasks.clone());
    let kept = store.find(keys.flatten().collect()).await?;
    let mut tasks = choose_tasks(&stages, &kept);
    if reuse {
        let splits = splits_to_read(&stages, &tasks);
        let parts = store.find_parts(splits).await?;
        choose_parts(&stages, &mut tasks, &parts);
    }
    let plan = plan.transform_up(|plan| {
        let Some(boundary) = plan.as_network_boundary() else {
            return Ok(Transformed::no(plan));
        };
        let stage = boundary.input_stage();
        let Some((tasks, input)) = tasks.remove(&stage.num()).zip(stage.local_plan().cloned())
        else {
            return Ok(Transformed::no(plan));
        };
        let input = materialize(input, tasks, store)?;
        Ok(Transformed::yes(plan.with_new_children(vec![input])?))
    });
    Ok(plan.data()?)
}

/// The steps of a stage without the last one, which divides the rows between the tasks of the next
/// stage. It runs again, so another query can divide the same rows in another way.
fn without_exchange(plan: &Arc<dyn ExecutionPlan>) -> Option<&Arc<dyn ExecutionPlan>> {
    if plan.is::<RepartitionExec>() || plan.is::<BroadcastExec>() {
        plan.children().into_iter().next()
    } else {
        None
    }
}

fn materialize(
    plan: Arc<dyn ExecutionPlan>,
    tasks: Vec<StageTask>,
    store: &Arc<StageStore>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let input = without_exchange(&plan).unwrap_or(&plan).clone();
    let is_kept = tasks.iter().all(|task| task.kept.is_some());
    let mut materialized = MaterializeExec::new(input, tasks, Some(store.clone()));
    if is_kept {
        // The stages below don't have to run either.
        materialized = materialized.without_input();
    }
    let materialized = Arc::new(materialized);
    match without_exchange(&plan) {
        Some(_) => plan.with_new_children(vec![materialized]),
        None => Ok(materialized),
    }
}

/// Filters that joins set for scans in the stages below them.
#[derive(Default)]
struct JoinFilters {
    joins: HashMap<u64, Arc<dyn ExecutionPlan>>,
    keys: HashMap<u64, Option<String>>,
}

impl JoinFilters {
    fn add(&mut self, plan: &Arc<dyn ExecutionPlan>) {
        let join = plan.downcast_ref::<HashJoinExec>();
        let filter = join.and_then(|join| join.dynamic_filter_expr());
        if let Some(id) = filter.and_then(|filter| filter.expression_id()) {
            self.joins.insert(id, plan.clone());
        }
    }

    /// Identifies the values of a filter: the keys that the build side of its join has. The
    /// stages of the build side come before those that use the filter. `None` if another run may
    /// have other keys.
    fn key(&mut self, id: u64, stages: &[Stage]) -> Result<Option<String>> {
        if let Some(key) = self.keys.get(&id) {
            return Ok(key.clone());
        }
        let key = self.compute_key(id, stages)?;
        self.keys.insert(id, key.clone());
        Ok(key)
    }

    fn compute_key(&mut self, id: u64, stages: &[Stage]) -> Result<Option<String>> {
        let Some(plan) = self.joins.get(&id).cloned() else {
            return Ok(None);
        };
        let Some(join) = plan.downcast_ref::<HashJoinExec>() else {
            return Ok(None);
        };
        // Filters of the build side are set by joins further up, so this comes to an end.
        let Some(steps) = Steps::of(join.left())? else {
            return Ok(None);
        };
        let Some(steps) = steps.with_filters(|id| self.key(id, stages))? else {
            return Ok(None);
        };
        // The results that a filter leaves don't fit to other keys, and nothing tells later
        // whether the keys were the same.
        if !has_same_rows(join.left())? {
            return Ok(None);
        }
        let mut inputs = Some(Vec::new());
        join.left().apply(|plan| {
            let Some(boundary) = plan.as_network_boundary() else {
                return Ok(TreeNodeRecursion::Continue);
            };
            let number = boundary.input_stage().num();
            let stage = stages.iter().find(|stage| stage.number == number);
            let stage = stage.filter(|stage| stage.is_fixed);
            match (stage.and_then(|stage| stage.key.clone()), &mut inputs) {
                (Some(key), Some(inputs)) => inputs.push(key),
                _ => inputs = None,
            }
            Ok(TreeNodeRecursion::Jump)
        })?;
        let Some(inputs) = inputs else {
            return Ok(None);
        };
        let keys = join
            .on()
            .iter()
            .map(|(build, probe)| format!("{} = {}", build, probe));
        let mut parts = vec![steps.whole_key(&inputs)?];
        // Filters of NOT IN keep the NULLs of the probe side.
        parts.push(format!("{:?} {}", join.null_equality(), join.null_aware));
        parts.extend(keys);
        Ok(Some(hash(&parts)))
    }
}

/// Adds the stages that a plan reads, and returns their indexes.
fn find_stages(
    plan: &Arc<dyn ExecutionPlan>,
    stages: &mut Vec<Stage>,
    filters: &mut JoinFilters,
) -> Result<Vec<usize>> {
    let mut found = Vec::new();
    plan.apply(|plan| {
        filters.add(plan);
        let Some(boundary) = plan.as_network_boundary() else {
            return Ok(TreeNodeRecursion::Continue);
        };
        let stage = boundary.input_stage();
        let plan = stage.local_plan().ok_or_else(|| {
            DataFusionError::Internal("A stage was sent before it was planned".to_string())
        })?;
        let inputs = find_stages(plan, stages, filters)?;
        let stage = describe(
            stage.num(),
            plan,
            stage.task_count(),
            inputs,
            stages,
            filters,
        )?;
        found.push(stages.len());
        stages.push(stage);
        Ok(TreeNodeRecursion::Jump)
    })?;
    Ok(found)
}

fn describe(
    number: usize,
    plan: &Arc<dyn ExecutionPlan>,
    task_count: usize,
    inputs: Vec<usize>,
    stages: &[Stage],
    filters: &mut JoinFilters,
) -> Result<Stage> {
    let mut stage = Stage {
        number,
        key: None,
        is_fixed: false,
        tasks: None,
        parts: None,
        inputs,
    };
    let keys = stage.inputs.iter().map(|input| stages[*input].key.clone());
    let Some(keys) = keys.collect::<Option<Vec<_>>>() else {
        return Ok(stage);
    };
    let input = without_exchange(plan).unwrap_or(plan);
    let mut steps_of = |plan| match Steps::of(plan)? {
        Some(steps) => steps.with_filters(|id| filters.key(id, stages)),
        None => Ok(None),
    };
    let (Some(all), Some(steps)) = (steps_of(plan)?, steps_of(input)?) else {
        return Ok(stage);
    };
    let partitions = input.properties().partitioning.partition_count();
    let tasks = (0..task_count).map(|task| {
        let key = steps.key(task, task_count, &keys)?;
        Ok(key.map(|key| hash(&[key, partitions.to_string()])))
    });
    let Some(tasks) = tasks.collect::<Result<Option<Vec<_>>>>()? else {
        return Ok(stage);
    };
    stage.key = Some(hash(&[all.steps_key(), tasks.concat()]));
    let mut inputs = stage.inputs.iter().map(|input| &stages[*input]);
    stage.is_fixed = inputs.all(|input| input.is_fixed) && has_same_rows(plan)?;
    if is_worth_keeping(input)? {
        stage.tasks = Some(tasks);
        if is_divisible(input) {
            stage.parts = steps.parts()?;
        }
    }
    Ok(stage)
}

/// Whether steps return the same rows in each run if they read the same. Rows come in any order, so
/// steps that depend on it may not.
fn has_same_rows(plan: &Arc<dyn ExecutionPlan>) -> Result<bool> {
    let mut is_same = true;
    plan.apply(|plan| {
        if plan.is_network_boundary() {
            return Ok(TreeNodeRecursion::Jump);
        }
        let plan = match plan.downcast_ref::<DistributedLeafExec>() {
            Some(leaf) => leaf.original(),
            None => plan,
        };
        let is_known = match plan.downcast_ref::<AggregateExec>() {
            Some(aggregate) => {
                let mut functions = aggregate.aggr_expr().iter();
                aggregate.limit_options().is_none()
                    && functions.all(|function| is_same_in_any_order(function))
            }
            None => {
                plan.is::<FilterExec>()
                    || plan.is::<ProjectionExec>()
                    || plan.is::<CooperativeExec>()
                    || plan.is::<RepartitionExec>()
                    || plan.is::<BroadcastExec>()
                    || plan.is::<CoalescePartitionsExec>()
                    || plan.is::<UnionExec>()
                    || plan.is::<SortExec>()
                    || plan.is::<SortPreservingMergeExec>()
                    || plan.is::<HashJoinExec>()
                    || plan.is::<SpillingJoinExec>()
                    || plan.is::<SpillingAggregateExec>()
                    || plan.is::<BroadcastJoinExec>()
                    || plan.is::<SpillingSortExec>()
                    || iceberg_scan(plan.as_ref()).is_some()
            }
        };
        is_same &= is_known && plan.fetch().is_none();
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(is_same)
}

/// Sums of floats depend on the order in the last digits.
fn is_same_in_any_order(function: &AggregateFunctionExpr) -> bool {
    match function.fun().name() {
        "count" | "min" | "max" => true,
        "sum" | "avg" => !function.field().data_type().is_floating(),
        _ => false,
    }
}

/// Whether a stage does more than to read files, which is as fast as reading its result. One that
/// stops at a limit does too, because it can read other rows in the next run.
fn is_worth_keeping(plan: &Arc<dyn ExecutionPlan>) -> Result<bool> {
    let mut is_simple = true;
    plan.apply(|plan| {
        if plan.is_network_boundary() {
            return Ok(TreeNodeRecursion::Jump);
        }
        if let Some(leaf) = plan.downcast_ref::<DistributedLeafExec>() {
            is_simple &= leaf.original().fetch().is_none();
            return Ok(TreeNodeRecursion::Continue);
        }
        is_simple &= plan.fetch().is_none();
        is_simple &= plan.is::<FilterExec>()
            || plan.is::<ProjectionExec>()
            || plan.is::<CooperativeExec>()
            || plan.is::<RepartitionExec>()
            || plan.is::<CoalescePartitionsExec>()
            || plan.is::<UnionExec>()
            || iceberg_scan(plan.as_ref()).is_some();
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(!is_simple)
}

/// Decides which kept results to use. Those of tasks that read different runs of the same stage
/// don't fit together, so a stage uses either results from the same runs, or those from the runs
/// that this query reads.
fn choose_tasks(
    stages: &[Stage],
    kept: &HashMap<String, IcebergStage>,
) -> HashMap<usize, Vec<StageTask>> {
    let mut runs: Vec<String> = Vec::with_capacity(stages.len());
    let mut chosen = HashMap::new();
    for stage in stages {
        let inputs = stage.inputs.iter().map(|input| &runs[*input]);
        let inputs = match inputs.collect::<Vec<_>>() {
            inputs if inputs.is_empty() => String::new(),
            inputs => hash(&inputs),
        };
        let (Some(key), Some(keys)) = (&stage.key, &stage.tasks) else {
            runs.push(match &stage.key {
                Some(key) => hash(&[key, &inputs]),
                None => Uuid::new_v4().to_string(),
            });
            continue;
        };
        let found = keys.iter().map(|key| kept.get(key)).collect::<Vec<_>>();
        let first = found.iter().flatten().next().map(|stage| stage.inputs());
        let is_whole = found
            .iter()
            .all(|stage| stage.is_some_and(|stage| Some(stage.inputs()) == first));
        let inputs = match first {
            Some(first) if is_whole => first.clone(),
            _ => inputs,
        };
        let is_wanted = found.iter().any(Option::is_some);
        let tasks = keys.iter().zip(found).map(|(key, found)| {
            let found = found.filter(|stage| *stage.inputs() == inputs);
            StageTask {
                key: key.clone(),
                run_id: found.map_or_else(|| Uuid::new_v4().to_string(), |s| s.run_id().clone()),
                inputs: inputs.clone(),
                kept: found.map(|stage| stage.file_size()),
                is_wanted,
                parts: stage.parts.as_ref().map(|(steps, _)| TaskParts {
                    steps: steps.clone(),
                    kept: Vec::new(),
                }),
            }
        });
        let tasks = tasks.collect::<Vec<_>>();
        let mut parts = vec![key];
        parts.extend(tasks.iter().map(|task| &task.run_id));
        runs.push(hash(&parts));
        chosen.insert(stage.number, tasks);
    }
    chosen
}

/// Splits that tasks would have to read, by the steps that read them.
fn splits_to_read(
    stages: &[Stage],
    tasks: &HashMap<usize, Vec<StageTask>>,
) -> HashMap<String, HashSet<String>> {
    let mut to_read = HashMap::<_, HashSet<_>>::new();
    for stage in stages {
        let (Some((steps, splits)), Some(tasks)) = (&stage.parts, tasks.get(&stage.number)) else {
            continue;
        };
        for (task, splits) in tasks.iter().zip(splits) {
            if task.kept.is_none() {
                let all = to_read.entry(steps.clone()).or_default();
                all.extend(splits.iter().cloned());
            }
        }
    }
    to_read
}

/// Tells tasks which of their splits are in the `found` results. The first ones are preferred.
fn choose_parts(
    stages: &[Stage],
    tasks: &mut HashMap<usize, Vec<StageTask>>,
    found: &[IcebergStage],
) {
    let mut files = HashMap::new();
    for (index, stage) in found.iter().enumerate() {
        for split in stage.parts() {
            files
                .entry((stage.steps().as_ref(), split))
                .or_insert(index);
        }
    }
    for stage in stages {
        let tasks = tasks.get_mut(&stage.number).into_iter().flatten();
        let Some((steps, splits)) = &stage.parts else {
            continue;
        };
        for (task, splits) in tasks.zip(splits) {
            let Some(parts) = task.parts.as_mut().filter(|_| task.kept.is_none()) else {
                continue;
            };
            let mut kept = BTreeMap::<_, Vec<_>>::new();
            for split in splits {
                if let Some(index) = files.get(&(Some(steps), split)) {
                    kept.entry(*index).or_default().push(split.clone());
                }
            }
            let kept = kept.into_iter().map(|(index, splits)| KeptParts {
                file: KeptFile::of(&found[index]),
                splits,
            });
            parts.kept = kept.collect();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Two scans that aggregate, and a join of them in two tasks.
    fn stages() -> Vec<Stage> {
        let stage = |number: usize, inputs: Vec<usize>| Stage {
            number,
            key: Some(number.to_string()),
            is_fixed: true,
            tasks: Some([0, 1].map(|task| format!("{}.{}", number, task)).to_vec()),
            parts: None,
            inputs,
        };
        vec![stage(1, vec![]), stage(2, vec![]), stage(3, vec![0, 1])]
    }

    fn keep(tasks: &HashMap<usize, Vec<StageTask>>) -> HashMap<String, IcebergStage> {
        let tasks = tasks.values().flatten().map(|task| {
            let (run_id, inputs) = (task.run_id.clone(), task.inputs.clone());
            let stage = IcebergStage::new(task.key.clone(), run_id, inputs, 1);
            (task.key.clone(), stage)
        });
        tasks.collect()
    }

    fn kept(tasks: &HashMap<usize, Vec<StageTask>>) -> Vec<&str> {
        let tasks = tasks.values().flatten().filter(|t| t.kept.is_some());
        let mut kept = tasks.map(|t| t.key.as_str()).collect::<Vec<_>>();
        kept.sort();
        kept
    }

    #[test]
    fn results_of_the_same_runs_are_used() {
        let stages = stages();
        let first = choose_tasks(&stages, &HashMap::new());
        assert!(kept(&first).is_empty());
        let all = keep(&first);
        assert_eq!(
            choose_tasks(&stages, &all).get(&3).map(|t| t.len()),
            Some(2)
        );
        assert_eq!(
            kept(&choose_tasks(&stages, &all)),
            ["1.0", "1.1", "2.0", "2.1", "3.0", "3.1"]
        );

        // The rest of the join can still read what the first part has read.
        let without = |keys: &[&str]| {
            let mut some = all.clone();
            some.retain(|key, _| !keys.contains(&key.as_str()));
            some
        };
        let tasks = choose_tasks(&stages, &without(&["3.1"]));
        assert_eq!(kept(&tasks), ["1.0", "1.1", "2.0", "2.1", "3.0"]);
        // All of the join is there, whatever it has read.
        let tasks = choose_tasks(&stages, &without(&["1.0", "2.0", "2.1"]));
        assert_eq!(kept(&tasks), ["1.1", "3.0", "3.1"]);
        // The slow part of the join was kept without what it has read, which doesn't fit. All of
        // the join is kept next time.
        let tasks = choose_tasks(&stages, &without(&["1.0", "1.1", "2.0", "2.1", "3.1"]));
        assert!(kept(&tasks).is_empty());
        let is_wanted = |stage: usize| tasks[&stage].iter().all(|task| task.is_wanted);
        assert_eq!([1, 2, 3].map(is_wanted), [false, false, true]);
        let join = tasks.into_iter().filter(|(stage, _)| *stage == 3).collect();
        assert_eq!(kept(&choose_tasks(&stages, &keep(&join))), ["3.0", "3.1"]);
        // A part of a stage below runs again, so the rest of the join would not fit.
        let tasks = choose_tasks(&stages, &without(&["1.0", "3.1"]));
        assert_eq!(kept(&tasks), ["1.1", "2.0", "2.1"]);
    }

    #[test]
    fn tasks_use_the_parts_that_are_kept() {
        let strings = |all: &[&str]| all.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        let mut stages = stages();
        let splits = vec![strings(&["a", "b", "c"]), strings(&["d"])];
        stages[0].parts = Some(("s".to_string(), splits));
        let mut all = keep(&choose_tasks(&stages, &HashMap::new()));
        all.retain(|key, _| key == "1.1");
        let mut tasks = choose_tasks(&stages, &all);
        let to_read = splits_to_read(&stages, &tasks);
        let missing = strings(&["a", "b", "c"]).into_iter().collect();
        assert_eq!(to_read, HashMap::from([("s".to_string(), missing)]));

        let stage = |run_id: &str, steps: &str, splits: &[&str]| {
            IcebergStage::new(run_id.to_string(), run_id.to_string(), String::new(), 1)
                .with_parts(steps.to_string(), strings(splits))
        };
        let found = [
            stage("other", "t", &["a", "b", "c", "d"]),
            stage("new", "s", &["b", "d", "x"]),
            stage("old", "s", &["a", "b"]),
        ];
        choose_parts(&stages, &mut tasks, &found);
        let [first, second] = tasks[&1].as_slice() else {
            panic!("Expected two tasks")
        };
        let kept = first.parts.as_ref().unwrap().kept.iter();
        let kept = kept.map(|k| (k.file.run_id.as_str(), k.splits.join(" ")));
        let expected = [("new", "b".to_string()), ("old", "a".to_string())];
        assert_eq!(kept.collect::<Vec<_>>(), expected);
        assert!(second.parts.as_ref().unwrap().kept.is_empty());
    }

    #[test]
    fn stages_without_a_key_run_again() {
        let mut stages = stages();
        let all = keep(&choose_tasks(&stages, &HashMap::new()));
        stages[0].key = None;
        stages[0].tasks = None;
        stages[2].key = None;
        stages[2].tasks = None;
        assert_eq!(kept(&choose_tasks(&stages, &all)), ["2.0", "2.1"]);
    }
}
