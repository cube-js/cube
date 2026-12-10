use super::CompiledPreAggregation;
use crate::planner::{MemberId, MemberSymbol};
use cubenativeutils::CubeError;
use std::collections::HashSet;
use std::rc::Rc;

pub struct MeasureMatcher {
    only_additive: bool,
    external: bool,
    pre_aggregation_measures: HashSet<MemberId>,
    matched_measures: HashSet<MemberId>,
}

impl MeasureMatcher {
    pub fn new(pre_aggregation: &CompiledPreAggregation, only_additive: bool) -> Self {
        let pre_aggregation_measures = pre_aggregation
            .measures
            .iter()
            .map(|m| m.peel_refs().id().clone())
            .collect();
        Self {
            only_additive,
            external: pre_aggregation.external == Some(true),
            pre_aggregation_measures,
            matched_measures: HashSet::new(),
        }
    }

    pub fn matched_measures(&self) -> &HashSet<MemberId> {
        &self.matched_measures
    }

    pub fn try_match(&mut self, symbol: &Rc<MemberSymbol>) -> Result<bool, CubeError> {
        match symbol.as_ref() {
            MemberSymbol::Measure(measure) => {
                // Cumulative measures (rolling windows) require time series joins
                // that can't be satisfied by a pre-aggregation directly —
                // only their base (leaf) measures inside the subquery can match
                if measure.is_cumulative() {
                    return Ok(false);
                }
                if self.pre_aggregation_measures.contains(measure.id())
                    && (!self.only_additive || measure.is_additive())
                {
                    self.matched_measures.insert(measure.id().clone());
                    return Ok(true);
                }
                // A reference not stored under its own name is the member it
                // names, multi-stage or not.
                if let Some(target) = measure.reference_member() {
                    return self.try_match(&target);
                }
                // Multi-stage measures carry their own aggregate semantics
                // (time_shift, reduce_by, add_group_by, rolling window) that
                // recursing into base dependencies silently discards. If the
                // pre-agg doesn't materialize the multi-stage measure itself,
                // the match only holds inside an already-rewritten leaf subquery.
                if measure.is_multi_stage() {
                    return Ok(false);
                }
            }
            // The SQL API pushes a measure down to Cube Store as `${cube.measure}`, which is
            // the measure itself. It reads external rollups only, so others stay unmatched,
            // as does any other expression over measures.
            MemberSymbol::MemberExpression(expression) => {
                return match expression.reference_member() {
                    Some(target) if self.external && target.is_measure() => self.try_match(&target),
                    _ => Ok(false),
                };
            }
            MemberSymbol::Ref(ref_symbol) => {
                return match ref_symbol.target_member() {
                    Some(target) if symbol.is_measure() => self.try_match(target),
                    _ => Ok(false),
                };
            }
            MemberSymbol::Dimension(_)
            | MemberSymbol::TimeDimension(_)
            | MemberSymbol::SharedDimension(_) => return Ok(false),
        }

        if symbol.get_dependencies().is_empty() {
            return Ok(false);
        }

        for dep in symbol.get_dependencies() {
            if !self.try_match(&dep)? {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logical_plan::optimizers::pre_aggregation::{
        PreAggregationFullName, PreAggregationsCompiler,
    };
    use crate::planner::CubeId;
    use crate::test_fixtures::cube_bridge::MockSchema;
    use crate::test_fixtures::test_utils::member_id;
    use crate::test_fixtures::test_utils::TestContext;

    fn create_test_context() -> TestContext {
        let schema = MockSchema::from_yaml_file("common/pre_aggregation_matching_test.yaml");
        TestContext::new(schema).unwrap()
    }

    fn compile_pre_agg(ctx: &TestContext, pre_agg_name: &str) -> Rc<CompiledPreAggregation> {
        let cube_names = vec![CubeId::cube("orders")];
        let mut compiler =
            PreAggregationsCompiler::try_new(ctx.query_tools().clone(), &cube_names).unwrap();
        let name = PreAggregationFullName::new("orders".to_string(), pre_agg_name.to_string());
        compiler.compile_pre_aggregation(&name).unwrap()
    }

    #[test]
    fn test_measure_matching() {
        let ctx = create_test_context();
        let pre_agg = compile_pre_agg(&ctx, "all_base_measures_rollup");
        let mut matcher = MeasureMatcher::new(&pre_agg, false);

        assert!(matcher
            .try_match(&ctx.create_measure("orders.count").unwrap())
            .unwrap());
        assert!(matcher
            .try_match(&ctx.create_measure("orders.total_amount").unwrap())
            .unwrap());
        assert!(matcher
            .try_match(&ctx.create_measure("orders.min_amount").unwrap())
            .unwrap());
        assert!(matcher
            .try_match(&ctx.create_measure("orders.avg_amount").unwrap())
            .unwrap());
        assert!(matcher
            .try_match(&ctx.create_measure("orders.unique_status_count").unwrap())
            .unwrap());
        assert!(matcher
            .try_match(&ctx.create_measure("orders.amount_per_count").unwrap())
            .unwrap());
        assert!(matcher
            .try_match(&ctx.create_measure("orders.multi_level_measure").unwrap())
            .unwrap());
    }

    #[test]
    fn test_measure_matching_only_additive() {
        let ctx = create_test_context();
        let pre_agg = compile_pre_agg(&ctx, "all_base_measures_rollup");
        let mut matcher = MeasureMatcher::new(&pre_agg, true);

        assert!(matcher
            .try_match(&ctx.create_measure("orders.count").unwrap())
            .unwrap());
        assert!(matcher
            .try_match(&ctx.create_measure("orders.total_amount").unwrap())
            .unwrap());
        assert!(matcher
            .try_match(&ctx.create_measure("orders.min_amount").unwrap())
            .unwrap());
        assert!(!matcher
            .try_match(&ctx.create_measure("orders.avg_amount").unwrap())
            .unwrap());
        assert!(!matcher
            .try_match(&ctx.create_measure("orders.unique_status_count").unwrap())
            .unwrap());
        assert!(matcher
            .try_match(&ctx.create_measure("orders.amount_per_count").unwrap())
            .unwrap());
        assert!(matcher
            .try_match(&ctx.create_measure("orders.multi_level_measure").unwrap())
            .unwrap());
    }

    #[test]
    fn test_calculated_measure_in_pre_agg_not_additive() {
        let ctx = create_test_context();
        let pre_agg = compile_pre_agg(&ctx, "calculated_measure_rollup");

        let mut matcher = MeasureMatcher::new(&pre_agg, false);
        assert!(matcher
            .try_match(&ctx.create_measure("orders.multi_level_measure").unwrap())
            .unwrap());

        let mut additive_matcher = MeasureMatcher::new(&pre_agg, true);
        assert!(!additive_matcher
            .try_match(&ctx.create_measure("orders.multi_level_measure").unwrap())
            .unwrap());
    }

    #[test]
    fn test_mixed_measure_rollup() {
        let ctx = create_test_context();
        let pre_agg = compile_pre_agg(&ctx, "mixed_measure_rollup");

        let mut matcher = MeasureMatcher::new(&pre_agg, false);
        assert!(matcher
            .try_match(&ctx.create_measure("orders.amount_per_count").unwrap())
            .unwrap());
        assert!(matcher
            .try_match(&ctx.create_measure("orders.max_amount").unwrap())
            .unwrap());
        assert!(matcher
            .try_match(&ctx.create_measure("orders.multi_level_measure").unwrap())
            .unwrap());

        let mut additive_matcher = MeasureMatcher::new(&pre_agg, true);
        assert!(!additive_matcher
            .try_match(&ctx.create_measure("orders.amount_per_count").unwrap())
            .unwrap());
        assert!(additive_matcher
            .try_match(&ctx.create_measure("orders.max_amount").unwrap())
            .unwrap());
        assert!(!additive_matcher
            .try_match(&ctx.create_measure("orders.multi_level_measure").unwrap())
            .unwrap());
    }

    #[test]
    fn test_reference_stored_under_its_own_name() {
        let ctx = create_test_context();
        let pre_agg = compile_pre_agg(&ctx, "alias_only_rollup");
        let alias = ctx.create_measure("orders.total_amount_alias").unwrap();
        assert!(alias.as_measure().unwrap().is_reference());

        let mut matcher = MeasureMatcher::new(&pre_agg, false);
        assert!(matcher.try_match(&alias).unwrap());
        assert!(matcher
            .matched_measures()
            .contains(&member_id("orders.total_amount_alias")));

        // Rolled up, the alias resolves to a measure the rollup does not store.
        let mut additive_matcher = MeasureMatcher::new(&pre_agg, true);
        assert!(!additive_matcher.try_match(&alias).unwrap());
    }

    #[test]
    fn test_matched_measures_full_match() {
        let ctx = create_test_context();
        let pre_agg = compile_pre_agg(&ctx, "base_and_calculated_measure_rollup");

        // Full match (not only_additive) — calculated measure consumed directly
        let mut matcher = MeasureMatcher::new(&pre_agg, false);
        assert!(matcher
            .try_match(&ctx.create_measure("orders.amount_per_count").unwrap())
            .unwrap());
        assert!(matcher
            .matched_measures()
            .contains(&member_id("orders.amount_per_count")));
        assert!(!matcher
            .matched_measures()
            .contains(&member_id("orders.count")));
        assert!(!matcher
            .matched_measures()
            .contains(&member_id("orders.total_amount")));
    }

    #[test]
    fn test_matched_measures_partial_match() {
        let ctx = create_test_context();
        let pre_agg = compile_pre_agg(&ctx, "base_and_calculated_measure_rollup");

        // Partial match (only_additive) — calculated measure decomposed to base deps
        let mut matcher = MeasureMatcher::new(&pre_agg, true);
        assert!(matcher
            .try_match(&ctx.create_measure("orders.amount_per_count").unwrap())
            .unwrap());
        assert!(!matcher
            .matched_measures()
            .contains(&member_id("orders.amount_per_count")));
        assert!(matcher
            .matched_measures()
            .contains(&member_id("orders.count")));
        assert!(matcher
            .matched_measures()
            .contains(&member_id("orders.total_amount")));
    }
}
