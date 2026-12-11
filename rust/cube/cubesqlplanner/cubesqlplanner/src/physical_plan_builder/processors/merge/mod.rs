mod full_join_merge_strategy;
mod inner_join_merge_strategy;
mod keys_merge_strategy;
mod union_merge_strategy;

use super::super::{LogicalNodeProcessor, ProcessableNode, PushDownBuilderContext};
use crate::logical_plan::{Merge, SubqueryRef};
use crate::physical_plan::sql_nodes::SqlNodesFactory;
use crate::physical_plan::{
    Expr, From, FromSource, JoinBuilder, JoinCondition, QualifiedColumnName,
    ReferenceSubstitutions, ReferencesBuilder, Select, SelectBuilder, SingleAliasedSource,
};
use crate::physical_plan_builder::PhysicalPlanBuilder;
use crate::planner::symbols::transforms;
use crate::planner::MemberSymbol;
use cubenativeutils::CubeError;
use full_join_merge_strategy::FullJoinMergeStrategy;
use inner_join_merge_strategy::InnerJoinMergeStrategy;
use keys_merge_strategy::KeysMergeStrategy;
use std::rc::Rc;
use union_merge_strategy::UnionMergeStrategy;

trait MergeStrategy {
    fn process(
        &self,
        merge: &Merge,
        context: &PushDownBuilderContext,
    ) -> Result<Rc<From>, CubeError>;
}

pub struct MergeProcessor<'a> {
    builder: &'a PhysicalPlanBuilder,
}

impl<'a> LogicalNodeProcessor<'a, Merge> for MergeProcessor<'a> {
    type PhysycalNode = Rc<From>;
    fn new(builder: &'a PhysicalPlanBuilder) -> Self {
        Self { builder }
    }

    fn process(
        &self,
        merge: &Merge,
        context: &PushDownBuilderContext,
    ) -> Result<Self::PhysycalNode, CubeError> {
        let (full, partial): (Vec<_>, Vec<_>) =
            merge.subqueries().iter().cloned().partition(|leg| {
                merge
                    .schema()
                    .all_dimensions()
                    .all(|dimension| leg.schema().has_dimension(dimension))
            });
        if partial.is_empty() {
            return self.merge_full_legs(merge, context);
        }
        let full = Merge::builder()
            .subqueries(full)
            .schema(merge.schema().clone())
            .build();
        let merged = self.merge_full_legs(&full, context)?;
        self.broadcast_partial_legs(merged, merge, &partial, context)
    }
}

impl MergeProcessor<'_> {
    fn leg_select(
        &self,
        leg: &SubqueryRef,
        context: &PushDownBuilderContext,
    ) -> Result<Rc<Select>, CubeError> {
        let source = SingleAliasedSource::new_from_table_reference(
            leg.name().clone(),
            context.get_cte_schema(leg)?,
            None,
        );
        Ok(Rc::new(
            SelectBuilder::new(From::new(FromSource::Single(source)))
                .build(self.builder.query_tools().clone(), SqlNodesFactory::new()),
        ))
    }

    // A leg without some of the merge's dimensions isn't grouped by them: its
    // values repeat across the groups of the legs that are.
    fn broadcast_partial_legs(
        &self,
        merged: Rc<From>,
        merge: &Merge,
        partial: &[Rc<SubqueryRef>],
        context: &PushDownBuilderContext,
    ) -> Result<Rc<From>, CubeError> {
        let dimensions = merge.schema().all_dimensions().cloned().collect::<Vec<_>>();
        let full_measures = merge
            .subqueries()
            .iter()
            .filter(|leg| partial.iter().all(|p| p.id() != leg.id()))
            .flat_map(|leg| leg.schema().measures.clone())
            .collect::<Vec<_>>();
        let merged_alias = "q_m".to_string();
        let merged_select = self.select_members(merged, &dimensions, &full_measures, None)?;
        let mut join_builder =
            JoinBuilder::new_from_subselect(merged_select.clone(), merged_alias.clone());
        for (i, leg) in partial.iter().enumerate() {
            let leg_alias = format!("q_b{i}");
            let leg_select = self.leg_select(leg, context)?;
            let conditions = merge
                .schema()
                .all_dimensions()
                .filter(|dimension| leg.schema().has_dimension(dimension))
                .map(|dimension| {
                    let column = |select: &Rc<Select>, alias: &String| {
                        Expr::Reference(QualifiedColumnName::new(
                            Some(alias.clone()),
                            select.schema().resolve_member_alias(dimension),
                        ))
                    };
                    vec![(
                        column(&merged_select, &merged_alias),
                        column(&leg_select, &leg_alias),
                    )]
                })
                .collect();
            join_builder.left_join_subselect(
                leg_select,
                leg_alias,
                JoinCondition::new_dimension_join(conditions, true),
            );
        }
        let from = From::new_from_join(join_builder.build());
        let measures = full_measures
            .into_iter()
            .chain(partial.iter().flat_map(|leg| leg.schema().measures.clone()))
            .collect::<Vec<_>>();
        let select = self.select_members(from, &dimensions, &measures, Some(merged_alias))?;
        Ok(From::new_from_subselect(select, "fk_aggregate".to_string()))
    }

    // Dimensions read from `dimensions_source` when given, else as the merge
    // strategies expose them.
    fn select_members(
        &self,
        from: Rc<From>,
        dimensions: &[Rc<MemberSymbol>],
        measures: &[Rc<MemberSymbol>],
        dimensions_source: Option<String>,
    ) -> Result<Rc<Select>, CubeError> {
        let references_builder = ReferencesBuilder::new(from.clone());
        let mut substitutions = ReferenceSubstitutions::new();
        for dimension in dimensions {
            if dimensions_source.is_some() {
                references_builder.collect_substitutions_for_member(
                    dimension.clone(),
                    &dimensions_source,
                    &mut substitutions,
                )?;
            } else {
                self.builder.collect_query_dimension_substitution(
                    dimension,
                    &references_builder,
                    &from,
                    &mut substitutions,
                )?;
            }
        }
        for measure in measures {
            references_builder.collect_substitutions_for_member(
                measure.clone(),
                &None,
                &mut substitutions,
            )?;
        }
        let mut select_builder =
            SelectBuilder::new(from.substitute_join_conditions(&substitutions)?);
        for dimension in dimensions {
            let dimension = transforms::substitute_by_name(dimension, &substitutions)?;
            self.builder
                .project_query_dimension(&dimension, &mut select_builder)?;
        }
        for measure in measures {
            let measure = transforms::substitute_by_name(measure, &substitutions)?;
            select_builder.add_projection_member(&measure, None);
        }
        Ok(Rc::new(select_builder.build(
            self.builder.query_tools().clone(),
            SqlNodesFactory::new(),
        )))
    }

    fn merge_full_legs(
        &self,
        merge: &Merge,
        context: &PushDownBuilderContext,
    ) -> Result<Rc<From>, CubeError> {
        if merge.is_empty() {
            return Ok(From::new_empty());
        }
        if let [sole] = merge.subqueries().as_slice() {
            return Ok(From::new_from_subselect(
                self.leg_select(sole, context)?,
                "fk_aggregate".to_string(),
            ));
        }
        let strategy: Rc<dyn MergeStrategy> = if !merge.schema().has_dimensions() {
            InnerJoinMergeStrategy::new(self.builder)
        } else if self.builder.supports_union_full_key_aggregate() && merge.subqueries().len() > 1 {
            UnionMergeStrategy::new(self.builder)
        } else if self.builder.templates().supports_full_join() {
            FullJoinMergeStrategy::new(self.builder)
        } else {
            KeysMergeStrategy::new(self.builder)
        };
        strategy.process(merge, context)
    }
}

impl ProcessableNode for Merge {
    type ProcessorType<'a> = MergeProcessor<'a>;
}
