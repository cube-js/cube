use super::super::{LogicalNodeProcessor, ProcessableNode, PushDownBuilderContext};
use crate::logical_plan::transforms as logical_transforms;
use crate::logical_plan::AggregateMultipliedSubquery;
use crate::physical_plan::VisitorContext;
use crate::physical_plan::{
    measure_over_column, Expr, From, JoinBuilder, JoinCondition, MemberExpression,
    QualifiedColumnName, ReferenceSubstitutions, ReferencesBuilder, Select, SelectBuilder,
};
use crate::physical_plan_builder::PhysicalPlanBuilder;
use crate::planner::planners::common_utils::primary_key_required;
use crate::planner::symbols::transforms;
use crate::planner::{AggregateWrap, MemberSymbol};
use cubenativeutils::CubeError;
use std::collections::HashSet;
use std::rc::Rc;

/// The measure subquery renders measures without their aggregate for the select
/// above to re-apply. A measure carrying none of its own has nothing to
/// re-apply and would come out neither aggregated nor grouped.
///
/// Member expressions are left out on purpose: the SQL API builds them ad-hoc
/// and their aggregation is not described by a measure kind.
fn check_measures_survive_measure_subquery(measures: &[Rc<MemberSymbol>]) -> Result<(), CubeError> {
    for measure in measures.iter() {
        let Ok(symbol) = measure.as_measure() else {
            continue;
        };
        if matches!(symbol.kind().aggregate_wrap(), AggregateWrap::PassThrough) {
            return Err(CubeError::user(format!(
                "{} has no aggregate of its own, so it cannot be re-aggregated over the \
                 deduplicated rows this query needs - a measure of its group reaches another \
                 cube, under a dimension that multiplies its rows. Please drop the multiplying \
                 dimension, request the measures that reach out separately, or move the \
                 aggregation into a measure.",
                measure.full_name()
            )));
        }
    }
    Ok(())
}

pub struct AggregateMultipliedSubqueryProcessor<'a> {
    builder: &'a PhysicalPlanBuilder,
}

impl<'a> LogicalNodeProcessor<'a, AggregateMultipliedSubquery>
    for AggregateMultipliedSubqueryProcessor<'a>
{
    type PhysycalNode = Rc<Select>;
    fn new(builder: &'a PhysicalPlanBuilder) -> Self {
        Self { builder }
    }

    fn process(
        &self,
        aggregate_multiplied_subquery: &AggregateMultipliedSubquery,
        context: &PushDownBuilderContext,
    ) -> Result<Self::PhysycalNode, CubeError> {
        // With no key, the join back would match every row of the cube.
        if aggregate_multiplied_subquery
            .primary_keys_dimensions
            .is_empty()
        {
            return Err(primary_key_required(
                aggregate_multiplied_subquery.pk_cube.cube_id(),
            ));
        }
        // A CTE hoisted out of a multi-stage leaf renders under that
        // leaf's time shifts, as it would have nested.
        let mut context = context.clone();
        if let Some(evaluation_context) = &aggregate_multiplied_subquery.evaluation_context {
            context.apply_evaluation_context(evaluation_context);
        }
        let context = &context;

        let query_tools = self.builder.query_tools();
        let keys_body =
            PhysicalPlanBuilder::inline_query_body(&aggregate_multiplied_subquery.keys, context)?;
        let keys_query = self.builder.process_node(keys_body.as_ref(), context)?;
        // Rows reach the measure cube by the keys alone, never by a cube join.
        let mut context = context.clone();
        context.members_in_join_conditions = Some(Rc::new(HashSet::new()));
        let context = &context;

        let keys_query_alias = "keys".to_string();

        let mut join_builder =
            JoinBuilder::new_from_subselect(keys_query.clone(), keys_query_alias.clone());

        let context_factory = context.make_sql_nodes_factory()?;
        let mut measure_source: Option<Rc<Select>> = None;
        // Everything rendered against the fact source below has to resolve its
        // `FILTER_PARAMS` bindings against the same filters the keys side did,
        // or the two copies of the source stop agreeing.
        let filter_params_filters = keys_body.filter().all_filters();
        let primary_keys_dimensions = &aggregate_multiplied_subquery.primary_keys_dimensions;
        let pk_cube = aggregate_multiplied_subquery.pk_cube.clone();
        let pk_cube_alias =
            pk_cube.default_alias_with_prefix(&Some(format!("{}_key", pk_cube.default_alias())));

        match &aggregate_multiplied_subquery.measure_values {
            None => {
                // Primary keys render against `pk_cube_alias` through their own context,
                // which `Expr::substitute` leaves alone; otherwise the select's substitutions
                // read them from `keys` and the ON clause collapses to `keys.<pk> = keys.<pk>`.
                let mut join_context_factory = context_factory.clone();
                join_context_factory
                    .add_cube_name_reference(pk_cube.cube_id().clone(), pk_cube_alias.clone());
                let join_visitor_context = Rc::new(VisitorContext::new(
                    query_tools.clone(),
                    &join_context_factory,
                    filter_params_filters.clone(),
                ));

                let conditions = primary_keys_dimensions
                    .iter()
                    .map(|dim| -> Result<_, CubeError> {
                        let alias_in_keys_query = keys_query.schema().resolve_member_alias(dim);
                        let keys_query_ref = Expr::Reference(QualifiedColumnName::new(
                            Some(keys_query_alias.clone()),
                            alias_in_keys_query,
                        ));
                        let pk_cube_expr = Expr::new_member_with_context(
                            dim.clone(),
                            join_visitor_context.clone(),
                        );
                        Ok(vec![(keys_query_ref, pk_cube_expr)])
                    })
                    .collect::<Result<Vec<_>, _>>()?;

                join_builder.left_join_cube(
                    pk_cube.clone(),
                    Some(pk_cube_alias.clone()),
                    JoinCondition::new_dimension_join(conditions, false),
                );
                for input in aggregate_multiplied_subquery.dimension_inputs.iter() {
                    self.builder.add_subquery_join(
                        &input.subquery,
                        &input.keys,
                        false,
                        &mut join_builder,
                        context,
                    )?;
                }
            }
            Some(measure_values) => {
                let measure_subquery =
                    PhysicalPlanBuilder::inline_query_body(measure_values, context)?;
                check_measures_survive_measure_subquery(&measure_subquery.schema().measures)?;
                // The measure subquery joins the dimension inputs its measures read.
                if !aggregate_multiplied_subquery.dimension_inputs.is_empty() {
                    return Err(CubeError::internal(
                        "Dimension inputs of a multiplied measure belong to its measure subquery"
                            .to_string(),
                    ));
                }
                let subquery = self
                    .builder
                    .process_node(measure_subquery.as_ref(), context)?;
                let conditions = primary_keys_dimensions
                    .iter()
                    .map(|dim| -> Result<_, CubeError> {
                        let alias_in_keys_query = keys_query.schema().resolve_member_alias(dim);
                        let keys_query_ref = Expr::Reference(QualifiedColumnName::new(
                            Some(keys_query_alias.clone()),
                            alias_in_keys_query,
                        ));
                        let alias_in_measure_subquery = subquery.schema().resolve_member_alias(dim);
                        let measure_subquery_ref = Expr::Reference(QualifiedColumnName::new(
                            Some(pk_cube_alias.clone()),
                            alias_in_measure_subquery,
                        ));
                        Ok(vec![(keys_query_ref, measure_subquery_ref)])
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                measure_source = Some(subquery.clone());

                join_builder.left_join_subselect(
                    subquery,
                    pk_cube_alias.clone(),
                    JoinCondition::new_dimension_join(conditions, false),
                );
            }
        }

        let from = From::new_from_join(join_builder.build());
        let references_builder = ReferencesBuilder::new(from.clone());
        let mut substitutions = ReferenceSubstitutions::new();
        self.builder.collect_dimension_inputs_substitutions(
            aggregate_multiplied_subquery
                .dimension_inputs
                .iter()
                .map(|input| &input.subquery),
            &references_builder,
            &mut substitutions,
        )?;

        let schema = &aggregate_multiplied_subquery.schema;

        for member in schema.all_dimensions() {
            references_builder.collect_substitutions_for_member(
                member.clone(),
                &None,
                &mut substitutions,
            )?;
        }
        let measures = &schema.measures;
        for measure in measures.iter() {
            if let Some(subquery) = &measure_source {
                let column = QualifiedColumnName::new(
                    Some(pk_cube_alias.clone()),
                    subquery.schema().resolve_member_alias(measure),
                );
                if let Some(over_column) = measure_over_column(measure, column) {
                    substitutions.insert(measure.id().clone(), over_column);
                }
            } else {
                references_builder.collect_substitutions_for_member(
                    measure.clone(),
                    &None,
                    &mut substitutions,
                )?;
            }
        }

        let schema = logical_transforms::substitute_symbols_in_schema(&schema, &substitutions)?;

        let mut select_builder =
            SelectBuilder::new(from.substitute_join_conditions(&substitutions)?);
        // Not a WHERE of its own - the keys side already restricts the rows.
        select_builder.set_filter_params_filters(filter_params_filters);
        let mut group_by = Vec::new();

        for member in schema.all_dimensions() {
            let alias = references_builder.resolve_alias_for_member(&member, &None);
            group_by.push(Expr::Member(MemberExpression::new(member.clone())));
            select_builder.add_projection_member(&member, alias);
        }
        for measure in measures.iter() {
            let measure = transforms::substitute_by_name(measure, &substitutions)?;
            select_builder.add_projection_member(&measure, None);
        }
        select_builder.set_group_by(group_by);
        Ok(Rc::new(
            select_builder.build(query_tools.clone(), context_factory),
        ))
    }
}

impl ProcessableNode for AggregateMultipliedSubquery {
    type ProcessorType<'a> = AggregateMultipliedSubqueryProcessor<'a>;
}
