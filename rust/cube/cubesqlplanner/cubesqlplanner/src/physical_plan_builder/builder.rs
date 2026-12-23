use super::context::PushDownBuilderContext;
use super::{LogicalNodeProcessor, ProcessableNode};
use crate::logical_plan::*;
use crate::physical_plan::join::JoinType;
use crate::physical_plan::schema::QualifiedColumnName;
use crate::physical_plan::ReferencesBuilder;
use crate::physical_plan::VisitorContext;
use crate::physical_plan::*;
use crate::planner::query_properties::OrderByItem;
use crate::planner::query_tools::QueryTools;
use crate::planner::sql_templates::PlanSqlTemplates;
use crate::planner::symbols::transforms as symbol_transforms;
use crate::planner::{CubeId, MemberSymbol};
use cubenativeutils::CubeError;
use std::collections::HashMap;
use std::rc::Rc;

const TOTAL_COUNT: &str = "total_count";
const ORIGINAL_QUERY: &str = "original_query";

pub struct PhysicalPlanBuilder {
    query_tools: Rc<QueryTools>,
    plan_sql_templates: PlanSqlTemplates,
    union_full_key_aggregate: bool,
}

impl PhysicalPlanBuilder {
    pub fn new(
        query_tools: Rc<QueryTools>,
        plan_sql_templates: PlanSqlTemplates,
        union_full_key_aggregate: bool,
    ) -> Self {
        Self {
            query_tools,
            plan_sql_templates,
            union_full_key_aggregate,
        }
    }

    pub(super) fn supports_union_full_key_aggregate(&self) -> bool {
        self.union_full_key_aggregate && self.plan_sql_templates.supports_union_full_key_aggregate()
    }

    pub(super) fn query_tools(&self) -> &Rc<QueryTools> {
        &self.query_tools
    }

    pub(super) fn qtools_and_templates(&self) -> (&Rc<QueryTools>, &PlanSqlTemplates) {
        (&self.query_tools, &self.plan_sql_templates)
    }

    pub(super) fn templates(&self) -> &PlanSqlTemplates {
        &self.plan_sql_templates
    }

    pub(super) fn process_node<T: ProcessableNode>(
        &self,
        logical_node: &T,
        context: &PushDownBuilderContext,
    ) -> Result<<T::ProcessorType<'_> as LogicalNodeProcessor<'_, T>>::PhysycalNode, CubeError>
    {
        let processor = T::ProcessorType::new(self);
        processor.process(logical_node, context)
    }

    pub fn build(
        &self,
        logical_plan: Rc<RootQuery>,
        original_sql_pre_aggregations: HashMap<CubeId, String>,
        total_query: bool,
    ) -> Result<Rc<Select>, CubeError> {
        let mut context = PushDownBuilderContext::default();
        context.original_sql_pre_aggregations = original_sql_pre_aggregations;
        let query = self.build_impl(logical_plan, &context)?;
        let query = if total_query {
            self.build_total_count(query, &context)?
        } else {
            query
        };
        let query = collapse_trivial_subqueries(&query)?;
        Ok(query)
    }

    fn build_total_count(
        &self,
        source: Rc<Select>,
        context: &PushDownBuilderContext,
    ) -> Result<Rc<Select>, CubeError> {
        let from = From::new_from_subselect(source.clone(), ORIGINAL_QUERY.to_string());
        let mut select_builder = SelectBuilder::new(from);
        select_builder.add_count_all(TOTAL_COUNT.to_string());
        let context_factory = context.make_sql_nodes_factory()?;
        Ok(Rc::new(
            select_builder.build(self.query_tools.clone(), context_factory),
        ))
    }

    fn build_impl(
        &self,
        logical_plan: Rc<RootQuery>,
        context: &PushDownBuilderContext,
    ) -> Result<Rc<Select>, CubeError> {
        self.process_node(logical_plan.as_ref(), context)
    }

    // Joins an inline dimension subquery on the primary keys of the cube owning
    // its dimensions.
    pub(super) fn add_subquery_join(
        &self,
        subquery: &Rc<SubqueryRef>,
        keys: &[Rc<MemberSymbol>],
        null_safe: bool,
        join_builder: &mut JoinBuilder,
        context: &PushDownBuilderContext,
    ) -> Result<(), CubeError> {
        let body = Self::dimension_subquery_body(subquery, context)?;
        // A cube join condition reads the stored values of the other members
        // it compares with, so a sub-query it reads has to yield stored values
        // too. Elsewhere the sub-query keeps rendering in the query timezone.
        let reads_stored_time = context.reads_stored_time
            || subquery
                .schema()
                .all_dimensions()
                .any(|dimension| context.members_read_by_cube_joins.contains(dimension.id()));
        let mut body_context = context.clone();
        body_context.reads_stored_time = reads_stored_time;
        let plan = self.process_node(body.as_ref(), &body_context)?;
        let alias = subquery.name().clone();
        let conditions = keys
            .iter()
            .map(|dim| -> Result<_, CubeError> {
                let alias_in_sub_query = plan.schema().resolve_member_alias(dim);
                let sub_query_ref = Expr::Reference(QualifiedColumnName::new(
                    Some(alias.clone()),
                    alias_in_sub_query,
                ));
                Ok(vec![(sub_query_ref, Expr::new_member(dim.clone()))])
            })
            .collect::<Result<Vec<_>, _>>()?;

        // Readers see the dimensions the input exposes, never the keys.
        let exposed_columns = subquery
            .schema()
            .all_dimensions()
            .zip(body.schema().measures.iter())
            .map(|(dimension, measure)| {
                SchemaColumn::new(
                    plan.schema().resolve_member_alias(measure),
                    Some(dimension.clone()),
                )
            })
            .collect();
        let source = SingleSource::Subquery(
            Rc::new(QueryPlan::Select(plan)),
            Rc::new(Schema::new(exposed_columns)),
        );
        // The keys are compared with what the sub-query projected.
        let condition = if reads_stored_time {
            JoinCondition::new_stored_time_dimension_join(conditions, null_safe)
        } else {
            JoinCondition::new_dimension_join(conditions, null_safe)
        };
        join_builder.left_join_aliased_source(
            SingleAliasedSource::new_from_source(source, alias),
            condition,
        );
        Ok(())
    }

    pub(super) fn inline_query_body(
        subquery: &SubqueryRef,
        context: &PushDownBuilderContext,
    ) -> Result<Rc<Query>, CubeError> {
        let subquery = context.get_inline_subquery(subquery)?;
        let SubqueryBody::Query(body) = &subquery.body else {
            return Err(CubeError::internal(format!(
                "Inline subquery {} must be a query",
                subquery.name
            )));
        };
        Ok(body.clone())
    }

    // The body computes the i-th exposed dimension as its i-th measure.
    fn dimension_subquery_body(
        subquery: &SubqueryRef,
        context: &PushDownBuilderContext,
    ) -> Result<Rc<Query>, CubeError> {
        let body = Self::inline_query_body(subquery, context)?;
        if body.schema().measures.len() != subquery.schema().all_dimensions().count() {
            return Err(CubeError::internal(format!(
                "Dimension subquery {} must compute one measure per dimension it exposes",
                subquery.name()
            )));
        }
        Ok(body)
    }

    pub(super) fn add_multistage_dimension_join(
        &self,
        subquery: &Rc<SubqueryRef>,
        keys: &[Rc<MemberSymbol>],
        null_safe: bool,
        join_builder: &mut JoinBuilder,
        context: &PushDownBuilderContext,
    ) -> Result<(), CubeError> {
        let cte_name = subquery.name();
        let cte_schema = context.get_cte_schema(subquery)?;
        let original_join = From::new_from_join(join_builder.clone().build());
        let cube_references = SelectBuilder::make_cube_references(original_join.clone());
        let references_builder = ReferencesBuilder::new(original_join);
        let conditions = keys
            .iter()
            .map(|dim| -> Result<_, CubeError> {
                let alias_in_cte = cte_schema.resolve_member_alias(&dim);
                let sub_query_ref = Expr::Reference(QualifiedColumnName::new(
                    Some(cte_name.clone()),
                    alias_in_cte,
                ));

                if let Ok(dimension) = dim.as_dimension() {
                    if dimension.is_calc_group() {
                        // Left to the enclosing select's substitutions.
                        return Ok(vec![(sub_query_ref, Expr::new_member(dim.clone()))]);
                    }
                }

                let mut substitutions = ReferenceSubstitutions::new();
                references_builder.collect_substitutions_for_member(
                    dim.clone(),
                    &None,
                    &mut substitutions,
                )?;
                let dim = symbol_transforms::substitute_by_name(dim, &substitutions)?;

                // Rendered apart from the select, so it needs the aliases of
                // the cubes joined so far.
                let mut context_factory = context.make_sql_nodes_factory()?;
                context_factory.set_cube_name_references(cube_references.clone());
                let visitor_context =
                    VisitorContext::new(self.query_tools.clone(), &context_factory, None);

                Ok(vec![(
                    sub_query_ref,
                    Expr::new_member_with_context(dim, Rc::new(visitor_context)),
                )])
            })
            .collect::<Result<Vec<_>, _>>()?;

        join_builder.left_join_table_reference(
            cte_name.clone(),
            cte_schema.clone(),
            None,
            JoinCondition::new_dimension_join(conditions, null_safe),
        );
        Ok(())
    }

    // The columns `from` reads from its inline subqueries.
    pub(super) fn collect_from_inputs_substitutions(
        &self,
        from: &LogicalFrom,
        references_builder: &ReferencesBuilder,
        context: &PushDownBuilderContext,
        substitutions: &mut ReferenceSubstitutions,
    ) -> Result<(), CubeError> {
        for column in from.schema().columns() {
            let Provider::Input(id) = &column.provider else {
                continue;
            };
            let Some(input) = from
                .input(*id)
                .filter(|input| context.is_inline(input.id()))
            else {
                continue;
            };
            let source = Some(input.name().clone());
            let Some(reference) =
                references_builder.find_reference_for_member(&column.member, &source)
            else {
                return Err(CubeError::internal(format!(
                    "Can't find source for subquery dimension {}",
                    column.member.full_name()
                )));
            };
            substitutions.insert(
                column.member.id().clone(),
                column_reference(&column.member, reference),
            );
        }
        Ok(())
    }

    // The dimensions an inline dimension subquery exposes are read from it.
    pub(super) fn collect_dimension_inputs_substitutions<'a>(
        &self,
        inputs: impl Iterator<Item = &'a Rc<SubqueryRef>>,
        references_builder: &ReferencesBuilder,
        substitutions: &mut ReferenceSubstitutions,
    ) -> Result<(), CubeError> {
        for subquery in inputs {
            let source = Some(subquery.name().clone());
            for dimension in subquery.schema().all_dimensions() {
                let Some(column) = references_builder.find_reference_for_member(dimension, &source)
                else {
                    return Err(CubeError::internal(format!(
                        "Can't find source for subquery dimension {}",
                        dimension.full_name()
                    )));
                };
                substitutions.insert(dimension.id().clone(), column_reference(dimension, column));
            }
        }
        Ok(())
    }

    /// Builds the ORDER BY of a select. A measure absent from the schema
    /// carries its own symbol, so it gets the select's substitutions here.
    pub(crate) fn make_order_by(
        &self,
        logical_schema: &LogicalSchema,
        order_by: &Vec<OrderByItem>,
        substitutions: &ReferenceSubstitutions,
    ) -> Result<Vec<OrderBy>, CubeError> {
        let mut result = Vec::new();
        for o in order_by.iter() {
            let positions = logical_schema.find_member_positions(o.member_symbol().id());

            // TODO: Check for `is_measure` is temporary here until
            // correct processing of order by dimension that is not included in the
            // selection list will be implemented
            if positions.is_empty() && o.member_symbol().is_measure() {
                let symbol =
                    symbol_transforms::substitute_by_name(&o.member_symbol(), substitutions)?;
                result.push(OrderBy::new(
                    Expr::Member(MemberExpression::new(symbol)),
                    0,
                    o.desc(),
                ));
            } else {
                for position in positions {
                    // Use the symbol from schema at the found position instead of
                    // o.member_symbol() which may lack granularity context for time dimensions.
                    // This ensures ORDER BY uses the same symbol as GROUP BY.
                    let symbol = logical_schema
                        .get_member_at_position(position)
                        .unwrap_or_else(|| o.member_symbol());
                    result.push(OrderBy::new(
                        Expr::Member(MemberExpression::new(symbol)),
                        position + 1,
                        o.desc(),
                    ));
                }
            }
        }
        Ok(result)
    }

    /// A dimension a full join projects as `COALESCE` is read from no single
    /// source, so it stays computed.
    pub(super) fn collect_query_dimension_substitution(
        &self,
        dimension: &Rc<MemberSymbol>,
        references_builder: &ReferencesBuilder,
        from: &Rc<From>,
        substitutions: &mut ReferenceSubstitutions,
    ) -> Result<(), CubeError> {
        if self.dimension_coalesce_refs(dimension, from).is_some() {
            return Ok(());
        }
        references_builder.collect_substitutions_for_member(dimension.clone(), &None, substitutions)
    }

    pub(super) fn project_query_dimension(
        &self,
        dimension: &Rc<MemberSymbol>,
        select_builder: &mut SelectBuilder,
    ) -> Result<(), CubeError> {
        if let Some(coalesce_ref) = self.dimension_coalesce_refs(dimension, select_builder.from()) {
            select_builder.add_projection_coalesce_member(dimension, coalesce_ref, None)?;
        } else {
            select_builder.add_projection_member(dimension, None);
        }
        Ok(())
    }

    fn dimension_coalesce_refs(
        &self,
        dimension: &Rc<MemberSymbol>,
        from: &Rc<From>,
    ) -> Option<Vec<QualifiedColumnName>> {
        match &from.source {
            FromSource::Join(join) => {
                if join.joins.iter().any(|i| i.join_type == JoinType::Full) {
                    let mut result = vec![];
                    let dim_alias = join.root.source.schema().resolve_member_alias(dimension);
                    result.push(QualifiedColumnName::new(
                        Some(join.root.alias.clone()),
                        dim_alias,
                    ));
                    for item in join.joins.iter() {
                        let dim_alias = item.from.source.schema().resolve_member_alias(dimension);
                        result.push(QualifiedColumnName::new(
                            Some(item.from.alias.clone()),
                            dim_alias,
                        ));
                    }
                    Some(result)
                } else {
                    None
                }
            }
            _ => None,
        }
    }
}
