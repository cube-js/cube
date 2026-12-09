use super::{Cte, Expr, From, OrderBy, Schema};
use crate::physical_plan::VisitorContext;
use crate::planner::filter::Filter;
use crate::planner::row_limit::MAX_SOURCE_ROW_LIMIT;
use crate::planner::sql_templates::PlanSqlTemplates;
use crate::planner::sql_templates::{
    TemplateGroupByColumn, TemplateOrderByColumn, TemplateProjectionColumn,
};
use crate::planner::RowLimit;
use cubenativeutils::CubeError;
use std::rc::Rc;

#[derive(Clone)]
pub struct AliasedExpr {
    pub expr: Expr,
    pub alias: String,
}

impl AliasedExpr {
    pub fn new(expr: Expr, alias: String) -> Self {
        Self { expr, alias }
    }

    pub fn to_sql(
        &self,
        templates: &PlanSqlTemplates,
        context: Rc<VisitorContext>,
    ) -> Result<TemplateProjectionColumn, CubeError> {
        let mut expr = self.expr.to_sql(templates, context)?;
        // Only the projection is wrapped: a wrapped column in a filter defeats index pruning
        if self.expr.is_boolean_dimension() {
            expr = templates.wrap_boolean_dimension(expr)?;
        }
        let aliased = templates.column_aliased(&expr, &self.alias)?;
        Ok(TemplateProjectionColumn {
            expr,
            alias: self.alias.clone(),
            aliased,
        })
    }
}

#[derive(Clone)]
pub struct Select {
    pub(super) projection_columns: Vec<AliasedExpr>,
    pub(super) from: Rc<From>,
    pub(super) filter: Option<Filter>,
    pub(super) group_by: Vec<Expr>,
    pub(super) having: Option<Filter>,
    pub(super) read_filter: Option<(Filter, Rc<VisitorContext>)>,
    pub(super) reads_no_rows: bool,
    pub(super) order_by: Vec<OrderBy>,
    pub(super) context: Rc<VisitorContext>,
    pub(super) ctes: Vec<Rc<Cte>>,
    pub(super) is_distinct: bool,
    pub(super) limit: Option<RowLimit>,
    pub(super) offset: Option<usize>,
    pub(super) schema: Rc<Schema>,
}

impl Select {
    pub fn schema(&self) -> Rc<Schema> {
        self.schema.clone()
    }

    /// Copy of this select with the given CTE list attached.
    pub fn with_ctes(&self, ctes: Vec<Rc<Cte>>) -> Self {
        Self {
            ctes,
            ..self.clone()
        }
    }

    pub fn to_sql(&self, templates: &PlanSqlTemplates) -> Result<String, CubeError> {
        let projection = if !self.projection_columns.is_empty() {
            self.projection_columns
                .iter()
                .map(|p| p.to_sql(templates, self.context.clone()))
                .collect::<Result<Vec<_>, _>>()?
        } else {
            vec![TemplateProjectionColumn {
                expr: format!("*"),
                alias: format!(""),
                aliased: format!("*"),
            }]
        };

        let where_condition = if self.reads_no_rows {
            Some("1 = 0".to_string())
        } else {
            let filter = self
                .filter
                .iter()
                .map(|filter| (filter, &self.context))
                .chain(
                    self.read_filter
                        .iter()
                        .map(|(filter, context)| (filter, context)),
                )
                .map(|(filter, context)| {
                    crate::physical_plan::filter::render_filter(context, filter, templates)
                })
                .collect::<Result<Vec<_>, _>>()?;
            (!filter.is_empty()).then(|| filter.join(" AND "))
        };

        let group_by = self
            .group_by
            .iter()
            .enumerate()
            .map(|(i, expr)| -> Result<_, CubeError> {
                let expr = expr.to_sql(templates, self.context.clone())?;
                Ok(TemplateGroupByColumn { expr, index: i + 1 })
            })
            .collect::<Result<Vec<_>, _>>()?;

        let having = if let Some(having) = &self.having {
            Some(crate::physical_plan::filter::render_filter(
                &self.context,
                having,
                templates,
            )?)
        } else {
            None
        };

        let ctes = self
            .ctes
            .iter()
            .map(|cte| -> Result<_, CubeError> {
                templates.cte(&cte.query().to_sql(templates)?, &cte.name().clone())
            })
            .collect::<Result<Vec<_>, _>>()?;

        // Dialects like MySQL require `WITH RECURSIVE` when any CTE is a
        // self-referencing recursive CTE (e.g. a generated time series).
        let recursive = self.ctes.iter().any(|cte| cte.is_recursive());

        let order_by = self
            .order_by
            .iter()
            .map(|itm| -> Result<_, CubeError> {
                let expr = templates.order_by(
                    &itm.expr.to_sql(templates, self.context.clone())?,
                    Some(itm.pos),
                    !itm.desc,
                )?;
                Ok(TemplateOrderByColumn { expr })
            })
            .collect::<Result<Vec<_>, _>>()?;

        let from = self.from.to_sql(templates, self.context.clone())?;

        let limit = self.limit.map(|limit| match limit {
            RowLimit::Value(value) => minijinja::Value::from(value),
            RowLimit::MaxSourceRowLimit => minijinja::Value::from(
                self.context
                    .query_tools()
                    .allocate_param(MAX_SOURCE_ROW_LIMIT),
            ),
        });

        let result = templates.select(
            ctes,
            &from,
            projection,
            where_condition,
            group_by,
            having,
            order_by,
            limit,
            self.offset,
            self.is_distinct,
            recursive,
        )?;

        /* let res = format!(
            "{ctes}SELECT\
            \n      {distinct}{projection}\
            \n    FROM\
            \n{from}{where_condition}{group_by}{having}{order_by}{limit}{offset}",
        ); */
        Ok(result)
    }
}
