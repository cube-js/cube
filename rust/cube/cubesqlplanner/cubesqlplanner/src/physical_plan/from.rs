use super::{
    CalcGroupsJoin, Join, QueryPlan, ReferenceSubstitutions, Schema, Select, VisitorContext,
};
use crate::physical_plan::Union;
use crate::planner::naming;
use crate::planner::sql_templates::PlanSqlTemplates;
use crate::planner::BaseCube;
use cubenativeutils::CubeError;
use std::rc::Rc;

#[derive(Clone)]
pub enum SingleSource {
    /// A derived table, with the columns its readers resolve members against.
    Subquery(Rc<QueryPlan>, Rc<Schema>),
    Cube(Rc<BaseCube>),
    TableReference(String, Rc<Schema>),
    /// An opaque, pre-rendered SQL sub-query (a complete SELECT) emitted
    /// verbatim wrapped in parentheses. Used for SQL-API `subqueryJoins`,
    /// whose body is built outside the planner.
    RawSubquerySql(String),
}

impl SingleSource {
    pub fn new_subquery(plan: Rc<QueryPlan>) -> Self {
        let schema = plan.schema();
        Self::Subquery(plan, schema)
    }

    pub fn to_sql(
        &self,
        templates: &PlanSqlTemplates,
        context: Rc<VisitorContext>,
    ) -> Result<String, CubeError> {
        let sql = match &self {
            SingleSource::Cube(cube) => {
                let cubesql = cube.to_sql(context.clone(), templates)?;
                format!(" {} ", cubesql)
            }
            SingleSource::Subquery(s, _) => format!("({})", s.to_sql(templates)?),
            SingleSource::TableReference(r, _) => format!(" {} ", r),
            SingleSource::RawSubquerySql(sql) => format!("({})", sql),
        };
        Ok(sql)
    }

    pub fn schema(&self) -> Rc<Schema> {
        match self {
            SingleSource::Subquery(_, schema) => schema.clone(),
            SingleSource::Cube(_) => Rc::new(Schema::empty()),
            SingleSource::TableReference(_, schema) => schema.clone(),
            SingleSource::RawSubquerySql(_) => Rc::new(Schema::empty()),
        }
    }
}

#[derive(Clone)]
pub struct SingleAliasedSource {
    pub source: SingleSource,
    pub alias: String,
}

impl SingleAliasedSource {
    pub fn new_from_cube(cube: Rc<BaseCube>, alias: Option<String>) -> Self {
        let alias = alias.unwrap_or_else(|| cube.default_alias());
        Self {
            source: SingleSource::Cube(cube),
            alias,
        }
    }

    pub fn new_from_source(source: SingleSource, alias: String) -> Self {
        Self { source, alias }
    }

    pub fn new_from_table_reference(
        reference: String,
        schema: Rc<Schema>,
        alias: Option<String>,
    ) -> Self {
        let alias = alias.unwrap_or_else(|| naming::alias_name(&reference));
        Self {
            source: SingleSource::TableReference(reference, schema),
            alias,
        }
    }

    pub fn new_from_subquery(plan: Rc<QueryPlan>, alias: String) -> Self {
        Self {
            source: SingleSource::new_subquery(plan),
            alias,
        }
    }

    pub fn to_sql(
        &self,
        templates: &PlanSqlTemplates,
        context: Rc<VisitorContext>,
    ) -> Result<String, CubeError> {
        let sql = self.source.to_sql(templates, context)?;
        /* if let SingleSource::Subquery(plan, _) = &self.source {
            if let QueryPlan::Union(_) = plan.as_ref() {
                //FIXME CubeStore (at least old cubestore) don't support alias for union
                if templates.is_external() {
                    return Ok(sql);
                }
            }
        } */

        match &self.source {
            // The alias of a SQL-API sub-query join is already a final, quoted
            // identifier and is referenced verbatim in the join ON condition.
            // Re-quoting it would double the quotes and break the reference.
            SingleSource::RawSubquerySql(_) => templates.query_aliased_prequoted(&sql, &self.alias),
            _ => templates.query_aliased(&sql, &self.alias),
        }
    }
}

#[derive(Clone)]
pub enum FromSource {
    Empty,
    Single(SingleAliasedSource),
    Join(Rc<Join>),
    CalcGroupsJoin(Rc<CalcGroupsJoin>),
}

#[derive(Clone)]
pub struct From {
    pub source: FromSource,
}

impl From {
    pub fn new(source: FromSource) -> Rc<Self> {
        Rc::new(Self { source })
    }

    /// The same FROM with its join conditions substituted. Sources are left
    /// alone: a subquery is a select of its own.
    pub fn substitute_join_conditions(
        self: &Rc<Self>,
        substitutions: &ReferenceSubstitutions,
    ) -> Result<Rc<Self>, CubeError> {
        if substitutions.is_empty() {
            return Ok(self.clone());
        }
        Ok(match &self.source {
            FromSource::Empty | FromSource::Single(_) => self.clone(),
            FromSource::Join(join) => {
                Self::new(FromSource::Join(Rc::new(join.substitute(substitutions)?)))
            }
            FromSource::CalcGroupsJoin(calc_groups) => {
                Self::new(FromSource::CalcGroupsJoin(CalcGroupsJoin::try_new(
                    calc_groups
                        .from()
                        .substitute_join_conditions(substitutions)?,
                    calc_groups.calc_groups().clone(),
                )?))
            }
        })
    }

    pub fn new_empty() -> Rc<Self> {
        Self::new(FromSource::Empty)
    }

    pub fn new_from_cube(cube: Rc<BaseCube>, alias: Option<String>) -> Rc<Self> {
        Self::new(FromSource::Single(SingleAliasedSource::new_from_cube(
            cube, alias,
        )))
    }

    pub fn new_from_table_reference(
        reference: String,
        schema: Rc<Schema>,
        alias: Option<String>,
    ) -> Rc<Self> {
        Self::new(FromSource::Single(
            SingleAliasedSource::new_from_table_reference(reference, schema, alias),
        ))
    }

    pub fn new_from_join(join: Rc<Join>) -> Rc<Self> {
        Self::new(FromSource::Join(join))
    }

    pub fn new_from_subquery(plan: Rc<QueryPlan>, alias: String) -> Rc<Self> {
        Self::new(FromSource::Single(SingleAliasedSource::new_from_subquery(
            plan, alias,
        )))
    }

    pub fn new_from_union(union: Rc<Union>, alias: String) -> Rc<Self> {
        Self::new(FromSource::Single(SingleAliasedSource::new_from_subquery(
            Rc::new(QueryPlan::Union(union)),
            alias,
        )))
    }

    pub fn new_from_subselect(plan: Rc<Select>, alias: String) -> Rc<Self> {
        Self::new(FromSource::Single(SingleAliasedSource::new_from_subquery(
            Rc::new(QueryPlan::Select(plan)),
            alias,
        )))
    }

    pub fn new_from_calc_groups_join(join: Rc<CalcGroupsJoin>) -> Rc<Self> {
        Self::new(FromSource::CalcGroupsJoin(join))
    }

    pub fn to_sql(
        &self,
        templates: &PlanSqlTemplates,
        context: Rc<VisitorContext>,
    ) -> Result<String, CubeError> {
        let sql = match &self.source {
            FromSource::Empty => format!(""),
            FromSource::Single(source) => source.to_sql(templates, context.clone())?,
            FromSource::Join(j) => j.to_sql(templates, context.clone())?,
            FromSource::CalcGroupsJoin(j) => j.to_sql(templates, context.clone())?,
        };
        Ok(sql)
    }
}
