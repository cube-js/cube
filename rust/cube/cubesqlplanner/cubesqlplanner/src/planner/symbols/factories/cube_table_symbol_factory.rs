use crate::cube_bridge::cube_definition::CubeDefinition;
use crate::cube_bridge::evaluator::CubeEvaluator;
use crate::cube_bridge::member_sql::MemberSql;
use crate::planner::sql_templates::PlanSqlTemplates;
use crate::planner::symbols::CubeTableSymbol;
use crate::planner::{Compiler, CubeId};
use cubenativeutils::CubeError;
use std::rc::Rc;

pub struct CubeTableSymbolFactory {
    cube_id: CubeId,
    path: Vec<CubeId>,
    sql: Option<Rc<dyn MemberSql>>,
    definition: Rc<dyn CubeDefinition>,
    is_table_sql: bool,
}

impl CubeTableSymbolFactory {
    pub fn try_new(
        cube_id: &CubeId,
        cube_evaluator: Rc<dyn CubeEvaluator>,
        path: Vec<CubeId>,
    ) -> Result<Self, CubeError> {
        let definition = cube_evaluator.cube_from_path(cube_id.target().to_string())?;
        let table_sql = definition.sql_table()?;
        let is_table_sql = table_sql.is_some();
        let sql = definition.sql()?;
        let sql = table_sql.or(sql);
        Ok(Self {
            cube_id: cube_id.clone(),
            path,
            sql,
            definition,
            is_table_sql,
        })
    }

    pub fn build(self, compiler: &mut Compiler) -> Result<Rc<CubeTableSymbol>, CubeError> {
        let Self {
            cube_id,
            path,
            sql,
            definition,
            is_table_sql,
        } = self;
        let sql = if let Some(sql) = sql {
            Some(compiler.compile_cube_sql_call(&cube_id, sql)?)
        } else {
            None
        };
        let alias = if let Some(alias) = definition.static_data().sql_alias.clone() {
            alias.clone()
        } else {
            PlanSqlTemplates::alias_name(&cube_id.to_string())
        };
        Ok(CubeTableSymbol::new(
            cube_id,
            path,
            sql,
            alias,
            is_table_sql,
            definition.static_data().join_map.clone(),
        ))
    }
}
