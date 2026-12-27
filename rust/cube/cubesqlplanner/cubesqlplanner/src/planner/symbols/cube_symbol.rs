use crate::planner::naming;
use crate::planner::{CubeId, SqlCall};
use cubenativeutils::CubeError;
use std::rc::Rc;

/// Symbol for a cube referenced as an identifier (`{CUBE}` /
/// `{TABLE}`); renders to the cube's quoted name or alias.
#[derive(Debug)]
pub struct CubeNameSymbol {
    cube_id: CubeId,
    path: Vec<CubeId>,
}

impl CubeNameSymbol {
    pub fn new(cube_id: CubeId, path: Vec<CubeId>) -> Rc<Self> {
        let path = Self::normalize_path(path, &cube_id);
        Rc::new(Self { cube_id, path })
    }

    pub(crate) fn normalize_path(mut path: Vec<CubeId>, cube_id: &CubeId) -> Vec<CubeId> {
        if path.last() != Some(cube_id) {
            path.push(cube_id.clone());
        }
        path
    }

    pub fn evaluate_sql(&self) -> Result<String, CubeError> {
        Ok(self.cube_id.to_string())
    }
    pub fn cube_id(&self) -> &CubeId {
        &self.cube_id
    }
    pub fn path(&self) -> &Vec<CubeId> {
        &self.path
    }
    pub fn alias(&self) -> String {
        naming::alias_name(&self.cube_id.to_string())
    }
}

/// Symbol for a cube referenced as a table expression
/// (`{CUBE.sql()}`): the cube's `sql:` function or its raw `sql_table:` value.
#[derive(Debug)]
pub struct CubeTableSymbol {
    cube_id: CubeId,
    path: Vec<CubeId>,
    member_sql: Option<Rc<SqlCall>>,
    alias: String,
    is_table_sql: bool,
    join_map: Option<Vec<Vec<String>>>,
}

impl CubeTableSymbol {
    pub fn new(
        cube_id: CubeId,
        path: Vec<CubeId>,
        member_sql: Option<Rc<SqlCall>>,
        alias: String,
        is_table_sql: bool,
        join_map: Option<Vec<Vec<String>>>,
    ) -> Rc<Self> {
        let path = CubeNameSymbol::normalize_path(path, &cube_id);
        Rc::new(Self {
            cube_id,
            path,
            member_sql,
            alias,
            is_table_sql,
            join_map,
        })
    }

    pub fn member_sql(&self) -> Option<&Rc<SqlCall>> {
        self.member_sql.as_ref()
    }

    pub fn is_table_sql(&self) -> bool {
        self.is_table_sql
    }

    pub fn cube_id(&self) -> &CubeId {
        &self.cube_id
    }

    pub fn path(&self) -> &Vec<CubeId> {
        &self.path
    }

    /// The cube part of its members' SQL aliases (`ModelCubes::alias_base`).
    pub fn alias(&self) -> String {
        self.alias.clone()
    }

    pub fn join_map(&self) -> &Option<Vec<Vec<String>>> {
        &self.join_map
    }
}

impl crate::utils::debug::DebugSql for CubeNameSymbol {
    fn debug_sql(&self, _expand_deps: bool) -> String {
        self.cube_id().to_string()
    }
}

impl crate::utils::debug::DebugSql for CubeTableSymbol {
    fn debug_sql(&self, expand_deps: bool) -> String {
        let sql_debug = if let Some(sql) = &self.member_sql {
            sql.debug_sql(expand_deps)
        } else {
            "NULL".to_string()
        };
        format!("{}({})", self.cube_id(), sql_debug)
    }
}
