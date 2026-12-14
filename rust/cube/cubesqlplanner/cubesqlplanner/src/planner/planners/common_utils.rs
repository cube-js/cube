use crate::cube_bridge::join_item::JoinItem;
use crate::planner::state::State;
use crate::planner::MemberSymbol;
use crate::planner::SqlCall;
use crate::planner::{BaseCube, CubeId, CubeJoin};
use cubenativeutils::CubeError;
use std::rc::Rc;

/// Small helpers shared between planners — cube resolution, join-item
/// ON SQL compilation and the list of primary-key dimensions for a
/// given cube.
pub struct CommonUtils {
    query_tools: Rc<State>,
}

impl CommonUtils {
    pub fn new(query_tools: Rc<State>) -> Self {
        Self { query_tools }
    }

    /// Compiles the ON SQL of a join item into a `SqlCall` rooted at
    /// the `from` cube.
    pub fn compile_join_condition(
        &self,
        join_item: Rc<dyn JoinItem>,
    ) -> Result<Rc<SqlCall>, CubeError> {
        let definition = join_item.join()?;
        let evaluator_compiler_cell = self.query_tools.compiler().clone();
        let mut evaluator_compiler = evaluator_compiler_cell.borrow_mut();
        let from = CubeId::cube(join_item.static_data().original_from.clone());
        evaluator_compiler.compile_sql_call(&from, definition.sql()?)
    }

    /// Compiles the ON SQL of the join a cube instance is reached through,
    /// rooted at its parent.
    pub fn compile_instance_join_condition(
        &self,
        instance: &CubeId,
        join: &CubeJoin,
    ) -> Result<Rc<SqlCall>, CubeError> {
        let evaluator_compiler_cell = self.query_tools.compiler().clone();
        let mut evaluator_compiler = evaluator_compiler_cell.borrow_mut();
        evaluator_compiler.compile_join_sql_call(instance, join.definition().sql()?)
    }

    /// Resolves the planner-level `BaseCube` for the given cube path.
    pub fn cube_from_path(&self, cube: &CubeId) -> Result<Rc<BaseCube>, CubeError> {
        let evaluator_compiler_cell = self.query_tools.compiler().clone();
        let mut evaluator_compiler = evaluator_compiler_cell.borrow_mut();

        let evaluator = evaluator_compiler.add_cube_table_evaluator(cube.clone(), vec![])?;
        BaseCube::try_new(
            cube.clone(),
            self.query_tools.query_tools().clone(),
            evaluator,
        )
    }

    /// Primary-key dimensions of `cube_id` as planner
    /// `MemberSymbol`s.
    pub fn primary_keys_dimensions(
        &self,
        cube_id: &CubeId,
    ) -> Result<Vec<Rc<MemberSymbol>>, CubeError> {
        let evaluator_compiler_cell = self.query_tools.compiler().clone();
        let mut evaluator_compiler = evaluator_compiler_cell.borrow_mut();
        let primary_keys = self
            .query_tools
            .cube_evaluator()
            .static_data()
            .primary_keys
            .get(cube_id.target())
            .cloned()
            .unwrap_or_else(|| vec![]);

        let dims = primary_keys
            .iter()
            .map(|d| -> Result<_, CubeError> {
                let full_name = format!("{}.{}", cube_id, d);
                let symbol = evaluator_compiler.add_dimension_evaluator(full_name.clone())?;
                Ok(symbol)
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(dims)
    }

    /// Primary-key dimensions to join `cube_id`'s rows back on. Without a
    /// key, every row of the cube would match, so this is an error.
    ///
    /// Subquery dimensions check it while planning: no pre-aggregation can
    /// serve one, since building it would need the same join. Multiplied
    /// measures check it in the physical plan, after a rollup join may have
    /// served them.
    pub fn join_back_keys(&self, cube_id: &CubeId) -> Result<Vec<Rc<MemberSymbol>>, CubeError> {
        let dims = self.primary_keys_dimensions(cube_id)?;
        if dims.is_empty() {
            return Err(primary_key_required(cube_id));
        }
        Ok(dims)
    }
}

/// The error for joining back the rows of a cube that has no primary key.
pub fn primary_key_required(cube_id: &CubeId) -> CubeError {
    CubeError::user(format!(
        "One or more Primary key is required for '{}' cube",
        cube_id.target()
    ))
}
