use super::{Compiler, CubeId, CubeJoin, ModelCubes};
use super::{
    CubeRef, SqlCall, SqlCallFilterGroupItem, SqlCallFilterParamsItem, SqlDependency, SymbolPath,
    SymbolPathType,
};
use crate::cube_bridge::base_tools::BaseTools;
use crate::cube_bridge::member_sql::*;
use crate::cube_bridge::security_context::SecurityContext;
use cubenativeutils::CubeError;
use std::rc::Rc;

/// Builds a `SqlCall` from a `MemberSql` declaration: compiles the
/// template, resolves each path placeholder to a `SqlDependency`
/// (member symbol or cube reference), and attaches filter params,
/// filter groups and security-context bindings.
pub struct SqlCallBuilder<'a> {
    compiler: &'a mut Compiler,
    model_cubes: Rc<ModelCubes>,
    base_tools: Rc<dyn BaseTools>,
    security_context: Rc<dyn SecurityContext>,
    /// Set while compiling a cube's own `sql`. That sql builds the table the
    /// query reads from, so no member is in scope inside it — a member
    /// reference there is rejected instead of resolved, wherever in the sql or
    /// in one of its `FILTER_PARAMS` columns it appears.
    is_cube_sql: bool,
    /// Set while compiling the ON sql of a join to a cube instance: the
    /// joined cube's own name means that instance there.
    joined: Option<CubeId>,
}

impl<'a> SqlCallBuilder<'a> {
    pub fn new(
        compiler: &'a mut Compiler,
        model_cubes: Rc<ModelCubes>,
        base_tools: Rc<dyn BaseTools>,
        security_context: Rc<dyn SecurityContext>,
    ) -> Self {
        Self {
            compiler,
            model_cubes,
            base_tools,
            security_context,
            is_cube_sql: false,
            joined: None,
        }
    }

    pub fn for_cube_sql(mut self) -> Self {
        self.is_cube_sql = true;
        self
    }

    pub fn for_join_to(mut self, joined: CubeId) -> Self {
        self.joined = Some(joined);
        self
    }

    pub fn build(
        mut self,
        cube_id: &CubeId,
        member_sql: Rc<dyn MemberSql>,
    ) -> Result<SqlCall, CubeError> {
        let compiled = self.base_tools.compile_member_sql(
            member_sql.clone(),
            self.security_context.clone(),
            member_sql.args_names().clone(),
            cube_id.target().to_string(),
        )?;
        self.build_from_template(cube_id, compiled.template, &compiled.args)
    }

    // Assembles a `SqlCall` from an already-compiled template and the
    // dependencies it recorded. Recurses for a `FILTER_PARAMS` column that came
    // back compiled, since such a column is a call of its own with its own
    // dependency list.
    fn build_from_template(
        &mut self,
        cube_id: &CubeId,
        template: SqlTemplate,
        args: &SqlTemplateArgs,
    ) -> Result<SqlCall, CubeError> {
        let deps = args
            .symbol_paths
            .iter()
            .map(|path| self.build_dependency(cube_id, path))
            .collect::<Result<Vec<_>, _>>()?;

        let filter_params = args
            .filter_params
            .iter()
            .map(|itm| self.build_filter_params_item(cube_id, itm))
            .collect::<Result<Vec<_>, _>>()?;

        let filter_groups = args
            .filter_groups
            .iter()
            .map(|itm| self.build_filter_group_item(cube_id, itm))
            .collect::<Result<Vec<_>, _>>()?;

        Ok(SqlCall::new(
            template,
            deps,
            filter_params,
            filter_groups,
            args.security_context.clone(),
        ))
    }

    fn build_filter_params_item(
        &mut self,
        cube_id: &CubeId,
        item: &FilterParamsItem,
    ) -> Result<SqlCallFilterParamsItem, CubeError> {
        let compiled_call = match &item.column {
            FilterParamsColumn::Compiled(compiled) => Some(Rc::new(self.build_from_template(
                cube_id,
                compiled.template.clone(),
                &compiled.args,
            )?)),
            _ => None,
        };

        Ok(SqlCallFilterParamsItem {
            filter_symbol_name: self.filter_symbol_name(cube_id, item)?,
            time_shift_name: item.time_shift_name.clone(),
            column: item.column.clone(),
            compiled_call,
            // Turned on per query, and again per subquery, once the filters are
            // known. Off until then, so a symbol compiled for comparison rather
            // than for a query carries no dependency the query would not.
            active: false,
        })
    }

    // The filter a `FILTER_PARAMS` binding reads. A path starting at the cube's
    // own name, or at its join alias, continues from this cube instance; every
    // later step must be a join, and leads where a member reference would.
    fn filter_symbol_name(
        &self,
        cube_id: &CubeId,
        item: &FilterParamsItem,
    ) -> Result<String, CubeError> {
        let parts = item.cube_name.split('.').collect::<Vec<_>>();
        let first = parts[0];
        let (mut current, steps) = if cube_id.is_joined() && first == cube_id.target() {
            (cube_id.clone(), &parts[1..])
        } else if first != cube_id.target() && self.continues_from(cube_id, first)? {
            (cube_id.clone(), &parts[..])
        } else if first == cube_id.target()
            || self
                .model_cubes
                .evaluator()
                .cube_exists(first.to_string())?
        {
            (CubeId::cube(first), &parts[1..])
        } else {
            return Err(CubeError::user(format!(
                "FILTER_PARAMS.{}.{}: `{}` is neither a cube nor a join of cube `{}`",
                item.cube_name,
                item.name,
                first,
                cube_id.target()
            )));
        };
        for step in steps {
            let Some(join) = self.model_cubes.find_join(current.target(), step)? else {
                return Err(CubeError::user(format!(
                    "FILTER_PARAMS.{}.{}: `{}` is not a join of cube `{}`",
                    item.cube_name,
                    item.name,
                    step,
                    current.target()
                )));
            };
            current = if Self::leads_to_instance(&current, &join) {
                CubeId::joined(current, *step, join.name().clone())
            } else {
                CubeId::cube(join.name().clone())
            };
        }
        Ok(format!("{}.{}", current, item.name))
    }

    fn continues_from(&self, cube_id: &CubeId, name: &str) -> Result<bool, CubeError> {
        Ok(self
            .model_cubes
            .find_join(cube_id.target(), name)?
            .is_some_and(|join| Self::leads_to_instance(cube_id, &join)))
    }

    // Inside an instance every join leads to an instance, as member references
    // resolve; at the root only an aliased join does.
    fn leads_to_instance(from: &CubeId, join: &CubeJoin) -> bool {
        from.is_joined() || join.alias().is_some()
    }

    fn build_filter_group_item(
        &mut self,
        cube_id: &CubeId,
        item: &FilterGroupItem,
    ) -> Result<SqlCallFilterGroupItem, CubeError> {
        let filter_params = item
            .filter_params
            .iter()
            .map(|itm| self.build_filter_params_item(cube_id, itm))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(SqlCallFilterGroupItem { filter_params })
    }

    fn build_dependency(
        &mut self,
        current_cube: &CubeId,
        dep_path: &Vec<String>,
    ) -> Result<SqlDependency, CubeError> {
        assert!(!dep_path.is_empty());

        let symbol_path = SymbolPath::parse_parts_joined_to(
            &self.model_cubes,
            Some(current_cube),
            self.joined.as_ref(),
            dep_path,
        )
        .map_err(|e| CubeError::user(format!("Error in `{}`: {}", dep_path.join("."), e)))?;

        if self.is_cube_sql {
            if let SymbolPathType::Dimension | SymbolPathType::Measure | SymbolPathType::Segment =
                symbol_path.path_type()
            {
                return Err(CubeError::user(format!(
                    "`sql` of cube `{}` references member `{}`. A cube's sql builds the table the \
                     query reads from, so no member is in scope there — reference the underlying \
                     column instead",
                    current_cube,
                    symbol_path.full_name()
                )));
            }
        }

        let path = symbol_path.path().clone();

        match symbol_path.path_type() {
            SymbolPathType::Dimension => {
                let member = self
                    .compiler
                    .add_dimension_evaluator_by_path(symbol_path.clone())?;
                Ok(SqlDependency::Symbol(member))
            }
            SymbolPathType::Measure => {
                let member = self
                    .compiler
                    .add_measure_evaluator_by_path(symbol_path.clone())?;
                Ok(SqlDependency::Symbol(member))
            }
            SymbolPathType::Segment => {
                let member = self
                    .compiler
                    .add_segment_evaluator_by_path(symbol_path.clone())?;
                Ok(SqlDependency::Symbol(member))
            }
            SymbolPathType::CubeName => {
                let symbol = self
                    .compiler
                    .add_cube_name_evaluator(symbol_path.cube_id().clone(), path)?;
                Ok(SqlDependency::CubeRef(CubeRef::Name(symbol)))
            }
            SymbolPathType::CubeTable => {
                let symbol = self
                    .compiler
                    .add_cube_table_evaluator(symbol_path.cube_id().clone(), path)?;
                Ok(SqlDependency::CubeRef(CubeRef::Table(symbol)))
            }
        }
    }
}
