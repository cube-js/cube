use crate::logical_plan::*;
use crate::planner::query_tools::QueryTools;
use crate::planner::CubeId;
use cubenativeutils::CubeError;
use std::collections::HashMap;
use std::rc::Rc;

pub struct OriginalSqlCollector {
    query_tools: Rc<QueryTools>,
}

impl OriginalSqlCollector {
    pub fn new(query_tools: Rc<QueryTools>) -> Self {
        Self { query_tools }
    }

    /// An `originalSql` stored in Cube Store is read only when the whole query runs there:
    /// every cube has one and `disable_external_pre_aggregations` is off
    pub fn collect(
        &mut self,
        plan: &Rc<RootQuery>,
        disable_external_pre_aggregations: bool,
    ) -> Result<HashMap<CubeId, String>, CubeError> {
        let cube_names = collect_cube_names_from_node(&plan)?;
        let mut found = Vec::new();
        for cube_name in cube_names.iter() {
            // Only a cube's first `originalSql` is built, as on the JS side, so an external one
            // is skipped rather than replaced by a later one
            let pre_aggregation = self
                .query_tools
                .cube_evaluator()
                .pre_aggregations_for_cube_as_array(cube_name.target().to_string())?
                .into_iter()
                .find(|p| p.static_data().pre_aggregation_type == "originalSql");
            found.push((cube_name, pre_aggregation));
        }
        let runs_in_cube_store = !disable_external_pre_aggregations
            && found.iter().all(|(_, p)| {
                p.as_ref()
                    .is_some_and(|p| p.static_data().external == Some(true))
            });

        let mut result = HashMap::new();
        for (cube_name, pre_aggregation) in found {
            let Some(pre_aggregation) = pre_aggregation else {
                continue;
            };
            let static_data = pre_aggregation.static_data();
            if static_data.external == Some(true) && !runs_in_cube_store {
                continue;
            }
            let name = static_data
                .sql_alias
                .clone()
                .unwrap_or_else(|| static_data.name.clone());
            let table_name = self
                .query_tools
                .base_tools()
                .pre_aggregation_table_name(cube_name.target().to_string(), name)?;
            result.insert(cube_name.clone(), table_name);
        }
        Ok(result)
    }
}
