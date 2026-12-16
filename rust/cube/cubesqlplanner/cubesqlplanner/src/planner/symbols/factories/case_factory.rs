use crate::cube_bridge::case_context_definition::CaseContextDefinition as NativeCaseContextDefinition;
use crate::cube_bridge::case_switch_definition::CaseSwitchDefinition as NativeCaseSwitchDefinition;
use crate::cube_bridge::case_variant::CaseVariant;
use crate::cube_bridge::string_or_sql::StringOrSql;
use crate::planner::symbols::{
    Case, CaseContextDefinition, CaseContextWhenItem, CaseDefinition, CaseLabel,
    CaseSwitchDefinition, CaseSwitchItem, CaseSwitchWhenItem, CaseWhenItem,
};
use crate::planner::{Compiler, CubeId};
use cubenativeutils::CubeError;
use std::rc::Rc;

/// Builds a `Case` from the `case` field of a member definition.
pub struct CaseFactory<'a> {
    cube_id: &'a CubeId,
    definition: CaseVariant,
}

impl<'a> CaseFactory<'a> {
    pub fn new(cube_id: &'a CubeId, definition: CaseVariant) -> Self {
        Self {
            cube_id,
            definition,
        }
    }

    pub fn build(self, compiler: &mut Compiler) -> Result<Case, CubeError> {
        let cube_id = self.cube_id;
        let res = match self.definition {
            CaseVariant::Case(case_definition) => {
                let items = case_definition
                    .when()?
                    .iter()
                    .map(|item| -> Result<_, CubeError> {
                        let sql = compiler.compile_sql_call(&cube_id, item.sql()?)?;
                        let label = match item.label()? {
                            StringOrSql::String(s) => CaseLabel::String(s.clone()),
                            StringOrSql::MemberSql(sql_struct) => {
                                let sql = compiler.compile_sql_call(&cube_id, sql_struct.sql()?)?;
                                CaseLabel::Sql(sql)
                            }
                        };
                        Ok(CaseWhenItem { sql, label })
                    })
                    .collect::<Result<Vec<_>, _>>()?;

                let else_label = match case_definition.else_label()?.label()? {
                    StringOrSql::String(s) => CaseLabel::String(s.clone()),
                    StringOrSql::MemberSql(sql_struct) => {
                        let sql = compiler.compile_sql_call(&cube_id, sql_struct.sql()?)?;
                        CaseLabel::Sql(sql)
                    }
                };
                Case::Case(CaseDefinition { items, else_label })
            }
            CaseVariant::CaseSwitch(case_definition) => Case::CaseSwitch(build_case_switch(
                cube_id,
                case_definition.clone(),
                compiler,
            )?),
            CaseVariant::CaseContext(case_definition) => Case::CaseContext(build_case_context(
                cube_id,
                case_definition.clone(),
                compiler,
            )?),
        };
        Ok(res)
    }
}

fn build_case_switch(
    cube_id: &CubeId,
    definition: Rc<dyn NativeCaseSwitchDefinition>,
    compiler: &mut Compiler,
) -> Result<CaseSwitchDefinition, CubeError> {
    let switch_sql = compiler.compile_sql_call(&cube_id, definition.switch()?)?;
    let switch = if let Some(member) = switch_sql.resolve_direct_reference() {
        CaseSwitchItem::Member(member)
    } else {
        CaseSwitchItem::Sql(switch_sql)
    };

    let items = definition
        .when()?
        .iter()
        .map(|item| -> Result<_, CubeError> {
            let sql = compiler.compile_sql_call(&cube_id, item.sql()?)?;
            let value = item.static_data().value.clone();
            Ok(CaseSwitchWhenItem { sql, value })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let else_sql = compiler.compile_sql_call(&cube_id, definition.else_sql()?.sql()?)?;
    Ok(CaseSwitchDefinition::new(switch, items, Some(else_sql)))
}

fn build_case_context(
    cube_id: &CubeId,
    definition: Rc<dyn NativeCaseContextDefinition>,
    compiler: &mut Compiler,
) -> Result<CaseContextDefinition, CubeError> {
    let items = definition
        .when()?
        .iter()
        .map(|item| -> Result<_, CubeError> {
            Ok(CaseContextWhenItem {
                condition: item.context()?,
                sql: compiler.compile_sql_call(cube_id, item.sql()?)?,
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let else_sql = compiler.compile_sql_call(cube_id, definition.else_sql()?.sql()?)?;
    Ok(CaseContextDefinition { items, else_sql })
}
