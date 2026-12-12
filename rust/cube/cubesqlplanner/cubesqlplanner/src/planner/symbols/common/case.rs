use super::super::deps::{symbol_deps, DepVisitor, DepVisitorMut, SymbolDeps};
use crate::planner::filter::FilterItem;
use crate::{
    cube_bridge::{
        base_tools::BaseTools,
        case_context_definition::CaseContextDefinition as NativeCaseContextDefinition,
        case_switch_definition::CaseSwitchDefinition as NativeCaseSwitchDefinition,
        case_variant::CaseVariant, member_sql::MemberSql, query_context::QueryContextData,
        string_or_sql::StringOrSql,
    },
    planner::{
        symbols::transforms::find_value_restriction, Compiler, CubeId, MemberSymbol, SqlCall,
    },
};
use cubenativeutils::CubeError;
use itertools::Itertools;
use std::ops::ControlFlow;
use std::rc::Rc;

#[derive(Clone)]
pub enum CaseLabel {
    String(String),
    Sql(Rc<SqlCall>),
}

impl SymbolDeps for CaseLabel {
    fn visit_deps(&self, visitor: &mut dyn DepVisitor) -> ControlFlow<()> {
        match self {
            Self::String(_) => ControlFlow::Continue(()),
            Self::Sql(sql) => sql.visit_deps(visitor),
        }
    }

    fn visit_deps_mut(&mut self, visitor: &mut dyn DepVisitorMut) -> Result<(), CubeError> {
        match self {
            Self::String(_) => Ok(()),
            Self::Sql(sql) => sql.visit_deps_mut(visitor),
        }
    }
}

#[derive(Clone)]
pub struct CaseWhenItem {
    pub sql: Rc<SqlCall>,
    pub label: CaseLabel,
}

symbol_deps! {
    CaseWhenItem {
        sql: dep,
        label: dep,
    }
}

#[derive(Clone)]
pub struct CaseDefinition {
    pub items: Vec<CaseWhenItem>,
    /// `None` when the definition has no `else`: unmatched rows give NULL.
    pub else_label: Option<CaseLabel>,
}

symbol_deps! {
    CaseDefinition {
        items: dep,
        else_label: dep,
    }
}

impl CaseDefinition {
    fn iter_sql_calls(&self) -> Box<dyn Iterator<Item = &Rc<SqlCall>> + '_> {
        Box::new(self.items.iter().map(|item| &item.sql))
    }

    fn is_owned_by_cube(&self) -> bool {
        let mut owned = false;
        for itm in self.items.iter() {
            owned |= itm.sql.is_owned_by_cube();
        }
        owned
    }
}

#[derive(Clone)]
pub struct CaseSwitchWhenItem {
    pub value: String,
    pub sql: Rc<SqlCall>,
}

symbol_deps! {
    CaseSwitchWhenItem {
        value: skip,
        sql: dep,
    }
}

#[derive(Clone)]
pub enum CaseSwitchItem {
    Sql(Rc<SqlCall>),
    Member(Rc<MemberSymbol>),
}

impl SymbolDeps for CaseSwitchItem {
    fn visit_deps(&self, visitor: &mut dyn DepVisitor) -> ControlFlow<()> {
        match self {
            Self::Sql(sql_call) => sql_call.visit_deps(visitor),
            Self::Member(member) => visitor.symbol(member),
        }
    }

    fn visit_deps_mut(&mut self, visitor: &mut dyn DepVisitorMut) -> Result<(), CubeError> {
        match self {
            Self::Sql(sql_call) => sql_call.visit_deps_mut(visitor),
            Self::Member(member) => visitor.symbol(member),
        }
    }
}

impl CaseSwitchItem {
    fn iter_sql_calls(&self) -> Box<dyn Iterator<Item = &Rc<SqlCall>> + '_> {
        match self {
            CaseSwitchItem::Sql(sql_call) => Box::new(std::iter::once(sql_call)),
            CaseSwitchItem::Member(_) => Box::new(std::iter::empty()),
        }
    }
}

#[derive(Clone)]
pub enum CaseSwitchElse {
    Sql(Rc<SqlCall>),
    /// The definition has no `else`: unmatched values give NULL, as in SQL.
    Null,
}

impl SymbolDeps for CaseSwitchElse {
    fn visit_deps(&self, visitor: &mut dyn DepVisitor) -> ControlFlow<()> {
        match self {
            Self::Sql(sql) => sql.visit_deps(visitor),
            Self::Null => ControlFlow::Continue(()),
        }
    }

    fn visit_deps_mut(&mut self, visitor: &mut dyn DepVisitorMut) -> Result<(), CubeError> {
        match self {
            Self::Sql(sql) => sql.visit_deps_mut(visitor),
            Self::Null => Ok(()),
        }
    }
}

impl CaseSwitchElse {
    pub fn sql(&self) -> Option<&Rc<SqlCall>> {
        match self {
            Self::Sql(sql) => Some(sql),
            Self::Null => None,
        }
    }
}

#[derive(Clone)]
pub struct CaseSwitchDefinition {
    pub switch: CaseSwitchItem,
    pub items: Vec<CaseSwitchWhenItem>,
    /// `None` when no value of the switch reaches the `else` branch.
    pub else_branch: Option<CaseSwitchElse>,
}

symbol_deps! {
    CaseSwitchDefinition {
        switch: dep,
        items: dep,
        else_branch: dep,
    }
}

impl CaseSwitchDefinition {
    pub fn try_new(
        cube_id: &CubeId,
        definition: Rc<dyn NativeCaseSwitchDefinition>,
        compiler: &mut Compiler,
    ) -> Result<Self, CubeError> {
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
        let else_branch = match definition.else_sql()? {
            Some(else_item) => {
                CaseSwitchElse::Sql(compiler.compile_sql_call(&cube_id, else_item.sql()?)?)
            }
            None => CaseSwitchElse::Null,
        };
        let mut res = CaseSwitchDefinition {
            switch,
            items,
            else_branch: Some(else_branch),
        };
        res.remove_unreachable_branches();
        Ok(res)
    }

    pub fn is_single_value(&self) -> bool {
        let mut values_len = self.items.len();
        if self.else_branch.is_some() {
            values_len += 1;
        }
        values_len == 1
    }

    fn iter_sql_calls(&self) -> Box<dyn Iterator<Item = &Rc<SqlCall>> + '_> {
        let result = self
            .switch
            .iter_sql_calls()
            .chain(self.items.iter().map(|item| &item.sql));
        if let Some(else_sql) = self.else_branch.as_ref().and_then(|e| e.sql()) {
            Box::new(result.chain(std::iter::once(else_sql)))
        } else {
            Box::new(result)
        }
    }
    fn is_owned_by_cube(&self) -> bool {
        let mut owned = false;
        if let CaseSwitchItem::Sql(sql) = &self.switch {
            owned |= sql.is_owned_by_cube();
        }
        for itm in self.items.iter() {
            owned |= itm.sql.is_owned_by_cube();
        }
        if let Some(sql) = self.else_branch.as_ref().and_then(|e| e.sql()) {
            owned |= sql.is_owned_by_cube();
        }
        owned
    }

    fn get_switch_values(&self) -> Option<Vec<String>> {
        if let CaseSwitchItem::Member(member) = &self.switch {
            if let Ok(switch_dim) = member.peel_refs().as_dimension() {
                if switch_dim.is_switch() {
                    return Some(switch_dim.values().to_vec());
                }
            }
        }
        None
    }

    pub fn get_else_values(&self) -> Option<Vec<String>> {
        if let Some(mut switch_values) = self.get_switch_values() {
            switch_values.retain(|v| !self.items.iter().any(|itm| v == &itm.value));
            Some(switch_values)
        } else {
            None
        }
    }

    fn remove_unreachable_branches(&mut self) {
        if let Some(switch_values) = self.get_switch_values() {
            self.items.retain(|itm| switch_values.contains(&itm.value));
        }
        if let Some(else_values) = self.get_else_values() {
            if else_values.is_empty() {
                self.else_branch = None;
            }
        }
    }

    fn apply_static_filter(&self, filters: &Vec<FilterItem>) -> Option<CaseSwitchDefinition> {
        if let CaseSwitchItem::Member(switch_member) = &self.switch {
            if let Some(values) = find_value_restriction(filters, switch_member) {
                let values = if let Some(values_from_switch) = self.get_switch_values() {
                    values_from_switch
                        .into_iter()
                        .filter(|v| values.contains(v))
                        .collect_vec()
                } else {
                    values
                };
                if !values.is_empty() {
                    let items = self
                        .items
                        .iter()
                        .filter(|itm| values.contains(&itm.value))
                        .cloned()
                        .collect_vec();
                    let all_values_in_case = self.items.iter().map(|itm| &itm.value).collect_vec();
                    let else_branch = if values.iter().all(|v| all_values_in_case.contains(&v)) {
                        None
                    } else {
                        self.else_branch.clone()
                    };
                    return Some(Self {
                        switch: self.switch.clone(),
                        items,
                        else_branch,
                    });
                }
            }
        }
        None
    }
}

/// A `case.when` branch guarded by a QUERY_CONTEXT condition: a JS function the
/// planner runs against the query node, not a row value.
#[derive(Clone)]
pub struct CaseContextWhenItem {
    pub condition: Rc<dyn MemberSql>,
    pub sql: Rc<SqlCall>,
}

symbol_deps! {
    CaseContextWhenItem {
        condition: skip,
        sql: dep,
    }
}

#[derive(Clone)]
pub struct CaseContextDefinition {
    pub items: Vec<CaseContextWhenItem>,
    pub else_sql: Rc<SqlCall>,
}

symbol_deps! {
    CaseContextDefinition {
        items: dep,
        else_sql: dep,
    }
}

impl CaseContextDefinition {
    pub fn try_new(
        cube_id: &CubeId,
        definition: Rc<dyn NativeCaseContextDefinition>,
        compiler: &mut Compiler,
    ) -> Result<Self, CubeError> {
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
        Ok(Self { items, else_sql })
    }

    /// The branch the node described by `query_context` takes: the first condition
    /// that holds, else the `else` branch.
    pub fn resolve(
        &self,
        cube_name: &str,
        query_context: &QueryContextData,
        base_tools: &dyn BaseTools,
    ) -> Result<Rc<SqlCall>, CubeError> {
        for item in self.items.iter() {
            let holds = base_tools.evaluate_query_context_condition(
                item.condition.clone(),
                cube_name.to_string(),
                query_context.clone(),
            )?;
            if holds {
                return Ok(item.sql.clone());
            }
        }
        Ok(self.else_sql.clone())
    }

    fn iter_sql_calls(&self) -> Box<dyn Iterator<Item = &Rc<SqlCall>> + '_> {
        Box::new(
            self.items
                .iter()
                .map(|item| &item.sql)
                .chain(std::iter::once(&self.else_sql)),
        )
    }

    fn is_owned_by_cube(&self) -> bool {
        self.iter_sql_calls().any(|sql| sql.is_owned_by_cube())
    }
}

/// Body of a case-defined member, mapped from the `case` field of
/// the data-model definition.
///
/// - `Case` — classic `CASE WHEN condition THEN label ELSE label END`.
/// - `CaseSwitch` — switch-style `CASE switch WHEN value THEN sql
///   ELSE sql END`. `switch` may resolve to a direct reference to
///   another dimension (typically a `type: switch` dimension whose
///   `values` drive the branches).
/// - `CaseContext` — a branch per QUERY_CONTEXT condition, chosen by the
///   query node the member is computed in; it renders only once resolved.
#[derive(Clone)]
pub enum Case {
    Case(CaseDefinition),
    CaseSwitch(CaseSwitchDefinition),
    CaseContext(CaseContextDefinition),
}

impl Case {
    pub fn try_new(
        cube_id: &CubeId,
        definition: CaseVariant,
        compiler: &mut Compiler,
    ) -> Result<Self, CubeError> {
        let res = match definition {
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

                let else_label = match case_definition.else_label()? {
                    Some(else_item) => Some(match else_item.label()? {
                        StringOrSql::String(s) => CaseLabel::String(s.clone()),
                        StringOrSql::MemberSql(sql_struct) => {
                            let sql = compiler.compile_sql_call(&cube_id, sql_struct.sql()?)?;
                            CaseLabel::Sql(sql)
                        }
                    }),
                    None => None,
                };
                Case::Case(CaseDefinition { items, else_label })
            }
            CaseVariant::CaseSwitch(case_definition) => Case::CaseSwitch(
                CaseSwitchDefinition::try_new(cube_id, case_definition.clone(), compiler)?,
            ),
            CaseVariant::CaseContext(case_definition) => Case::CaseContext(
                CaseContextDefinition::try_new(cube_id, case_definition.clone(), compiler)?,
            ),
        };
        Ok(res)
    }

    pub fn case_switch_dimension(&self) -> Option<Rc<MemberSymbol>> {
        if let Case::CaseSwitch(case) = &self {
            if let CaseSwitchItem::Member(member) = &case.switch {
                return Some(member.clone());
            }
        }
        None
    }

    pub fn apply_static_filter(&self, filters: &Vec<FilterItem>) -> Option<Self> {
        match self {
            Case::Case(_) | Case::CaseContext(_) => None,
            Case::CaseSwitch(case) => case
                .apply_static_filter(filters)
                .map(|r| Case::CaseSwitch(r)),
        }
    }
    pub fn is_single_value(&self) -> bool {
        match self {
            Case::Case(_) | Case::CaseContext(_) => false,
            Case::CaseSwitch(case) => case.is_single_value(),
        }
    }

    pub fn iter_sql_calls(&self) -> Box<dyn Iterator<Item = &Rc<SqlCall>> + '_> {
        match self {
            Case::Case(case) => Box::new(case.iter_sql_calls()),
            Case::CaseSwitch(case) => Box::new(case.iter_sql_calls()),
            Case::CaseContext(case) => Box::new(case.iter_sql_calls()),
        }
    }
    pub fn is_owned_by_cube(&self) -> bool {
        match self {
            Case::Case(case) => case.is_owned_by_cube(),
            Case::CaseSwitch(case) => case.is_owned_by_cube(),
            Case::CaseContext(case) => case.is_owned_by_cube(),
        }
    }
}

impl SymbolDeps for Case {
    fn visit_deps(&self, visitor: &mut dyn DepVisitor) -> ControlFlow<()> {
        match self {
            Case::Case(def) => def.visit_deps(visitor),
            Case::CaseSwitch(def) => def.visit_deps(visitor),
            Case::CaseContext(def) => def.visit_deps(visitor),
        }
    }

    fn visit_deps_mut(&mut self, visitor: &mut dyn DepVisitorMut) -> Result<(), CubeError> {
        match self {
            Case::Case(def) => def.visit_deps_mut(visitor),
            Case::CaseSwitch(def) => def.visit_deps_mut(visitor),
            Case::CaseContext(def) => def.visit_deps_mut(visitor),
        }
    }
}

impl crate::utils::debug::DebugSql for Case {
    fn debug_sql(&self, expand_deps: bool) -> String {
        match self {
            Case::Case(case_def) => {
                let mut result = "CASE\n".to_string();

                for when in &case_def.items {
                    let condition = when.sql.debug_sql(expand_deps);
                    let then = match &when.label {
                        CaseLabel::String(s) => format!("'{}'", s),
                        CaseLabel::Sql(sql) => sql.debug_sql(expand_deps),
                    };
                    result.push_str(&format!("  WHEN {} THEN {}\n", condition, then));
                }

                if let Some(else_label) = &case_def.else_label {
                    let else_sql = match else_label {
                        CaseLabel::String(s) => format!("'{}'", s),
                        CaseLabel::Sql(sql) => sql.debug_sql(expand_deps),
                    };
                    result.push_str(&format!("  ELSE {}\n", else_sql));
                }

                result.push_str("END");
                result
            }
            Case::CaseSwitch(case_switch) => {
                let switch_sql = match &case_switch.switch {
                    CaseSwitchItem::Sql(sql) => sql.debug_sql(expand_deps),
                    CaseSwitchItem::Member(member) => {
                        if expand_deps {
                            member.debug_sql(true)
                        } else {
                            format!("{{{}}}", member.full_name())
                        }
                    }
                };

                let mut result = format!("CASE {}\n", switch_sql);

                for when in &case_switch.items {
                    let then = when.sql.debug_sql(expand_deps);
                    result.push_str(&format!("  WHEN '{}' THEN {}\n", when.value, then));
                }

                match &case_switch.else_branch {
                    Some(CaseSwitchElse::Sql(else_sql)) => {
                        let else_sql_str = else_sql.debug_sql(expand_deps);
                        result.push_str(&format!("  ELSE {}\n", else_sql_str));
                    }
                    Some(CaseSwitchElse::Null) => result.push_str("  ELSE NULL\n"),
                    None => {}
                }

                result.push_str("END");
                result
            }
            Case::CaseContext(case) => {
                let mut result = "CASE QUERY_CONTEXT\n".to_string();
                for (index, when) in case.items.iter().enumerate() {
                    let then = when.sql.debug_sql(expand_deps);
                    result.push_str(&format!("  WHEN context[{}] THEN {}\n", index, then));
                }
                result.push_str(&format!(
                    "  ELSE {}\n",
                    case.else_sql.debug_sql(expand_deps)
                ));
                result.push_str("END");
                result
            }
        }
    }
}
