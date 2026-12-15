mod location;
mod references;

use crate::planner::{Compiler, MemberSymbol, ModelCubes};
use crate::test_fixtures::cube_bridge::{MockBaseTools, MockSchema, MockSecurityContext};
use chrono_tz::Tz;
use std::collections::HashMap;
use std::rc::Rc;

/// A compiled fixture model, handing out symbols the way the planner's
/// compiler builds them for every other layer.
pub struct Model {
    compiler: Compiler,
}

impl Model {
    pub fn base() -> Self {
        Self::new("contract/symbols/base.yaml", None)
    }

    /// The base model compiled for a query that overrides member aliases.
    pub fn base_with_aliases(overrides: &[(&str, &str)]) -> Self {
        let member_to_alias = overrides
            .iter()
            .map(|(member, alias)| (member.to_string(), alias.to_string()))
            .collect::<HashMap<_, _>>();
        Self::new("contract/symbols/base.yaml", Some(member_to_alias))
    }

    fn new(fixture: &str, member_to_alias: Option<HashMap<String, String>>) -> Self {
        let evaluator = MockSchema::from_yaml_file(fixture).create_evaluator();
        let compiler = Compiler::new(
            ModelCubes::new(evaluator),
            Rc::new(MockBaseTools::default()),
            Rc::new(MockSecurityContext),
            Tz::UTC,
            member_to_alias,
            None,
        );
        Self { compiler }
    }

    /// A dimension (with an optional granularity suffix), measure or segment.
    pub fn member(&mut self, path: &str) -> Rc<MemberSymbol> {
        self.compiler
            .add_auto_resolved_member_evaluator(path.to_string())
            .unwrap_or_else(|e| panic!("{path} does not compile: {}", e.message))
    }
}

/// A symbol as `Variant("full_name")`, so a table shows which kind of symbol
/// an answer is, not only its name.
pub fn sym(symbol: &Rc<MemberSymbol>) -> String {
    format!("{symbol:?}")
}
