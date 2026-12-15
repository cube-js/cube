mod location;
mod references;

use crate::planner::{Compiler, MemberSymbol};
use crate::test_fixtures::cube_bridge::{MockCubeEvaluator, MockSchema};
use crate::test_fixtures::schemas::TestCompiler;
use std::collections::HashMap;
use std::rc::Rc;

/// A compiled fixture model, handing out symbols the way the planner's
/// compiler builds them for every other layer.
pub struct Model {
    compiler: Compiler,
}

const BASE: &str = "contract/symbols/base.yaml";

impl Model {
    pub fn base() -> Self {
        Self::from(TestCompiler::new(evaluator(BASE)))
    }

    /// The base model compiled for a query that overrides member aliases.
    pub fn base_with_aliases(overrides: &[(&str, &str)]) -> Self {
        let member_to_alias = overrides
            .iter()
            .map(|(member, alias)| (member.to_string(), alias.to_string()))
            .collect::<HashMap<_, _>>();
        Self::from(TestCompiler::new_with_member_to_alias(
            evaluator(BASE),
            member_to_alias,
        ))
    }

    fn from(test_compiler: TestCompiler) -> Self {
        Self {
            compiler: test_compiler.compiler,
        }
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

fn evaluator(fixture: &str) -> Rc<MockCubeEvaluator> {
    MockSchema::from_yaml_file(fixture).create_evaluator()
}
