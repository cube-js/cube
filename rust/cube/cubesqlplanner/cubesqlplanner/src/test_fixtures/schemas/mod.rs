use crate::planner::{Compiler, ModelCubes};
use crate::test_fixtures::cube_bridge::{MockBaseTools, MockCubeEvaluator, MockSecurityContext};
use chrono_tz::Tz;
use std::collections::HashMap;
use std::rc::Rc;

/// Helper struct that bundles together a Compiler with its dependencies for testing
pub struct TestCompiler {
    pub compiler: Compiler,
}

impl TestCompiler {
    /// Create a new TestCompiler from a MockCubeEvaluator
    pub fn new(evaluator: Rc<MockCubeEvaluator>) -> Self {
        Self::new_with_timezone(evaluator, Tz::UTC)
    }

    /// Create a new TestCompiler with a specific timezone
    pub fn new_with_timezone(evaluator: Rc<MockCubeEvaluator>, timezone: Tz) -> Self {
        Self::new_with_options(evaluator, timezone, None)
    }

    /// Create a new TestCompiler for a query that overrides member aliases
    pub fn new_with_member_to_alias(
        evaluator: Rc<MockCubeEvaluator>,
        member_to_alias: HashMap<String, String>,
    ) -> Self {
        Self::new_with_options(evaluator, Tz::UTC, Some(member_to_alias))
    }

    fn new_with_options(
        evaluator: Rc<MockCubeEvaluator>,
        timezone: Tz,
        member_to_alias: Option<HashMap<String, String>>,
    ) -> Self {
        let base_tools = Rc::new(MockBaseTools::default());
        let security_context = Rc::new(MockSecurityContext);
        let compiler = Compiler::new(
            ModelCubes::new(evaluator),
            base_tools,
            security_context,
            timezone,
            member_to_alias,
            None,
        );

        Self { compiler }
    }
}
