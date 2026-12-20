mod cube_binding;
mod dependencies;
mod dimensions;
mod measure_semantics;
mod multi_stage;
mod references;
mod time_dimensions;
mod transforms;

use crate::planner::state::State;
use crate::planner::symbols::{AggregateWrap, MeasureKind, MeasureRenderModifier};
use crate::planner::{Case, Compiler, MemberSymbol};
use crate::test_fixtures::cube_bridge::{MockCubeEvaluator, MockSchema};
use crate::test_fixtures::schemas::TestCompiler;
use crate::test_fixtures::test_utils::TestContext;
use std::collections::HashMap;
use std::rc::Rc;

/// A compiled fixture model, handing out symbols the way the planner's
/// compiler builds them for every other layer.
pub struct Model {
    compiler: Compiler,
}

impl Model {
    /// Compiles `contract/symbols/<fixture>.yaml`.
    pub fn new(fixture: &str) -> Self {
        Self::from(TestCompiler::new(evaluator(fixture)))
    }

    /// The fixture compiled for a query that overrides member aliases.
    pub fn with_aliases(fixture: &str, overrides: &[(&str, &str)]) -> Self {
        let member_to_alias = overrides
            .iter()
            .map(|(member, alias)| (member.to_string(), alias.to_string()))
            .collect::<HashMap<_, _>>();
        Self::from(TestCompiler::new_with_member_to_alias(
            evaluator(fixture),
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

/// A fixture compiled inside a query's planning state, for the methods that
/// compile more on demand or read the query's timezone. Unlike `Model`, the
/// fixture builds a join graph, so a cube with joins needs a primary key.
pub struct QueryModel {
    context: TestContext,
}

impl QueryModel {
    pub fn new(fixture: &str) -> Self {
        Self {
            context: TestContext::new(MockSchema::from_yaml_file(&fixture_path(fixture)))
                .unwrap_or_else(|e| panic!("{fixture} does not load: {}", e.message)),
        }
    }

    pub fn member(&self, path: &str) -> Rc<MemberSymbol> {
        self.context
            .create_symbol(path)
            .unwrap_or_else(|e| panic!("{path} does not compile: {}", e.message))
    }

    pub fn state(&self) -> &Rc<State> {
        self.context.query_tools()
    }

    pub fn context(&self) -> &TestContext {
        &self.context
    }
}

/// A symbol as `Variant("full_name")`, so a table shows which kind of symbol
/// an answer is, not only its name.
pub fn sym(symbol: &Rc<MemberSymbol>) -> String {
    format!("{symbol:?}")
}

/// A measure kind as its measure type and the aggregate it renders with, so
/// a table tells a count from its distinct form without matching on variants.
pub fn kind(kind: &MeasureKind) -> String {
    format!(
        "{} · {}",
        kind.measure_type_str(),
        wrap(&kind.aggregate_wrap())
    )
}

pub fn wrap(wrap: &AggregateWrap) -> String {
    match wrap {
        AggregateWrap::PassThrough => "as is".to_string(),
        AggregateWrap::Function(function) => format!("{function}()"),
        AggregateWrap::CountDistinct => "count distinct".to_string(),
        AggregateWrap::CountDistinctApprox => "approx count distinct".to_string(),
        AggregateWrap::CountDistinctApproxState => "approx state".to_string(),
    }
}

/// Symbols as `sym` shows them, in the order given.
pub fn syms(symbols: &[Rc<MemberSymbol>]) -> Vec<String> {
    symbols.iter().map(sym).collect()
}

pub fn opt_syms(symbols: &Option<Vec<Rc<MemberSymbol>>>) -> Option<Vec<String>> {
    symbols.as_deref().map(syms)
}

pub fn strings(values: &[&str]) -> Vec<String> {
    values.iter().map(|v| v.to_string()).collect()
}

pub fn owned(s: Option<&str>) -> Option<String> {
    s.map(str::to_string)
}

pub fn modifier_name(modifier: &MeasureRenderModifier) -> &'static str {
    match modifier {
        MeasureRenderModifier::RawValue => "RawValue",
        MeasureRenderModifier::UngroupedFinal => "UngroupedFinal",
        MeasureRenderModifier::RollingMerge => "RollingMerge",
        MeasureRenderModifier::MultiStageRank { .. } => "MultiStageRank",
        MeasureRenderModifier::MultiStageWindow { .. } => "MultiStageWindow",
    }
}

pub fn case_form(case: &Case) -> &'static str {
    match case {
        Case::Case(_) => "case",
        Case::CaseSwitch(_) => "case switch",
        Case::CaseContext(_) => "case context",
    }
}

fn evaluator(fixture: &str) -> Rc<MockCubeEvaluator> {
    MockSchema::from_yaml_file(&fixture_path(fixture)).create_evaluator()
}

fn fixture_path(fixture: &str) -> String {
    format!("contract/symbols/{fixture}.yaml")
}
