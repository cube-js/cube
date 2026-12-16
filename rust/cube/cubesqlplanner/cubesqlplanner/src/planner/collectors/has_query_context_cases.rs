use crate::planner::symbols::Case;
use crate::planner::{MemberSymbol, TraversalVisitor};
use cubenativeutils::CubeError;
use std::rc::Rc;

#[derive(Default)]
struct HasQueryContextCasesCollector {
    found: bool,
}

impl TraversalVisitor for HasQueryContextCasesCollector {
    type State = ();
    fn on_node_traverse(
        &mut self,
        node: &Rc<MemberSymbol>,
        _: &Self::State,
    ) -> Result<Option<Self::State>, CubeError> {
        if let MemberSymbol::Measure(measure) = node.as_ref() {
            if let Some(Case::CaseContext(_)) = measure.case() {
                self.found = true;
            }
        }
        Ok((!self.found).then_some(()))
    }
}

/// Whether `node` or any member it depends on is a QUERY_CONTEXT case.
pub fn has_query_context_cases(node: &Rc<MemberSymbol>) -> Result<bool, CubeError> {
    let mut collector = HasQueryContextCasesCollector::default();
    collector.apply(node, &())?;
    Ok(collector.found)
}
