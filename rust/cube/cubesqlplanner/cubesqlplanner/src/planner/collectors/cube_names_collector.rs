use crate::planner::{CubeId, CubeRef, MemberSymbol, TraversalVisitor};
use cubenativeutils::CubeError;
use std::collections::HashSet;
use std::rc::Rc;

pub struct CubeNamesCollector {
    names: HashSet<CubeId>,
}

impl CubeNamesCollector {
    pub fn new() -> Self {
        Self {
            names: HashSet::new(),
        }
    }

    pub fn extract_result(self) -> Vec<CubeId> {
        self.names.into_iter().collect()
    }
}

impl TraversalVisitor for CubeNamesCollector {
    type State = ();
    fn on_node_traverse(
        &mut self,
        node: &Rc<MemberSymbol>,
        _: &Self::State,
    ) -> Result<Option<Self::State>, CubeError> {
        match node.as_ref() {
            MemberSymbol::Dimension(e) => {
                if !e.is_view() {
                    let path = node.path();
                    if !path.is_empty() {
                        for p in path {
                            self.names.insert(p.clone());
                        }
                    } else {
                        self.names.insert(e.cube_id().clone());
                    }
                }
                if e.is_sub_query() {
                    return Ok(None);
                }
            }
            MemberSymbol::TimeDimension(e) => return self.on_node_traverse(e.base_symbol(), &()),
            MemberSymbol::Measure(e) => {
                if !e.is_view() {
                    let path = node.path();
                    if !path.is_empty() {
                        for p in path {
                            self.names.insert(p.clone());
                        }
                    } else {
                        self.names.insert(e.cube_id().clone());
                    }
                }
            }
            MemberSymbol::MemberExpression(_)
            | MemberSymbol::Ref(_)
            | MemberSymbol::SharedDimension(_) => {}
        };
        Ok(Some(()))
    }

    fn on_cube_ref(&mut self, cube_ref: &CubeRef, _state: &Self::State) -> Result<(), CubeError> {
        if let CubeRef::Name(symbol) = cube_ref {
            for p in symbol.path() {
                self.names.insert(p.clone());
            }
        }
        Ok(())
    }
}

pub fn collect_cube_names(node: &Rc<MemberSymbol>) -> Result<Vec<CubeId>, CubeError> {
    let mut visitor = CubeNamesCollector::new();
    visitor.apply(node, &())?;
    Ok(visitor.extract_result())
}

pub fn collect_cube_names_from_symbols(
    nodes: &Vec<Rc<MemberSymbol>>,
) -> Result<Vec<CubeId>, CubeError> {
    let mut visitor = CubeNamesCollector::new();
    for node in nodes {
        visitor.apply(node, &())?;
    }
    Ok(visitor.extract_result())
}
