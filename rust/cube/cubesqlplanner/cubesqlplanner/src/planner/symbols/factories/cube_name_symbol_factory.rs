use crate::cube_bridge::evaluator::CubeEvaluator;
use crate::planner::symbols::CubeNameSymbol;
use crate::planner::{Compiler, CubeId};
use cubenativeutils::CubeError;
use std::rc::Rc;

pub struct CubeNameSymbolFactory {
    cube_id: CubeId,
    path: Vec<CubeId>,
}

impl CubeNameSymbolFactory {
    pub fn try_new(
        cube_id: &CubeId,
        _cube_evaluator: Rc<dyn CubeEvaluator>,
        path: Vec<CubeId>,
    ) -> Result<Self, CubeError> {
        //TODO check that cube exists
        Ok(Self {
            cube_id: cube_id.clone(),
            path,
        })
    }
}

impl CubeNameSymbolFactory {
    pub fn build(self, _compiler: &mut Compiler) -> Result<Rc<CubeNameSymbol>, CubeError> {
        let Self { cube_id, path } = self;
        Ok(CubeNameSymbol::new(cube_id, path))
    }
}
