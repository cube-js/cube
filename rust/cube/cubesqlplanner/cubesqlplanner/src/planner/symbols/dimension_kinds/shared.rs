use super::super::common::DimensionType;
use super::super::deps::{DepVisitor, DepVisitorMut, SymbolDeps};
use cubenativeutils::CubeError;
use std::ops::ControlFlow;

/// A view dimension without SQL of its own: in each include it stands for the
/// dimension that include remaps it to, so planning replaces it before rendering.
#[derive(Clone)]
pub struct SharedDimension {
    dimension_type: DimensionType,
}

impl SymbolDeps for SharedDimension {
    fn visit_deps(&self, _visitor: &mut dyn DepVisitor) -> ControlFlow<()> {
        ControlFlow::Continue(())
    }

    fn visit_deps_mut(&mut self, _visitor: &mut dyn DepVisitorMut) -> Result<(), CubeError> {
        Ok(())
    }
}

impl SharedDimension {
    pub fn new(dimension_type: DimensionType) -> Self {
        Self { dimension_type }
    }

    pub fn dimension_type(&self) -> &DimensionType {
        &self.dimension_type
    }
}
