use super::common::CompiledMemberPath;
use super::deps::{DepVisitor, DepVisitorMut, SymbolDeps};
use super::{MemberSymbol, RefSymbol};
use crate::utils::debug::DebugSql;
use cubenativeutils::CubeError;
use std::ops::ControlFlow;
use std::rc::Rc;

/// A view dimension without SQL of its own: in each include it stands for the
/// dimension that include remaps it to, so planning replaces it before rendering.
#[derive(Clone)]
pub struct SharedDimensionSymbol {
    compiled_path: CompiledMemberPath,
    dimension_type: String,
}

// No SQL, so no dependencies: it reads only what a remap replaces it with.
impl SymbolDeps for SharedDimensionSymbol {
    fn visit_deps(&self, _visitor: &mut dyn DepVisitor) -> ControlFlow<()> {
        ControlFlow::Continue(())
    }

    fn visit_deps_mut(&mut self, _visitor: &mut dyn DepVisitorMut) -> Result<(), CubeError> {
        Ok(())
    }
}

impl SharedDimensionSymbol {
    pub fn new(compiled_path: CompiledMemberPath, dimension_type: String) -> Rc<Self> {
        Rc::new(Self {
            compiled_path,
            dimension_type,
        })
    }

    pub fn compiled_path(&self) -> &CompiledMemberPath {
        &self.compiled_path
    }

    pub fn dimension_type(&self) -> &String {
        &self.dimension_type
    }

    /// This dimension, under its own name, standing for `target`.
    pub fn remapped(&self, target: Rc<MemberSymbol>) -> Rc<MemberSymbol> {
        MemberSymbol::new_ref(RefSymbol::new_member(self.compiled_path.clone(), target))
    }
}

impl DebugSql for SharedDimensionSymbol {
    fn debug_sql(&self, _expand_deps: bool) -> String {
        format!("{{SHARED:{}}}", self.compiled_path.full_name())
    }
}
