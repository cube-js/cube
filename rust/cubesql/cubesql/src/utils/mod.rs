use crate::compile::rewrite::rewriter::CubeEGraph;
use datafusion::scalar::ScalarValue;
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    convert::TryInto,
    hash::{Hash, Hasher},
};

pub struct ShaHasher {
    hasher: Sha256,
}

impl Hasher for ShaHasher {
    #[inline]
    fn finish(&self) -> u64 {
        let mut result = [0; 32];
        result.copy_from_slice(&self.hasher.clone().finalize());
        u64::from_le_bytes(result[0..8].try_into().unwrap())
    }

    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        self.hasher.update(bytes);
    }
}

impl ShaHasher {
    pub fn new() -> Self {
        Self {
            hasher: Sha256::new(),
        }
    }

    pub fn take_hasher(self) -> Sha256 {
        self.hasher
    }
}

pub fn egraph_hash(egraph: &CubeEGraph, params: Option<&HashMap<usize, ScalarValue>>) -> [u8; 32] {
    let mut hasher = ShaHasher::new();
    for class in egraph.classes() {
        class.id.hash(&mut hasher);
        class.nodes.len().hash(&mut hasher);
        for node in &class.nodes {
            node.hash(&mut hasher);
        }
    }
    if let Some(params) = params {
        // In index order: the map iterates in an order of its own, and the key must not follow it
        let mut params = params.iter().collect::<Vec<_>>();
        params.sort_unstable_by_key(|(k, _)| **k);
        for (k, v) in params {
            k.hash(&mut hasher);
            v.hash(&mut hasher);
        }
    }
    hasher.take_hasher().finalize().into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compile::{
        rewrite::analysis::LogicalPlanAnalysis,
        test::{get_test_tenant_ctx, rewrite_engine::create_test_postgresql_cube_context},
    };
    use datafusion::physical_plan::planner::DefaultPhysicalPlanner;
    use std::sync::Arc;

    #[tokio::test]
    async fn test_egraph_hash_ignores_params_order() {
        let context = create_test_postgresql_cube_context(get_test_tenant_ctx())
            .await
            .unwrap();
        let egraph = CubeEGraph::new(LogicalPlanAnalysis::new(
            Arc::new(context),
            Arc::new(DefaultPhysicalPlanner::default()),
        ));
        // Every map has a seed of its own, so equal maps iterate in different orders
        let params = || {
            (0..32)
                .map(|i| (i, ScalarValue::Int64(Some(i as i64))))
                .collect::<HashMap<_, _>>()
        };

        let hash = egraph_hash(&egraph, Some(&params()));
        for _ in 0..8 {
            assert_eq!(egraph_hash(&egraph, Some(&params())), hash);
        }
    }
}
