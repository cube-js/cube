//! A set of join keys that is small enough to send to all workers. It can take a key for one of the
//! set that isn't, but never the other way round.

use datafusion::arrow::array::{ArrayRef, BooleanArray};
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::config::ConfigOptions;
use datafusion::common::hash_utils::{create_hashes, RandomState};
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::physical_expr::expressions::{lit, Literal};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use datafusion::scalar::ScalarValue;
use std::sync::{Arc, LazyLock};

const LANES: usize = 8;
const BLOCK_SIZE: usize = LANES * size_of::<u32>();
/// Those of the Bloom filters in Parquet files.
const SALT: [u32; LANES] = [
    0x47b6137b, 0x44974d91, 0x8824ad5b, 0xa2b7289d, 0x705495c7, 0x2df1424b, 0x9efc4947, 0x5c6bfb31,
];
/// Share of the keys that aren't in any of the sets of a filter, but may pass it.
const MAX_MISTAKES: f64 = 0.1;
/// Share of the bits that are set if there are 8 for each key. About 3% of other keys pass then.
const DENSE: f64 = 0.64;
const FUNCTION: &str = "iceberg_join_keys_contain";
/// The same on all nodes, and not that of the exchange, whose partitions a filter may cover.
static HASHER: LazyLock<RandomState> = LazyLock::new(|| RandomState::with_seed(0x69636562));

/// Has the keys on all sides of the join as hashes. Each sets a bit in every lane of one block.
#[derive(Clone, Debug, PartialEq)]
pub struct Bloom {
    blocks: Vec<[u32; LANES]>,
}

pub fn hash_keys(keys: &[ArrayRef], rows: usize) -> Result<Vec<u64>> {
    let mut hashes = vec![0; rows];
    create_hashes(keys, &*HASHER, &mut hashes)?;
    Ok(hashes)
}

fn bits(hash: u64) -> [u32; LANES] {
    SALT.map(|salt| 1 << ((hash as u32).wrapping_mul(salt) >> 27))
}

/// How dense a set can be if a key passes the filter when it passes the set of any task.
fn max_density(tasks: usize) -> f64 {
    let of_one = 1.0 - (1.0 - MAX_MISTAKES).powf(1.0 / tasks.max(1) as f64);
    // A key passes a set if its bit is set in each lane.
    of_one.powf(1.0 / LANES as f64)
}

impl Bloom {
    /// A set without keys.
    pub fn with_size(bytes: usize) -> Self {
        let blocks = (bytes / BLOCK_SIZE).max(1);
        Self {
            blocks: vec![[0; LANES]; 1 << blocks.ilog2()],
        }
    }

    pub fn insert(&mut self, hashes: &[u64]) {
        let mut last = None;
        for hash in hashes {
            // Rows with the same key often come together.
            if last.replace(hash) == Some(hash) {
                continue;
            }
            let block = self.block(*hash);
            for (lane, bit) in self.blocks[block].iter_mut().zip(bits(*hash)) {
                *lane |= bit;
            }
        }
    }

    /// Adds the keys of a set of the same size.
    pub fn insert_all(&mut self, other: &Self) {
        for (block, other) in self.blocks.iter_mut().zip(&other.blocks) {
            for (lane, bits) in block.iter_mut().zip(other) {
                *lane |= bits;
            }
        }
    }

    fn density(&self) -> f64 {
        let lanes = self.blocks.iter().flatten();
        let bits = lanes.map(|lane| lane.count_ones() as usize).sum::<usize>();
        bits as f64 / (self.blocks.len() * BLOCK_SIZE * 8) as f64
    }

    /// Whether too many other keys would pass after `parts` sets of as many keys are put together.
    /// The filter has such a set of each of the `tasks`.
    pub fn is_too_dense(&self, parts: usize, tasks: usize) -> bool {
        1.0 - (1.0 - self.density()).powf(parts as f64) > max_density(tasks)
    }

    /// The same keys in as little space as they need.
    pub fn shrink(mut self, tasks: usize) -> Self {
        let max_density = max_density(tasks).min(DENSE);
        let mut density = self.density();
        loop {
            // Of two halves that are put together.
            density = 1.0 - (1.0 - density).powi(2);
            if self.blocks.len() == 1 || density > max_density {
                return self;
            }
            // Keys move to the block that their hash has in a smaller set.
            let half = self.blocks.split_off(self.blocks.len() / 2);
            self.insert_all(&Self { blocks: half });
        }
    }

    fn block(&self, hash: u64) -> usize {
        (hash >> 32) as usize & (self.blocks.len() - 1)
    }

    pub fn contains(&self, hash: u64) -> bool {
        let block = self.blocks[self.block(hash)].iter();
        let missing = block
            .zip(bits(hash))
            .fold(0, |m, (lane, bit)| m | (bit & !lane));
        missing == 0
    }

    fn to_bytes(&self) -> Vec<u8> {
        let lanes = self.blocks.iter().flatten();
        lanes.flat_map(|lane| lane.to_le_bytes()).collect()
    }

    fn from_bytes(bytes: &[u8]) -> Option<Self> {
        let (lanes, rest) = bytes.as_chunks::<4>();
        let lanes = lanes.iter().map(|lane| u32::from_le_bytes(*lane));
        let lanes = lanes.collect::<Vec<_>>();
        let (blocks, other) = lanes.as_chunks::<LANES>();
        let is_valid = rest.is_empty() && other.is_empty() && blocks.len().is_power_of_two();
        is_valid.then(|| Self {
            blocks: blocks.to_vec(),
        })
    }
}

/// Whether the values of `keys` are in the set. A function, because workers can exchange those with
/// their arguments, but not expressions of this crate.
pub fn is_in_bloom(
    bloom: &Bloom,
    keys: Vec<Arc<dyn PhysicalExpr>>,
    config: Arc<ConfigOptions>,
) -> Arc<dyn PhysicalExpr> {
    let mut args = vec![lit(ScalarValue::Binary(Some(bloom.to_bytes())))];
    args.extend(keys);
    Arc::new(ScalarFunctionExpr::new(
        FUNCTION,
        bloom_function(),
        args,
        Arc::new(Field::new(FUNCTION, DataType::Boolean, true)),
        config,
    ))
}

/// The keys and the set, if the expression is of this kind.
pub fn as_bloom(expr: &Arc<dyn PhysicalExpr>) -> Option<(Vec<Arc<dyn PhysicalExpr>>, Bloom)> {
    let function = expr.downcast_ref::<ScalarFunctionExpr>()?;
    if function.name() != FUNCTION {
        return None;
    }
    let (bloom, keys) = function.args().split_first()?;
    match bloom.downcast_ref::<Literal>()?.value() {
        ScalarValue::Binary(Some(bytes)) => Some((keys.to_vec(), Bloom::from_bytes(bytes)?)),
        _ => None,
    }
}

/// Has to be known to every node that runs parts of queries.
pub fn bloom_function() -> Arc<ScalarUDF> {
    static UDF: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| {
        Arc::new(ScalarUDF::new_from_impl(ContainsKeys {
            signature: Signature::variadic_any(Volatility::Immutable),
        }))
    });
    UDF.clone()
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct ContainsKeys {
    signature: Signature,
}

impl ScalarUDFImpl for ContainsKeys {
    fn name(&self) -> &str {
        FUNCTION
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let invalid = || DataFusionError::Execution(format!("Invalid arguments of {}", FUNCTION));
        let (bloom, keys) = args.args.split_first().ok_or_else(invalid)?;
        let ColumnarValue::Scalar(ScalarValue::Binary(Some(bytes))) = bloom else {
            return Err(invalid());
        };
        let bloom = Bloom::from_bytes(bytes).ok_or_else(invalid)?;
        let keys = keys.iter().map(|key| key.to_array(args.number_rows));
        let keys = keys.collect::<Result<Vec<_>>>()?;
        let hashes = hash_keys(&keys, args.number_rows)?;
        let found = hashes.into_iter().map(|hash| bloom.contains(hash));
        let found = BooleanArray::from_iter(found.map(Some));
        Ok(ColumnarValue::Array(Arc::new(found)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Int64Array, StringArray};

    #[test]
    fn a_set_has_all_of_its_keys() {
        for count in [0, 1, 1000, 100_000] {
            let ids = |from: i64| {
                let ids = from..from + count;
                let names = StringArray::from_iter_values(ids.clone().map(|n| n.to_string()));
                let ids = Int64Array::from_iter_values(ids);
                hash_keys(&[Arc::new(ids), Arc::new(names)], count as usize).unwrap()
            };
            let mut bloom = Bloom::with_size(1 << 20);
            let (first, second) = (ids(0), ids(0));
            let (first, second) = (first.split_at(count as usize / 3).0, &second[..]);
            let mut other = bloom.clone();
            bloom.insert(first);
            other.insert(second);
            bloom.insert_all(&other);
            assert!(!bloom.is_too_dense(1, 1));
            let bloom = bloom.shrink(1);
            let size = bloom.to_bytes().len();
            assert!(size <= 4 * count as usize + 32, "{} for {}", size, count);
            let bloom = Bloom::from_bytes(&bloom.to_bytes()).unwrap();
            assert!(ids(0).into_iter().all(|hash| bloom.contains(hash)));
            let others = ids(count).into_iter().filter(|hash| bloom.contains(*hash));
            assert!(others.count() as i64 <= count / 20);
        }
        let mut small = Bloom::with_size(1000);
        assert_eq!(small.to_bytes().len(), 512);
        let ids = Int64Array::from_iter_values(0..10_000);
        small.insert(&hash_keys(&[Arc::new(ids)], 10_000).unwrap());
        assert!(small.is_too_dense(1, 1));
        assert_eq!(Bloom::from_bytes(&[0; 33]), None);
        assert_eq!(Bloom::from_bytes(&[0; 96]), None);
    }
    #[test]
    fn sets_of_many_tasks_are_exact_enough() {
        let of_task = |task: i64| {
            let ids = Int64Array::from_iter_values(task * 1000..(task + 1) * 1000);
            hash_keys(&[Arc::new(ids)], 1000).unwrap()
        };
        let sets = (0..32).map(|task| {
            let mut bloom = Bloom::with_size(1 << 20);
            bloom.insert(&of_task(task));
            assert!(!bloom.is_too_dense(1, 32));
            bloom.shrink(32)
        });
        let sets = sets.collect::<Vec<_>>();
        let others = (100..200).flat_map(of_task);
        let passed = others.filter(|hash| sets.iter().any(|set| set.contains(*hash)));
        assert!(passed.count() < 12_000);
        // Good enough for one task, but not for many.
        let mut bloom = Bloom::with_size(1024);
        bloom.insert(&of_task(0));
        assert!(!bloom.is_too_dense(1, 1));
        assert!(bloom.is_too_dense(1, 32));
        assert!(bloom.is_too_dense(4, 1));
    }
}
