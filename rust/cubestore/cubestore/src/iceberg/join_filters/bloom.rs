//! A set of join keys that is small enough to send to all workers. It can take a key for one of the
//! set that isn't, but never the other way round.

use datafusion::arrow::array::{ArrayRef, BooleanArray};
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::config::ConfigOptions;
use datafusion::common::hash_utils::create_hashes;
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::physical_expr::expressions::{lit, Literal};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use datafusion::physical_plan::repartition::REPARTITION_RANDOM_STATE;
use datafusion::scalar::ScalarValue;
use std::sync::{Arc, LazyLock};

const LANES: usize = 8;
const BLOCK_SIZE: usize = LANES * size_of::<u32>();
/// Those of the Bloom filters in Parquet files.
const SALT: [u32; LANES] = [
    0x47b6137b, 0x44974d91, 0x8824ad5b, 0xa2b7289d, 0x705495c7, 0x2df1424b, 0x9efc4947, 0x5c6bfb31,
];
/// Share of the keys that aren't in any of the sets of a filter, but may pass it. To drop three of
/// four rows still saves much more, as they don't move to the join, than the check of all takes.
const MAX_MISTAKES: f64 = 0.25;
/// Share of the bits that are set if there are 8 for each key. About 3% of other keys pass then.
const DENSE: f64 = 0.64;
/// Far more than an exchange has. A list of them is made for each filter.
const MAX_PARTITIONS: u64 = 1 << 20;
const FUNCTION: &str = "iceberg_join_keys_contain";

/// The partitions of an exchange that one task reads: from `first` to before `end`, of `all`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Share {
    first: u64,
    end: u64,
    all: u64,
}

impl Share {
    /// Has every key.
    pub const WHOLE: Self = Self {
        first: 0,
        end: 1,
        all: 1,
    };

    pub fn of_task(task: usize, tasks: usize, partitions: usize) -> Self {
        let all = tasks.saturating_mul(partitions) as u64;
        if tasks <= 1 || !(1..=MAX_PARTITIONS).contains(&all) {
            return Self::WHOLE;
        }
        Self {
            first: (task * partitions) as u64,
            end: ((task + 1) * partitions) as u64,
            all,
        }
    }

    /// The partition that a key is in.
    pub fn partition(hash: u64, all: usize) -> usize {
        (hash % all as u64) as usize
    }

    /// How many partitions the exchange has.
    pub fn all(&self) -> usize {
        self.all as usize
    }

    pub fn has_partition(&self, partition: usize) -> bool {
        (self.first..self.end).contains(&(partition as u64))
    }

    fn has(&self, hash: u64) -> bool {
        self.has_partition(Self::partition(hash, self.all()))
    }
}

/// Has the keys on all sides of the join as hashes. Each sets a bit in every lane of one block.
#[derive(Clone, Debug, PartialEq)]
pub struct Bloom {
    /// No other keys are in the set. A key has to be looked up only in the set of the task that
    /// the exchange would send it to, not in those of all tasks.
    share: Share,
    blocks: Vec<[u32; LANES]>,
}

/// The hashes by which an exchange divides rows between tasks.
pub fn hash_keys(keys: &[ArrayRef], rows: usize) -> Result<Vec<u64>> {
    let mut hashes = vec![0; rows];
    create_hashes(keys, REPARTITION_RANDOM_STATE.random_state(), &mut hashes)?;
    Ok(hashes)
}

/// Those of the keys in one partition have the same remainder, so their bits would not be spread
/// evenly.
fn mix(hash: u64) -> u64 {
    let hash = (hash ^ (hash >> 33)).wrapping_mul(0xff51afd7ed558ccd);
    let hash = (hash ^ (hash >> 33)).wrapping_mul(0xc4ceb9fe1a85ec53);
    hash ^ (hash >> 33)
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
    /// A set without keys, for those of a share.
    pub fn with_size(bytes: usize, share: Share) -> Self {
        let blocks = (bytes / BLOCK_SIZE).max(1);
        Self {
            share,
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
            if !self.share.has(*hash) {
                // The rows came here in another way than expected.
                self.share = Share::WHOLE;
            }
            let hash = mix(*hash);
            let block = self.block(hash);
            for (lane, bit) in self.blocks[block].iter_mut().zip(bits(hash)) {
                *lane |= bit;
            }
        }
    }

    /// Adds the keys of a set of the same size.
    pub fn insert_all(&mut self, other: &Self) {
        if self.share != other.share {
            self.share = Share::WHOLE;
        }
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
        1.0 - (1.0 - self.density()).powf(parts as f64) > max_density(self.lookups(tasks))
    }

    /// In how many sets a key is looked up.
    fn lookups(&self, tasks: usize) -> usize {
        match self.share {
            Share::WHOLE => tasks,
            _ => 1,
        }
    }

    pub fn share(&self) -> Share {
        self.share
    }

    pub fn size(&self) -> usize {
        self.blocks.len() * BLOCK_SIZE
    }

    /// The same keys in as little space as they need.
    pub fn shrink(mut self, tasks: usize) -> Self {
        let max_density = max_density(self.lookups(tasks)).min(DENSE);
        let mut density = self.density();
        loop {
            // Of two halves that are put together.
            density = 1.0 - (1.0 - density).powi(2);
            if self.blocks.len() == 1 || density > max_density {
                return self;
            }
            self.halve();
        }
    }

    /// Moves keys to the block that their hash has in a set of half the size.
    fn halve(&mut self) {
        let blocks = self.blocks.split_off(self.blocks.len() / 2);
        let share = self.share;
        self.insert_all(&Self { share, blocks });
    }

    /// Makes it smaller, however dense it gets, if keys have to be looked up in the sets of all
    /// tasks.
    pub fn limit_whole(&mut self, bytes: usize) {
        while self.share == Share::WHOLE && self.size() > bytes && self.blocks.len() > 1 {
            self.halve();
        }
    }

    fn block(&self, hash: u64) -> usize {
        (hash >> 32) as usize & (self.blocks.len() - 1)
    }

    pub fn contains(&self, hash: u64) -> bool {
        self.share.has(hash) && self.contains_own(hash)
    }

    /// The same for a key that is known to be in the share.
    pub fn contains_own(&self, hash: u64) -> bool {
        let hash = mix(hash);
        let block = self.blocks[self.block(hash)].iter();
        let missing = block
            .zip(bits(hash))
            .fold(0, |m, (lane, bit)| m | (bit & !lane));
        missing == 0
    }

    fn to_bytes(&self) -> Vec<u8> {
        let share = [self.share.first, self.share.end, self.share.all];
        let mut bytes = Vec::with_capacity(size_of_val(&share) + self.size());
        bytes.extend(share.iter().flat_map(|n| n.to_le_bytes()));
        let lanes = self.blocks.iter().flatten();
        bytes.extend(lanes.flat_map(|lane| lane.to_le_bytes()));
        bytes
    }

    fn from_bytes(bytes: &[u8]) -> Option<Self> {
        let (share, bytes) = bytes.split_first_chunk::<24>()?;
        let (share, _) = share.as_chunks::<8>();
        let [first, end, all] = share else {
            return None;
        };
        let share = Share {
            first: u64::from_le_bytes(*first),
            end: u64::from_le_bytes(*end),
            all: u64::from_le_bytes(*all),
        };
        let (lanes, rest) = bytes.as_chunks::<4>();
        let lanes = lanes.iter().map(|lane| u32::from_le_bytes(*lane));
        let lanes = lanes.collect::<Vec<_>>();
        let (blocks, other) = lanes.as_chunks::<LANES>();
        let is_valid = rest.is_empty()
            && other.is_empty()
            && blocks.len().is_power_of_two()
            && share.end <= share.all
            && (1..=MAX_PARTITIONS).contains(&share.all);
        is_valid.then(|| Self {
            share,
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
            let mut bloom = Bloom::with_size(1 << 20, Share::WHOLE);
            let (first, second) = (ids(0), ids(0));
            let (first, second) = (first.split_at(count as usize / 3).0, &second[..]);
            let mut other = bloom.clone();
            bloom.insert(first);
            other.insert(second);
            bloom.insert_all(&other);
            assert!(!bloom.is_too_dense(1, 1));
            let bloom = bloom.shrink(1);
            let size = bloom.to_bytes().len();
            assert!(
                size <= 4 * count as usize + 24 + 32,
                "{} for {}",
                size,
                count
            );
            let bloom = Bloom::from_bytes(&bloom.to_bytes()).unwrap();
            assert!(ids(0).into_iter().all(|hash| bloom.contains(hash)));
            let others = ids(count).into_iter().filter(|hash| bloom.contains(*hash));
            assert!(others.count() as i64 <= count / 20);
        }
        let mut small = Bloom::with_size(1000, Share::WHOLE);
        assert_eq!(small.to_bytes().len(), 24 + 512);
        let ids = Int64Array::from_iter_values(0..10_000);
        small.insert(&hash_keys(&[Arc::new(ids)], 10_000).unwrap());
        assert!(small.is_too_dense(1, 1));
        let bytes = small.to_bytes();
        assert!(Bloom::from_bytes(&bytes).is_some());
        assert_eq!(Bloom::from_bytes(&bytes[..10]), None);
        assert_eq!(Bloom::from_bytes(&bytes[..24 + 33]), None);
        assert_eq!(Bloom::from_bytes(&bytes[..24 + 96]), None);
        // No partitions.
        assert_eq!(Bloom::from_bytes(&[0; 24 + 32]), None);
    }
    #[test]
    fn sets_of_many_tasks_are_exact_enough() {
        let of_task = |task: i64| {
            let ids = Int64Array::from_iter_values(task * 1000..(task + 1) * 1000);
            hash_keys(&[Arc::new(ids)], 1000).unwrap()
        };
        let sets = (0..32).map(|task| {
            let mut bloom = Bloom::with_size(1 << 20, Share::WHOLE);
            bloom.insert(&of_task(task));
            assert!(!bloom.is_too_dense(1, 32));
            bloom.shrink(32)
        });
        let sets = sets.collect::<Vec<_>>();
        let others = (100..200).flat_map(of_task);
        let passed = others.filter(|hash| sets.iter().any(|set| set.contains(*hash)));
        assert!(passed.count() < 27_000);
        // Good enough for one task, but not for many.
        let mut bloom = Bloom::with_size(1024, Share::WHOLE);
        bloom.insert(&of_task(0));
        assert!(!bloom.is_too_dense(1, 1));
        assert!(bloom.is_too_dense(1, 32));
        assert!(bloom.is_too_dense(4, 1));
    }

    #[test]
    fn keys_are_looked_up_in_the_set_of_their_task() {
        let hashes = |ids: std::ops::Range<i64>| {
            let count = ids.end - ids.start;
            let ids = Int64Array::from_iter_values(ids);
            hash_keys(&[Arc::new(ids)], count as usize).unwrap()
        };
        let (keys, others) = (hashes(0..40_000), hashes(40_000..80_000));
        let sets = (0..5).map(|task| {
            let share = Share::of_task(task, 5, 3);
            let own = keys.iter().copied().filter(|hash| share.has(*hash));
            let mut bloom = Bloom::with_size(8 << 10, share);
            bloom.insert(&own.collect::<Vec<_>>());
            assert_eq!(bloom.share(), share);
            // Would be too dense if keys were looked up in all of them.
            assert!(!bloom.is_too_dense(1, 5));
            let bytes = bloom.shrink(5).to_bytes();
            Bloom::from_bytes(&bytes).unwrap()
        });
        let sets = sets.collect::<Vec<_>>();
        let found = |hash: &u64| sets.iter().filter(|set| set.contains(*hash)).count();
        assert!(keys.iter().all(|hash| found(hash) == 1));
        let mistakes = others.iter().filter(|hash| found(hash) > 0).count();
        assert!(mistakes < 4_000, "{}", mistakes);

        // A key of another task came here.
        let mut whole = sets[0].clone();
        whole.insert(&keys);
        assert_eq!(whole.share(), Share::WHOLE);
        assert!(keys.iter().all(|hash| whole.contains(*hash)));
        assert!(whole.is_too_dense(1, 5));
        let mut merged = sets[1].clone();
        merged.insert_all(&sets[2]);
        assert_eq!(merged.share(), Share::WHOLE);
        let is_own = |hash: &&u64| sets[1].share.has(**hash) || sets[2].share.has(**hash);
        assert!(keys
            .iter()
            .filter(is_own)
            .all(|hash| merged.contains(*hash)));
        merged.limit_whole(1 << 10);
        assert_eq!(merged.size(), 1 << 10);
        assert!(keys
            .iter()
            .filter(is_own)
            .all(|hash| merged.contains(*hash)));
    }
}
