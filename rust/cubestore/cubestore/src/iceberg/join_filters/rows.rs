//! Drops the rows of batches that don't pass the filters of joins.

use crate::iceberg::join_filters::bloom::{as_bloom, hash_keys, Bloom, Share};
use datafusion::arrow::array::{Array, BooleanArray, RecordBatch};
use datafusion::arrow::buffer::BooleanBuffer;
use datafusion::arrow::compute::{filter_record_batch, or_kleene, prep_null_mask_filter};
use datafusion::common::cast::as_boolean_array;
use datafusion::error::Result;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{BinaryExpr, Literal};
use datafusion::physical_expr::utils::split_conjunction;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::scalar::ScalarValue;
use std::sync::Arc;

/// Rows by which a filter is judged.
const SAMPLE_ROWS: usize = 32 * 1024;
/// How many times as many rows go unfiltered after a sample that most rows passed.
const SKIPPED_SAMPLES: usize = 15;
const MAX_PASS_RATE: f64 = 0.8;

/// Tells the sets that can have a key, by its partition in the exchange.
enum Lookup {
    /// The index of the only one for each partition.
    One(Vec<usize>),
    /// The indexes of all of them.
    Several(Vec<Vec<usize>>),
}

impl Lookup {
    /// Adds a set without keys if some partitions have none.
    fn of(blooms: &mut Vec<Bloom>) -> Self {
        if blooms.is_empty() {
            return Self::One(Vec::new());
        }
        let shares = blooms.iter().map(Bloom::share).collect::<Vec<_>>();
        let all = shares.iter().map(Share::all).max().unwrap_or(0);
        let by_partition = (0..all).map(|partition| {
            let has = |share: &Share| share.all() != all || share.has_partition(partition);
            (0..shares.len()).filter(|i| has(&shares[*i])).collect()
        });
        let by_partition = by_partition.collect::<Vec<Vec<_>>>();
        if by_partition.iter().any(|sets| sets.len() > 1) {
            return Self::Several(by_partition);
        }
        let empty = blooms.len();
        blooms.push(Bloom::with_size(0, Share::WHOLE));
        let sets = by_partition
            .iter()
            .map(|sets| *sets.first().unwrap_or(&empty));
        Self::One(sets.collect())
    }

    /// Scans spend much of their time here, so the usual case has no branches that depend on keys.
    fn find(&self, blooms: &[Bloom], hashes: &[u64]) -> BooleanBuffer {
        match self {
            Self::One(sets) if sets.len() == 1 => {
                let set = &blooms[sets[0]];
                BooleanBuffer::collect_bool(hashes.len(), |row| set.contains_own(hashes[row]))
            }
            Self::One(sets) => BooleanBuffer::collect_bool(hashes.len(), |row| {
                let hash = hashes[row];
                blooms[sets[Share::partition(hash, sets.len())]].contains_own(hash)
            }),
            Self::Several(sets) => BooleanBuffer::collect_bool(hashes.len(), |row| {
                let hash = hashes[row];
                let mut sets = sets[Share::partition(hash, sets.len())].iter();
                sets.any(|set| blooms[*set].contains(hash))
            }),
        }
    }
}

/// Passes the rows that one of its alternatives passes. Each task of a join makes one.
struct RowFilter {
    /// Sets of the values of the same keys.
    blooms: Vec<Bloom>,
    lookup: Lookup,
    keys: Vec<Arc<dyn PhysicalExpr>>,
    others: Vec<Arc<dyn PhysicalExpr>>,
}

impl RowFilter {
    /// `None` if it passes all rows.
    fn of(expr: &Arc<dyn PhysicalExpr>) -> Option<Self> {
        let mut filter = Self {
            blooms: Vec::new(),
            lookup: Lookup::One(Vec::new()),
            keys: Vec::new(),
            others: Vec::new(),
        };
        let mut alternatives = vec![expr];
        while let Some(expr) = alternatives.pop() {
            if let Some(binary) = expr.downcast_ref::<BinaryExpr>() {
                if *binary.op() == Operator::Or {
                    alternatives.extend([binary.right(), binary.left()]);
                    continue;
                }
            }
            if let Some(literal) = expr.downcast_ref::<Literal>() {
                match literal.value() {
                    ScalarValue::Boolean(Some(true)) => return None,
                    _ => continue,
                }
            }
            // The ranges that come with a set tell nothing more.
            let bloom = split_conjunction(expr).into_iter().find_map(as_bloom);
            match bloom {
                Some((keys, bloom)) if filter.blooms.is_empty() || filter.keys == keys => {
                    filter.keys = keys;
                    filter.blooms.push(bloom);
                }
                _ => filter.others.push(expr.clone()),
            }
        }
        filter.lookup = Lookup::of(&mut filter.blooms);
        Some(filter)
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<BooleanArray> {
        let rows = batch.num_rows();
        let mut passed = if self.blooms.is_empty() {
            BooleanArray::from(vec![false; rows])
        } else {
            let keys = self
                .keys
                .iter()
                .map(|k| k.evaluate(batch)?.into_array(rows));
            let hashes = hash_keys(&keys.collect::<Result<Vec<_>>>()?, rows)?;
            BooleanArray::from(self.lookup.find(&self.blooms, &hashes))
        };
        for other in &self.others {
            let other = other.evaluate(batch)?.into_array(rows)?;
            passed = or_kleene(&passed, as_boolean_array(&other)?)?;
        }
        Ok(match passed.nulls() {
            Some(_) => prep_null_mask_filter(&passed),
            None => passed,
        })
    }
}

/// The filters of all joins above a scan.
pub struct RowFilters(Vec<RowFilter>);

impl RowFilters {
    pub fn of(filters: &[Arc<dyn PhysicalExpr>]) -> Self {
        Self(filters.iter().filter_map(RowFilter::of).collect())
    }
}

/// Drops rows in one partition of a scan. Stops using a filter that most rows pass, which costs
/// more than it saves, and tries it again after a while.
#[derive(Default)]
pub struct RowDropper {
    /// None before the first batch.
    filters: Option<Arc<RowFilters>>,
    /// Of each filter.
    samples: Vec<Sample>,
    /// Indexes of the filters. Those that drop the most come first.
    order: Vec<usize>,
}

#[derive(Clone, Default)]
struct Sample {
    seen: usize,
    passed: usize,
    to_skip: usize,
    /// Share of the rows that passed the last time.
    pass_rate: f64,
}

impl RowDropper {
    /// The rows of a batch that pass. `None` if it's all of them, or if some that don't are not
    /// worth to drop.
    pub fn drop_rows(
        &mut self,
        filters: &Arc<RowFilters>,
        batch: &RecordBatch,
    ) -> Result<Option<RecordBatch>> {
        let is_same = |known: &Arc<_>| Arc::ptr_eq(known, filters);
        if !self.filters.as_ref().is_some_and(is_same) {
            self.filters = Some(filters.clone());
            self.samples = vec![Sample::default(); filters.0.len()];
            self.order = (0..filters.0.len()).collect();
        }
        let mut left = None;
        let mut is_sampled = false;
        for index in &self.order {
            let batch = left.as_ref().unwrap_or(batch);
            let (rows, sample) = (batch.num_rows(), &mut self.samples[*index]);
            if rows == 0 {
                break;
            }
            if sample.to_skip > 0 {
                sample.to_skip = sample.to_skip.saturating_sub(rows);
                continue;
            }
            let passed = filters.0[*index].evaluate(batch)?;
            is_sampled |= sample.add(rows, passed.true_count());
            if passed.has_false() {
                left = Some(filter_record_batch(batch, &passed)?);
            }
        }
        if is_sampled {
            let rate = |index: &usize| self.samples[*index].pass_rate;
            self.order.sort_by(|a, b| rate(a).total_cmp(&rate(b)));
        }
        Ok(left)
    }
}

impl Sample {
    /// Tells if the sample is complete.
    fn add(&mut self, rows: usize, passed: usize) -> bool {
        self.seen += rows;
        self.passed += passed;
        if self.seen < SAMPLE_ROWS {
            return false;
        }
        self.pass_rate = self.passed as f64 / self.seen as f64;
        if self.pass_rate > MAX_PASS_RATE {
            self.to_skip = self.seen * SKIPPED_SAMPLES;
        }
        (self.seen, self.passed) = (0, 0);
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::iceberg::join_filters::bloom::is_in_bloom;
    use datafusion::arrow::array::{ArrayRef, AsArray, Int64Array};
    use datafusion::arrow::datatypes::Int64Type;
    use datafusion::physical_expr::expressions::{binary, col, is_null, lit};

    fn batch(ids: impl IntoIterator<Item = Option<i64>>) -> RecordBatch {
        let ids = Arc::new(Int64Array::from_iter(ids)) as ArrayRef;
        RecordBatch::try_from_iter_with_nullable([("id", ids, true)]).unwrap()
    }

    fn id() -> Arc<dyn PhysicalExpr> {
        col("id", &batch([]).schema()).unwrap()
    }

    fn one_of(ids: &[i64]) -> Arc<dyn PhysicalExpr> {
        let keys = Arc::new(Int64Array::from(ids.to_vec())) as ArrayRef;
        let mut bloom = Bloom::with_size(1024, Share::WHOLE);
        bloom.insert(&hash_keys(&[keys], ids.len()).unwrap());
        is_in_bloom(&bloom, vec![id()], Default::default())
    }

    fn or(a: Arc<dyn PhysicalExpr>, b: Arc<dyn PhysicalExpr>) -> Arc<dyn PhysicalExpr> {
        binary(a, Operator::Or, b, &batch([]).schema()).unwrap()
    }

    /// The ids that pass.
    fn passed(filters: &[Arc<dyn PhysicalExpr>]) -> Vec<Option<i64>> {
        let batch = batch([Some(1), Some(2), None, Some(4)]);
        let filters = Arc::new(RowFilters::of(filters));
        let left = RowDropper::default().drop_rows(&filters, &batch).unwrap();
        let ids = left.unwrap_or(batch).column(0).clone();
        ids.as_primitive::<Int64Type>().iter().collect()
    }

    #[test]
    fn rows_pass_if_one_task_has_their_key() {
        let is_2 = binary(id(), Operator::Eq, lit(2i64), &batch([]).schema()).unwrap();
        let null = is_null(id()).unwrap();
        let all = vec![Some(1), Some(2), None, Some(4)];
        let tasks = or(or(one_of(&[1]), lit(false)), one_of(&[4]));
        assert_eq!(passed(&[tasks.clone()]), [Some(1), Some(4)]);
        assert_eq!(passed(&[is_2.clone()]), [Some(2)]);
        let more = or(tasks.clone(), or(null, is_2));
        assert_eq!(passed(&[more.clone()]), all);
        assert_eq!(passed(&[more, one_of(&[2, 4])]), [Some(2), Some(4)]);
        assert_eq!(passed(&[one_of(&[1, 2]), one_of(&[2, 4])]), [Some(2)]);
        // Nothing is known about one of the tasks.
        assert_eq!(passed(&[or(tasks, lit(true))]), all);
        assert_eq!(passed(&[lit(false), one_of(&[1])]), []);
        assert_eq!(passed(&[]), all);
    }

    #[test]
    fn sets_of_shares_and_of_all_keys_go_together() {
        let ids = (0..1000).map(Some).collect::<Vec<_>>();
        let batch = batch(ids.clone());
        let hashes = hash_keys(batch.columns(), ids.len()).unwrap();
        // The tasks have the ids below 500, and one that doesn't know its share has 700.
        let filter = |tasks: &[usize]| {
            let sets = tasks.iter().map(|task| {
                let mut bloom = Bloom::with_size(16 << 10, Share::of_task(*task, 4, 3));
                for hash in &hashes[..500] {
                    let share = bloom.share();
                    if share.has_partition((*hash % share.all() as u64) as usize) {
                        bloom.insert(&[*hash]);
                    }
                }
                assert!(bloom.share() != Share::WHOLE);
                is_in_bloom(&bloom, vec![id()], Default::default())
            });
            let sets = sets.collect::<Vec<_>>().into_iter();
            sets.fold(one_of(&[700]), or)
        };
        let passed = |tasks: &[usize]| {
            let filters = Arc::new(RowFilters::of(&[filter(tasks)]));
            let left = RowDropper::default().drop_rows(&filters, &batch).unwrap();
            let left = left.unwrap().column(0).clone();
            let left = left.as_primitive::<Int64Type>().values().to_vec();
            left
        };
        let all = passed(&[3, 0, 2, 1]);
        assert!((0..500).chain([700]).all(|id| all.contains(&id)));
        assert!(all.len() < 550, "{}", all.len());
        let some = passed(&[1]);
        assert!(some.contains(&700) && (100..200).contains(&some.len()));
    }

    #[test]
    fn filters_that_drop_little_are_not_used_all_the_time() {
        let rows = SAMPLE_ROWS as i64;
        let all = batch((0..rows).map(Some));
        let below = |max: i64| binary(id(), Operator::Lt, lit(max), &all.schema()).unwrap();
        // How many rows are left of each of these batches.
        let left = |filters: &[Arc<dyn PhysicalExpr>], batches: usize| {
            let filters = Arc::new(RowFilters::of(filters));
            let mut dropper = RowDropper::default();
            let left = (0..batches).map(|_| dropper.drop_rows(&filters, &all).unwrap());
            let left = left.map(|left| left.map_or(rows, |left| left.num_rows() as i64));
            left.collect::<Vec<_>>()
        };
        assert_eq!(left(&[below(rows / 2)], 20), [rows / 2; 20]);
        let most = rows / 10 * 9;
        let mut expected = vec![rows; 2 + SKIPPED_SAMPLES];
        (expected[0], expected[1 + SKIPPED_SAMPLES]) = (most, most);
        assert_eq!(left(&[below(most)], 2 + SKIPPED_SAMPLES), expected);
        // The other one is still used.
        assert_eq!(left(&[below(most), below(rows / 2)], 20), [rows / 2; 20]);
    }
}
