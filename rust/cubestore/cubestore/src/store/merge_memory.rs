//! Memory of a k-way merge of sorted Parquet files, as compaction and repartition run it. Batches
//! are counted in rows, so a small file with repeated long texts still decodes into large batches.

use crate::queryplanner::metadata_cache::{MetadataCacheFactory, ParquetEncryptionFactoryConfig};
use crate::queryplanner::QueryPlannerImpl;
use crate::CubeError;
use datafusion::arrow::datatypes::Schema;
use datafusion::config::EncryptionFactoryOptions;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::execution::TaskContext;
use datafusion::parquet::arrow::arrow_reader::ArrowReaderOptions;
use datafusion::parquet::file::metadata::{ParquetMetaData, RowGroupMetaData};
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::prelude::SessionConfig;
use std::sync::Arc;

/// Decoded batches held per input. The merge has the current one and the previous one, which output
/// rows still point to, each also with its sort key encoded for comparisons. Buffers of texts grow
/// by doubling, so each of these takes up to twice its size.
const HELD_BATCHES: u64 = 8;

/// Batches aren't cut below this number of rows; fewer files are merged at once instead.
const MIN_BATCH_ROWS: u64 = 32;

/// Two files is the least that makes a merge move forward.
const MIN_INPUTS: usize = 2;

/// What one input of a merge holds in memory.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct MergeInputSize {
    /// The largest row group, encoded.
    row_group_bytes: u64,
    /// Decoded bytes of a row, on average over the row group with the longest rows.
    row_bytes: u64,
}

impl MergeInputSize {
    /// Reads the footer of a local Parquet file with the columns of `schema`.
    pub async fn read(
        path: &str,
        schema: &Schema,
        factory: &dyn MetadataCacheFactory,
    ) -> Result<Self, CubeError> {
        let file = PartitionedFile::from_path(path.to_string())?;
        let mut options = ArrowReaderOptions::new();
        let session_config = factory.make_session_config();
        if let Some(encryption) = session_config.get_extension::<ParquetEncryptionFactoryConfig>() {
            let properties = encryption
                .factory
                .get_file_decryption_properties(
                    &EncryptionFactoryOptions::default(),
                    &file.object_meta.location,
                )
                .await?;
            if let Some(properties) = properties {
                options = options.with_file_decryption_properties(properties);
            }
        }
        let metrics = ExecutionPlanMetricsSet::new();
        let mut reader = factory
            .make_noop_cache()
            .create_reader(0, file, None, &metrics)?;
        let metadata = reader.get_metadata(Some(&options)).await?;
        Ok(Self::from_metadata(&metadata, schema))
    }

    fn from_metadata(metadata: &ParquetMetaData, schema: &Schema) -> Self {
        let mut size = Self::default();
        for group in metadata.row_groups() {
            let rows = group.num_rows().max(1) as u64;
            size.row_group_bytes = size.row_group_bytes.max(group.compressed_size() as u64);
            size.row_bytes = size
                .row_bytes
                .max(decoded_bytes(group, schema).div_ceil(rows));
        }
        size
    }

    fn held_bytes(&self, batch_rows: u64) -> u64 {
        self.row_group_bytes + HELD_BATCHES * batch_rows * self.row_bytes
    }
}

/// Files of older versions have no size of decoded texts, for them it is the size before
/// compression, which is too small for texts in a dictionary.
fn decoded_bytes(group: &RowGroupMetaData, schema: &Schema) -> u64 {
    group
        .columns()
        .iter()
        .enumerate()
        .map(|(i, column)| {
            // A decoded number takes its full width, also where the file hardly has any bytes for it.
            let width = schema
                .fields()
                .get(i)
                .and_then(|field| field.data_type().primitive_width());
            if let Some(width) = width {
                return group.num_rows().max(0) as u64 * width as u64;
            }
            let decoded = column.unencoded_byte_array_data_bytes().unwrap_or(0);
            decoded.max(column.uncompressed_size()).max(0) as u64
        })
        .sum()
}

/// Number of files from the start of `inputs` that one merge may read within `limit` bytes.
pub fn inputs_within_limit(inputs: &[MergeInputSize], limit: u64) -> usize {
    let mut held = 0;
    let fitting = inputs
        .iter()
        .take_while(|input| {
            held += input.held_bytes(MIN_BATCH_ROWS);
            held <= limit
        })
        .count();
    fitting.max(MIN_INPUTS).min(inputs.len())
}

/// Rows per batch that keep a merge of all `inputs` within `limit` bytes.
fn batch_rows(inputs: &[MergeInputSize], limit: u64) -> usize {
    let encoded = inputs.iter().map(|i| i.row_group_bytes).sum::<u64>();
    let per_row = inputs.iter().map(|i| i.row_bytes).sum::<u64>() * HELD_BATCHES;
    let rows = limit.saturating_sub(encoded) / per_row.max(1);
    rows.clamp(
        MIN_BATCH_ROWS,
        QueryPlannerImpl::EXECUTION_BATCH_SIZE as u64,
    ) as usize
}

/// Task context of a merge of all `inputs`, with batches that keep it within `limit` bytes.
pub fn merge_task_context(
    session_config: SessionConfig,
    inputs: &[MergeInputSize],
    limit: u64,
) -> Arc<TaskContext> {
    let context = QueryPlannerImpl::make_execution_context(session_config);
    let context = TaskContext::from(&context);
    let config = context
        .session_config()
        .clone()
        .with_batch_size(batch_rows(inputs, limit));
    Arc::new(context.with_session_config(config))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Array, ArrayRef, Decimal128Array, Int64Array};
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::parquet::arrow::ArrowWriter;

    const MB: u64 = 1024 * 1024;

    fn input(row_group_bytes: u64, row_bytes: u64) -> MergeInputSize {
        MergeInputSize {
            row_group_bytes,
            row_bytes,
        }
    }

    #[test]
    fn short_rows_keep_the_batch_size_and_all_inputs() {
        let inputs = vec![input(MB, 100); 50];
        assert_eq!(inputs_within_limit(&inputs, 1024 * MB), 50);
        assert_eq!(
            batch_rows(&inputs, 1024 * MB),
            QueryPlannerImpl::EXECUTION_BATCH_SIZE
        );
    }

    #[test]
    fn long_rows_get_smaller_batches() {
        // A repeated text in a dictionary: small files, large batches.
        let inputs = vec![input(MB, 10_000); 40];
        assert_eq!(inputs_within_limit(&inputs, 1024 * MB), 40);
        let rows = batch_rows(&inputs, 1024 * MB);
        assert!((32..1000).contains(&rows), "{}", rows);
        let held = inputs
            .iter()
            .map(|i| i.held_bytes(rows as u64))
            .sum::<u64>();
        assert!(held <= 1024 * MB, "{}", held);
        let context = merge_task_context(SessionConfig::new(), &inputs, 1024 * MB);
        assert_eq!(context.session_config().batch_size(), rows);
    }

    #[test]
    fn numbers_count_with_their_decoded_width() {
        const ROWS: usize = 10_000;
        let number = Decimal128Array::from(vec![None; ROWS])
            .with_precision_and_scale(18, 5)
            .unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", number.data_type().clone(), true),
        ]));
        let columns: Vec<ArrayRef> =
            vec![Arc::new(Int64Array::from(vec![1; ROWS])), Arc::new(number)];
        let batch = RecordBatch::try_new(schema.clone(), columns).unwrap();
        let mut file = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut file, schema.clone(), None).unwrap();
        writer.write(&batch).unwrap();
        let metadata = writer.close().unwrap();

        let size = MergeInputSize::from_metadata(&metadata, &schema);
        assert!(size.row_group_bytes < 1000, "{:?}", size);
        assert_eq!(size.row_bytes, 8 + 16);
    }

    #[test]
    fn large_row_groups_limit_the_inputs() {
        let inputs = vec![input(100 * MB, 10_000); 40];
        let count = inputs_within_limit(&inputs, 1024 * MB);
        assert!((5..=10).contains(&count), "{}", count);
    }

    #[test]
    fn a_merge_always_moves_forward() {
        let inputs = vec![input(5000 * MB, 1_000_000); 3];
        assert_eq!(inputs_within_limit(&inputs, 1024 * MB), 2);
        assert_eq!(batch_rows(&inputs, 1024 * MB), 32);
        assert_eq!(inputs_within_limit(&inputs[..1], 1024 * MB), 1);
        assert_eq!(inputs_within_limit(&[], 1024 * MB), 0);
    }
}
