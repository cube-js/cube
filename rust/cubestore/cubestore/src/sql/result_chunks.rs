use crate::iceberg::{batch_size, ResultMemory};
use crate::sql::QueryResult;
use crate::store::DataFrame;
use crate::table::data::rows_to_columns;
use crate::CubeError;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::ipc::writer::{IpcWriteOptions, StreamWriter};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::cube_ext;
use futures::stream::BoxStream;
use futures::StreamExt;
use std::collections::VecDeque;
use std::io::Cursor;
use std::ops::Range;
use std::sync::Arc;

/// Rows of a gathered result to convert at once.
const FRAME_BATCH_ROWS: usize = 8192;

/// Writes batches as a self-contained Arrow IPC stream.
pub(super) fn encode_arrow_ipc(
    schema: &SchemaRef,
    batches: &[RecordBatch],
) -> Result<Vec<u8>, CubeError> {
    // Our arrow-rs fork advertises a non-standard `bitWidth` (64/96)
    // in IPC schemas for `Decimal128` fields with precision <= 27, so
    // parquet-embedded schemas and inter-node IPC stay readable by
    // older CubeStore versions (cube-js/arrow-rs#48). The buffers
    // still hold 16 bytes per value, and standard Arrow readers trust
    // the advertised width: the JS orchestrator (upstream arrow)
    // reads bitWidth 64 with an 8-byte stride — interleaving real
    // values with zeros — and rejects bitWidth 96 outright. This
    // stream only feeds standard readers, so write the honest width.
    let options = IpcWriteOptions::default().with_standard_decimal_bit_width(true);
    let mut writer =
        StreamWriter::try_new_with_options(Cursor::new(Vec::new()), schema.as_ref(), options)?;

    // Writes multiple batches, because it's Arrow IPC stream format, client should handle it
    for batch in batches {
        writer.write(batch)?;
    }

    writer.finish()?;

    Ok(writer.into_inner()?.into_inner())
}

pub(super) fn rows_to_batch(df: &DataFrame, rows: Range<usize>) -> Result<RecordBatch, CubeError> {
    let arrays = rows_to_columns(df.get_columns(), &df.get_rows()[rows]);
    Ok(RecordBatch::try_new(df.get_schema(), arrays)?)
}

fn frame_batches(df: Arc<DataFrame>) -> BoxStream<'static, Result<RecordBatch, CubeError>> {
    let starts = (0..df.get_rows().len()).step_by(FRAME_BATCH_ROWS);
    futures::stream::iter(starts)
        .then(move |start| {
            let df = df.clone();
            async move {
                let end = (start + FRAME_BATCH_ROWS).min(df.get_rows().len());
                cube_ext::spawn_blocking(move || rows_to_batch(&df, start..end)).await?
            }
        })
        .boxed()
}

pub struct ArrowChunk {
    /// Self-contained Arrow IPC stream.
    pub data: Vec<u8>,
    pub is_last: bool,
}

/// A part of a batch that fits into one chunk.
struct Part {
    batch: RecordBatch,
    size: usize,
    /// Memory to give back once the part is encoded.
    held: usize,
}

/// A query result as a sequence of messages. Nothing runs ahead of the reader, except for what
/// the query itself buffers.
pub struct ArrowChunks {
    schema: SchemaRef,
    batches: BoxStream<'static, Result<RecordBatch, CubeError>>,
    memory: Option<ResultMemory>,
    chunk_size: usize,
    parts: VecDeque<Part>,
}

impl ArrowChunks {
    pub(super) fn new(result: QueryResult, chunk_size: usize) -> Self {
        let schema = result.schema();
        let (batches, memory) = match result {
            QueryResult::Frame(df) => (frame_batches(df), None),
            QueryResult::Stream {
                batches, memory, ..
            } => (batches, memory),
        };
        Self {
            schema,
            batches,
            memory,
            chunk_size: chunk_size.max(1),
            parts: VecDeque::new(),
        }
    }

    /// The next message. Must not be called after the last one or an error.
    pub async fn next(&mut self) -> Result<ArrowChunk, CubeError> {
        let mut batches = Vec::new();
        let (mut size, mut held) = (0, 0);
        let is_last = loop {
            if size >= self.chunk_size {
                break false;
            }
            if let Some(part) = self.parts.pop_front() {
                size += part.size;
                held += part.held;
                batches.push(part.batch);
                continue;
            }
            match self.batches.next().await {
                Some(batch) => self.split(batch?),
                None => break true,
            }
        };

        let schema = self.schema.clone();
        let data = cube_ext::spawn_blocking(move || encode_arrow_ipc(&schema, &batches)).await??;
        if let Some(memory) = &self.memory {
            memory.shrink(held);
        }
        Ok(ArrowChunk { data, is_last })
    }

    fn split(&mut self, batch: RecordBatch) {
        let held = batch_size(&batch);
        let rows = batch.num_rows();
        if rows == 0 {
            return;
        }
        let part_rows = rows.div_ceil(held.div_ceil(self.chunk_size).max(1));
        for start in (0..rows).step_by(part_rows) {
            let part = batch.slice(start, part_rows.min(rows - start));
            self.parts.push_back(Part {
                size: batch_size(&part),
                batch: part,
                held: 0,
            });
        }
        // Parts share the buffers of the batch.
        if let Some(last) = self.parts.back_mut() {
            last.held = held;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metastore::{Column, ColumnType};
    use crate::table::{Row, TableValue};
    use datafusion::arrow::array::{Array, Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::ipc::reader::StreamReader;
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryConsumer, MemoryPool};

    async fn read_all(mut chunks: ArrowChunks) -> Result<Vec<Vec<RecordBatch>>, CubeError> {
        let mut result = Vec::new();
        loop {
            let chunk = chunks.next().await?;
            let reader = StreamReader::try_new(Cursor::new(chunk.data), None)?;
            assert_eq!(reader.schema().fields().len(), 1);
            result.push(reader.collect::<Result<Vec<_>, _>>()?);
            if chunk.is_last {
                return Ok(result);
            }
        }
    }

    #[tokio::test]
    async fn frames_are_split_in_order() -> Result<(), CubeError> {
        let rows = 3 * FRAME_BATCH_ROWS as i64 + 5;
        let frame = |rows: i64| {
            QueryResult::from(DataFrame::new(
                vec![Column::new("id".to_string(), ColumnType::Int, 0)],
                (0..rows)
                    .map(|i| Row::new(vec![TableValue::Int(i)]))
                    .collect(),
            ))
        };

        let chunks = read_all(frame(rows).into_arrow_chunks(100_000)).await?;
        assert!(chunks.len() > 1);
        let ids: Vec<i64> = chunks
            .iter()
            .flatten()
            .flat_map(|b| {
                let ids = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                ids.values().to_vec()
            })
            .collect();
        assert_eq!(ids, (0..rows).collect::<Vec<_>>());

        // Small and empty results are one message.
        assert_eq!(
            read_all(frame(5).into_arrow_chunks(100_000)).await?.len(),
            1
        );
        assert_eq!(
            read_all(frame(0).into_arrow_chunks(100_000)).await?.len(),
            1
        );
        Ok(())
    }

    #[tokio::test]
    async fn large_batches_are_split() -> Result<(), CubeError> {
        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let values = StringArray::from_iter_values((0..100).map(|i| format!("{:01000}", i)));
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(values.clone())])?;
        let result = QueryResult::Stream {
            schema,
            batches: futures::stream::iter([Ok(batch)]).boxed(),
            memory: None,
        };

        let mut chunks = result.into_arrow_chunks(10_000);
        let (mut count, mut rows) = (0, 0);
        loop {
            let chunk = chunks.next().await?;
            assert!(chunk.data.len() < 25_000, "{} bytes", chunk.data.len());
            count += 1;
            for batch in StreamReader::try_new(Cursor::new(chunk.data), None)? {
                let batch = batch?;
                let expected = values.slice(rows, batch.num_rows());
                assert_eq!(batch.column(0).to_data(), expected.to_data());
                rows += batch.num_rows();
            }
            if chunk.is_last {
                break;
            }
        }
        assert_eq!(rows, 100);
        assert!(count > 5);
        Ok(())
    }

    #[tokio::test]
    async fn results_larger_than_the_memory_limit_fit() -> Result<(), CubeError> {
        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let values = StringArray::from_iter_values((0..30).map(|i| format!("{:01000}", i)));
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(values)])?;
        // Fits two of the 20 batches.
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(batch_size(&batch) * 5 / 2));
        let held = Arc::new(MemoryConsumer::new("query result").register(&pool));
        let query_held = held.clone();
        let batches = futures::stream::iter(0..20).map(move |_| {
            query_held.try_grow(batch_size(&batch))?;
            Ok(batch.clone())
        });
        let result = QueryResult::Stream {
            schema,
            batches: batches.boxed(),
            memory: Some(ResultMemory(held.clone())),
        };

        // Each batch is split into several parts.
        let chunks = read_all(result.into_arrow_chunks(10_000)).await?;
        let rows: usize = chunks.iter().flatten().map(|b| b.num_rows()).sum();
        assert_eq!(rows, 20 * 30);
        assert!(chunks.len() > 20);
        assert_eq!(held.size(), 0);
        assert_eq!(pool.reserved(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn an_error_after_some_rows_is_not_an_end() -> Result<(), CubeError> {
        let schema = Arc::new(Schema::new(vec![Field::new("i", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![1; 1000]))],
        )?;
        let result = QueryResult::Stream {
            schema,
            batches: futures::stream::iter([Ok(batch), Err(CubeError::user("lost".to_string()))])
                .boxed(),
            memory: None,
        };

        let mut chunks = result.into_arrow_chunks(1000);
        let error = loop {
            match chunks.next().await {
                Ok(chunk) => assert!(!chunk.is_last),
                Err(e) => break e,
            }
        };
        assert_eq!(error.message, "lost");
        Ok(())
    }
}
