use crate::config::injection::DIService;
use crate::config::ConfigObj;
use crate::metastore::chunks::chunk_file_name;
use crate::metastore::job::JobType;
use crate::metastore::multi_index::MultiPartition;
use crate::metastore::partition::partition_file_name;
use crate::metastore::replay_handle::{union_seq_pointer_by_location, SeqPointerForLocation};
use crate::metastore::table::AggregateColumn;
use crate::metastore::{
    deactivate_table_on_corrupt_data, table::Table, Chunk, IdRow, Index, IndexType, MetaStore,
    Partition, PartitionData, RowKey, TableId,
};
use crate::queryplanner::merge_sort::LastRowByUniqueKeyExec;
use crate::queryplanner::metadata_cache::new_parquet_source;
use crate::queryplanner::metadata_cache::MetadataCacheFactory;
use crate::queryplanner::trace_data_loaded::{DataLoadedSize, TraceDataLoadedExec};
use crate::queryplanner::{try_make_memory_data_source, QueryPlannerImpl};
use crate::remotefs::{ensure_temp_file_is_dropped, RemoteFs};
use crate::store::merge_memory::{inputs_within_limit, merge_task_context, MergeInputSize};
use crate::store::{min_max_values_from_data, ChunkDataStore, ChunkStore, ROW_GROUP_SIZE};
use crate::table::data::{cmp_min_rows, cmp_partition_key};
use crate::table::parquet::{arrow_schema, CubestoreMetadataCacheFactory, ParquetTableStore};
use crate::table::redistribute::redistribute;
use crate::table::{Row, TableValue};
use crate::CubeError;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use datafusion::arrow::array::UInt64Array;
use datafusion::arrow::compute::{concat_batches, CastOptions, SortOptions};
use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::util::display::FormatOptions;
use datafusion::config::TableParquetOptions;
use datafusion::cube_ext;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::FileScanConfigBuilder;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::TaskContext;
use datafusion::functions_aggregate::count::count_udaf;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::physical_expr::aggregate::{AggregateExprBuilder, AggregateFunctionExpr};
use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::common::collect;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::expressions::{CastExpr, Column, Literal};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{ExecutionPlan, PhysicalExpr, SendableRecordBatchStream};
use datafusion::scalar::ScalarValue;
use datafusion_datasource::source::DataSourceExec;
use futures::StreamExt;
use futures_util::future::join_all;
use itertools::{EitherOrBoth, Itertools};
use num::integer::div_ceil;
use std::cmp::Ordering;
use std::fs::File;
use std::mem::take;
use std::ops::DerefMut;
use std::sync::{Arc, Mutex};
use tokio::task::JoinHandle;

#[async_trait]
pub trait CompactionService: DIService + Send + Sync {
    async fn compact(
        &self,
        partition_id: u64,
        data_loaded_size: Arc<DataLoadedSize>,
    ) -> Result<(), CubeError>;
    async fn compact_in_memory_chunks(&self, partition_id: u64) -> Result<(), CubeError>;
    async fn compact_node_in_memory_chunks(&self, node: String) -> Result<(), CubeError>;
    /// Deactivates the node's active in-memory chunks created before `started_at` whose data
    /// the node no longer holds, and marks their replay handles so the data is ingested again.
    async fn deactivate_lost_in_memory_chunks(
        &self,
        node: String,
        started_at: DateTime<Utc>,
    ) -> Result<(), CubeError>;
    /// Split multi-partition that has too many rows. Figures out the keys based on stored data.
    async fn split_multi_partition(&self, multi_partition_id: u64) -> Result<(), CubeError>;
    /// Process partitions that were added concurrently with multi-split.
    async fn finish_multi_split(
        &self,
        multi_partition_id: u64,
        partition_id: u64,
    ) -> Result<(), CubeError>;
}

pub struct CompactionServiceImpl {
    meta_store: Arc<dyn MetaStore>,
    chunk_store: Arc<dyn ChunkDataStore>,
    remote_fs: Arc<dyn RemoteFs>,
    config: Arc<dyn ConfigObj>,
    metadata_cache_factory: Arc<dyn CubestoreMetadataCacheFactory>,
}

crate::di_service!(CompactionServiceImpl, [CompactionService]);

impl CompactionServiceImpl {
    pub fn new(
        meta_store: Arc<dyn MetaStore>,
        chunk_store: Arc<dyn ChunkDataStore>,
        remote_fs: Arc<dyn RemoteFs>,
        config: Arc<dyn ConfigObj>,
        metadata_cache_factory: Arc<dyn CubestoreMetadataCacheFactory>,
    ) -> Arc<CompactionServiceImpl> {
        Arc::new(CompactionServiceImpl {
            meta_store,
            chunk_store,
            remote_fs,
            config,
            metadata_cache_factory,
        })
    }

    fn is_compaction_needed(&self, chunks: &Vec<IdRow<Chunk>>) -> bool {
        let compaction_in_memory_chunks_count_threshold =
            self.config.compaction_in_memory_chunks_count_threshold();

        let oldest_insert_at = chunks
            .iter()
            .filter_map(|c| c.get_row().oldest_insert_at().clone())
            .min();

        chunks.len() > compaction_in_memory_chunks_count_threshold
            || oldest_insert_at
                .map(|min| {
                    Utc::now().signed_duration_since(min).num_seconds()
                        > self
                            .config
                            .compaction_in_memory_chunks_max_lifetime_threshold()
                            as i64
                })
                .unwrap_or(false)
    }

    async fn compact_prepared_in_memory_chunks(
        &self,
        partition: IdRow<Partition>,
        index: IdRow<Index>,
        table: IdRow<Table>,
        chunks: Vec<IdRow<Chunk>>,
    ) -> Result<(), CubeError> {
        // Test invariants
        if !partition.get_row().is_active() && partition.get_row().multi_partition_id().is_some() {
            log::trace!(
                "Cannot compact inactive partition: {:?}",
                partition.get_row()
            );
            return Ok(());
        }

        let compaction_in_memory_chunks_size_limit =
            self.config.compaction_in_memory_chunks_size_limit();

        let active_in_memory = chunks
            .into_iter()
            .filter(|c| c.get_row().in_memory() && c.get_row().active())
            .collect::<Vec<_>>();
        let chunk_and_inmemory = active_in_memory
            .into_iter()
            .map(|c| {
                let chunk_store = self.chunk_store.clone();
                let partition = partition.clone();
                cube_ext::spawn(async move {
                    let has_in_memory_chunk = chunk_store
                        .has_in_memory_chunk(c.clone(), partition)
                        .await?;
                    Result::<_, CubeError>::Ok((c, has_in_memory_chunk))
                })
            })
            .collect::<Vec<_>>();
        let chunk_and_inmemory = join_all(chunk_and_inmemory)
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;
        let (in_memory, failed) = chunk_and_inmemory
            .into_iter()
            .partition::<Vec<_>, _>(|(_, has_in_memory_chunk)| *has_in_memory_chunk);
        let (mem_chunks, persistent_chunks) =
            in_memory.into_iter().map(|(c, _)| c).partition(|c| {
                c.get_row().get_row_count() <= compaction_in_memory_chunks_size_limit
                    && c.get_row()
                        .oldest_insert_at()
                        .map(|m| {
                            Utc::now().signed_duration_since(m).num_seconds()
                                <= self
                                    .config
                                    .compaction_in_memory_chunks_max_lifetime_threshold()
                                    as i64
                        })
                        .unwrap_or(false)
            });

        let deactivate_res = self
            .deactivate_and_mark_failed_chunks_for_replay(failed)
            .await;

        let task_context = QueryPlannerImpl::make_execution_context(
            self.metadata_cache_factory
                .cache_factory()
                .make_session_config(),
        )
        .task_ctx();

        let in_memory_res = self
            .compact_chunks_to_memory(mem_chunks, &partition, &index, &table, task_context.clone())
            .await;
        let persistent_res = self
            .compact_chunks_to_persistent(
                persistent_chunks,
                &partition,
                &index,
                &table,
                task_context,
            )
            .await;
        deactivate_res?;
        in_memory_res?;
        persistent_res?;

        Ok(())
    }

    async fn compact_chunks_to_memory(
        &self,
        mut chunks: Vec<IdRow<Chunk>>,
        partition: &IdRow<Partition>,
        index: &IdRow<Index>,
        table: &IdRow<Table>,
        task_context: Arc<TaskContext>,
    ) -> Result<(), CubeError> {
        if chunks.is_empty() {
            return Ok(());
        }
        let compaction_in_memory_chunks_size_limit =
            self.config.compaction_in_memory_chunks_size_limit();

        chunks.sort_by(|a, b| {
            a.get_row()
                .get_row_count()
                .partial_cmp(&b.get_row().get_row_count())
                .unwrap()
        });

        let mut compact_groups = Vec::new();

        let mut size = 0;
        let mut count = 0;
        let mut start = 0;

        for chunk in chunks.iter() {
            if count > 0 {
                if size >= compaction_in_memory_chunks_size_limit {
                    if count > 1 {
                        compact_groups.push((start, start + count));
                        start = start + count;
                        size = 0;
                        count = 0;
                        continue;
                    }
                }
            }
            size += chunk.get_row().get_row_count();
            count += 1;
        }
        if count > 1 {
            compact_groups.push((start, start + count));
        }

        if compact_groups.is_empty() {
            return Ok(());
        }

        // Prepare merge params
        let unique_key = table.get_row().unique_key_columns();
        let key_size = index.get_row().sort_key_size() as usize;
        let schema = Arc::new(arrow_schema(index.get_row()));
        // Use empty execution plan for main_table, read only from memory chunks
        let main_table: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(schema.clone()));

        let aggregate_columns = match index.get_row().get_type() {
            IndexType::Regular => None,
            IndexType::Aggregate => Some(table.get_row().aggregate_columns()),
        };

        let mut old_chunk_ids = Vec::new();
        let mut new_chunk_ids = Vec::new();

        for group in compact_groups.iter() {
            let group_chunks = &chunks[group.0..group.1];
            let (chunk_runs, mut old_ids) = self
                .chunk_store
                .load_sorted_chunks_data(
                    &chunks[group.0..group.1],
                    partition.clone(),
                    index.clone(),
                )
                .await?;

            if old_ids.is_empty() {
                continue;
            }

            let chunk_inputs = chunk_runs
                .into_iter()
                .map(|run| try_make_memory_data_source(&[run], schema.clone(), None))
                .collect::<Result<Vec<_>, _>>()?;

            // Get merged RecordBatch
            let batches_stream = merge_chunks(
                key_size,
                main_table.clone(),
                chunk_inputs,
                unique_key.clone(),
                aggregate_columns.clone(),
                task_context.clone(),
            )
            .await?;
            let batches = collect(batches_stream).await?;
            let batch = concat_batches(&schema, &batches)?;

            let oldest_insert_at = group_chunks
                .iter()
                .filter_map(|c| {
                    Some(
                        c.get_row()
                            .oldest_insert_at()
                            .clone()
                            .unwrap_or(c.get_row().created_at().clone().unwrap()),
                    )
                })
                .min();

            let (min, max) = min_max_values_from_data(batch.columns(), key_size);
            let chunk = self
                .meta_store
                .create_chunk(partition.get_id(), batch.num_rows(), min, max, true)
                .await?;

            self.meta_store
                .chunk_update_last_inserted(vec![chunk.get_id()], oldest_insert_at)
                .await?;
            let chunk_name = chunk_file_name(chunk.get_id(), chunk.get_row().suffix());
            self.chunk_store.add_memory_chunk(chunk_name, batch).await?;

            old_chunk_ids.append(&mut old_ids);
            new_chunk_ids.push((chunk.get_id(), None));
        }

        let replay_handle_id =
            merge_replay_handles(self.meta_store.clone(), &chunks, table.get_id()).await?;
        self.meta_store
            .swap_chunks_without_check(old_chunk_ids, new_chunk_ids, replay_handle_id)
            .await?;

        Ok(())
    }
    async fn compact_chunks_to_persistent(
        &self,
        chunks: Vec<IdRow<Chunk>>,
        partition: &IdRow<Partition>,
        index: &IdRow<Index>,
        table: &IdRow<Table>,
        task_context: Arc<TaskContext>,
    ) -> Result<(), CubeError> {
        if chunks.is_empty() {
            return Ok(());
        }

        // Prepare merge params
        let unique_key = table.get_row().unique_key_columns();
        let key_size = index.get_row().sort_key_size() as usize;
        let schema = Arc::new(arrow_schema(index.get_row()));
        // Use empty execution plan for main_table, read only from memory chunks
        let main_table: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(schema.clone()));

        let aggregate_columns = match index.get_row().get_type() {
            IndexType::Regular => None,
            IndexType::Aggregate => Some(table.get_row().aggregate_columns()),
        };

        let oldest_insert_at = chunks
            .iter()
            .filter_map(|c| {
                Some(
                    c.get_row()
                        .oldest_insert_at()
                        .clone()
                        .unwrap_or(c.get_row().created_at().clone().unwrap()),
                )
            })
            .min();

        let (chunk_runs, old_chunk_ids) = self
            .chunk_store
            .load_sorted_chunks_data(&chunks[..], partition.clone(), index.clone())
            .await?;

        if old_chunk_ids.is_empty() {
            return Ok(());
        }

        let chunk_inputs = chunk_runs
            .into_iter()
            .map(|run| try_make_memory_data_source(&[run], schema.clone(), None))
            .collect::<Result<Vec<_>, _>>()?;

        let batches_stream = merge_chunks(
            key_size,
            main_table.clone(),
            chunk_inputs,
            unique_key.clone(),
            aggregate_columns.clone(),
            task_context,
        )
        .await?;

        let batches = collect(batches_stream).await?;
        if batches.is_empty() {
            self.meta_store.deactivate_chunks(old_chunk_ids).await?;
            return Ok(());
        }
        let batch = concat_batches(&schema, &batches)?;

        let (chunk, file_size) = self
            .chunk_store
            .add_persistent_chunk(index.clone(), partition.clone(), batch)
            .await?;

        self.meta_store
            .chunk_update_last_inserted(vec![chunk.get_id()], oldest_insert_at)
            .await?;

        self.meta_store
            .swap_chunks_without_check(old_chunk_ids, vec![(chunk.get_id(), file_size)], None)
            .await?;

        Ok(())
    }

    async fn deactivate_lost_partition_in_memory_chunks(
        &self,
        node: &str,
        partition: IdRow<Partition>,
        chunks: Vec<IdRow<Chunk>>,
    ) -> Result<(), CubeError> {
        let mut lost = Vec::new();
        for chunk in chunks {
            if !self
                .chunk_store
                .has_in_memory_chunk(chunk.clone(), partition.clone())
                .await?
            {
                lost.push((chunk, false));
            }
        }
        if lost.is_empty() {
            return Ok(());
        }
        log::info!(
            "Deactivating {} in-memory chunks of partition {} missing on node {}",
            lost.len(),
            partition.get_id(),
            node
        );
        self.deactivate_and_mark_failed_chunks_for_replay(lost)
            .await
    }

    async fn deactivate_and_mark_failed_chunks_for_replay(
        &self,
        failed: Vec<(IdRow<Chunk>, bool)>,
    ) -> Result<(), CubeError> {
        if failed.is_empty() {
            return Ok(());
        }
        let mut deactivate_failed_chunk_ids = Vec::new();
        for (failed_chunk, _) in failed {
            if let Some(handle_id) = failed_chunk.get_row().replay_handle_id() {
                self.meta_store
                    .update_replay_handle_failed_if_exists(*handle_id, true)
                    .await?;
            }
            deactivate_failed_chunk_ids.push(failed_chunk.get_id());
        }
        self.meta_store
            .deactivate_chunks_without_check(deactivate_failed_chunk_ids)
            .await?;

        Ok(())
    }
}

/// Whether any `TableImportCSV` job of `table` is still scheduled or running.
pub async fn table_imports_pending(
    meta_store: &dyn MetaStore,
    table: &IdRow<Table>,
) -> Result<bool, CubeError> {
    let imports = table
        .get_row()
        .locations()
        .into_iter()
        .flatten()
        .map(|location| JobType::TableImportCSV(location.clone()))
        .collect::<Vec<_>>();
    if imports.is_empty() {
        return Ok(false);
    }
    meta_store
        .has_active_jobs_by_ref(RowKey::Table(TableId::Tables, table.get_id()), imports)
        .await
}

/// Whether `table` splits its partitions only once its imports finish, sized for its full data
/// instead of the part imported so far.
// Keyed on import locations rather than readiness: without a compaction readiness threshold the
// table turns ready as its last import ends, before the split it waited for runs.
pub fn splits_after_import(config: &dyn ConfigObj, table: &IdRow<Table>, multi_part: bool) -> bool {
    !multi_part
        && !table.get_row().is_streaming()
        && table
            .get_row()
            .locations()
            .map_or(false, |locations| !locations.is_empty())
        && config.split_after_import_enabled()
}

/// Whether `partition`'s parent still has persisted chunks waiting to be repartitioned into it.
pub async fn parent_repartition_pending(
    meta_store: &dyn MetaStore,
    partition: &IdRow<Partition>,
) -> Result<bool, CubeError> {
    let Some(parent_id) = *partition.get_row().parent_partition_id() else {
        return Ok(false);
    };
    Ok(meta_store
        .get_chunks_by_partition(parent_id, false)
        .await?
        .iter()
        .any(|c| !c.get_row().in_memory()))
}

// Picks chunks evenly over the key space by their min, within `max_rows`. A split takes its
// boundaries from the data it merges, and inputs sorted by key would otherwise cover only the
// start of the range.
fn chunks_spread_over_keys(
    mut chunks: Vec<IdRow<Chunk>>,
    key_size: usize,
    max_rows: u64,
    max_file_bytes: u64,
) -> Vec<IdRow<Chunk>> {
    if chunks.is_empty() {
        return chunks;
    }
    chunks.sort_by(|a, b| {
        cmp_min_rows(
            key_size,
            a.get_row().min().as_ref(),
            b.get_row().min().as_ref(),
        )
    });
    let len = chunks.len() as u64;
    let rows = chunks
        .iter()
        .map(|c| c.get_row().get_row_count())
        .sum::<u64>();
    let bytes = chunks
        .iter()
        .map(|c| c.get_row().file_size().unwrap_or(0))
        .sum::<u64>();
    // The merge stops at the file-size cap, so a sample past it would lose its high keys.
    let take_by_rows = max_rows / (rows / len).max(1);
    let take_by_bytes = max_file_bytes / (bytes / len).max(1);
    let take = (take_by_rows.min(take_by_bytes) as usize).clamp(1, chunks.len());
    if take == chunks.len() {
        return chunks;
    }
    (0..take)
        .map(|i| chunks[i * chunks.len() / take].clone())
        .collect()
}

#[async_trait]
impl CompactionService for CompactionServiceImpl {
    async fn compact(
        &self,
        partition_id: u64,
        data_loaded_size: Arc<DataLoadedSize>,
    ) -> Result<(), CubeError> {
        let (partition, index, table, multi_part) = self
            .meta_store
            .get_partition_for_compaction(partition_id)
            .await?;

        if !partition.get_row().is_active() && !multi_part.is_some() {
            log::trace!(
                "Cannot compact inactive partition: {:?}",
                partition.get_row()
            );
            return Ok(());
        }
        if let Some(mp) = &multi_part {
            if mp.get_row().prepared_for_split() {
                log::debug!(
                    "Cancelled compaction of {}. It runs concurrently with multi-split",
                    partition_id
                );
                return Ok(());
            }
        }
        let after_import = splits_after_import(self.config.as_ref(), &table, multi_part.is_some());
        let first_split = after_import && partition.get_row().parent_partition_id().is_none();
        if first_split {
            // Splitting before the imports end sizes the partitions for a fraction of the data,
            // and they re-split as the rest arrives.
            if table_imports_pending(self.meta_store.as_ref(), &table).await? {
                return Ok(());
            }
        }
        let mut all_pending_chunks = self
            .meta_store
            .get_chunks_by_partition(partition_id, false)
            .await?;
        if !first_split && after_import {
            let oldest_chunk_age = all_pending_chunks
                .iter()
                .filter(|c| !c.get_row().in_memory())
                .filter_map(|c| *c.get_row().created_at())
                .min()
                .map(|t| Utc::now().signed_duration_since(t).num_seconds());
            // Compacting now would rewrite the partition again for every piece still to come.
            // The wait lapses with the chunk lifetime, in case the parent never drains.
            let outlived = oldest_chunk_age.map_or(false, |age| {
                age > self.config.compaction_chunks_max_lifetime_threshold() as i64
            });
            if !outlived && parent_repartition_pending(self.meta_store.as_ref(), &partition).await?
            {
                return Ok(());
            }
        }
        all_pending_chunks.sort_by_key(|c| c.get_row().get_row_count());
        let chunks = if first_split {
            chunks_spread_over_keys(
                all_pending_chunks
                    .iter()
                    .filter(|c| !c.get_row().in_memory())
                    .cloned()
                    .collect(),
                index.get_row().sort_key_size() as usize,
                self.config.compaction_chunks_total_size_threshold(),
                self.config.compaction_chunks_in_memory_size_threshold(),
            )
        } else {
            let mut size = 0;
            all_pending_chunks
                .iter()
                .filter(|c| !c.get_row().in_memory())
                .take_while(|c| {
                    if size == 0 {
                        size += c.get_row().get_row_count();
                        true
                    } else {
                        size += c.get_row().get_row_count();
                        size <= self.config.compaction_chunks_total_size_threshold()
                    }
                })
                .map(|c| c.clone())
                .collect::<Vec<_>>()
        };

        if chunks.is_empty() {
            return Ok(());
        }

        let partition_id = partition.get_id();

        // Each chunk is streamed from parquet as a separate already-sorted run and merged with a
        // k-way SortPreservingMergeExec, instead of reading every chunk into memory and
        // concatenating + re-sorting. Bytes read are tracked via TraceDataLoadedExec.
        let mut chunk_inputs: Vec<Arc<dyn ExecutionPlan>> = Vec::new();
        let mut chunks_to_use = Vec::new();
        let mut chunks_total_file_size = 0u64;
        let memory_limit = self.config.compaction_chunks_in_memory_size_threshold();
        let mut input_sizes = Vec::new();

        // Compaction of a multi-partition leaves the main table alone.
        let old_partition_remote = match &multi_part {
            Some(_) => None,
            None => partition.get_row().get_full_name(partition.get_id()),
        };
        let old_partition_local = if let Some(f) = old_partition_remote {
            let result = self
                .remote_fs
                .download_file(f, partition.get_row().file_size())
                .await;
            deactivate_table_on_corrupt_data(self.meta_store.clone(), &result, &partition, None)
                .await;
            let file = result?;
            // The first input, so that the chunks get only the memory it leaves.
            input_sizes.push(
                MergeInputSize::read(
                    &file,
                    &arrow_schema(index.get_row()),
                    self.metadata_cache_factory.cache_factory().as_ref(),
                )
                .await?,
            );
            Some(file)
        } else {
            None
        };

        for chunk in chunks.iter() {
            input_sizes.push(
                self.chunk_store
                    .chunk_merge_size(chunk.clone(), partition.clone(), index.clone())
                    .await?,
            );
            // The chunks left out are merged by the next compaction.
            if inputs_within_limit(&input_sizes, memory_limit) < input_sizes.len() {
                input_sizes.pop();
                break;
            }
            let chunk_exec = self
                .chunk_store
                .chunk_exec(chunk.clone(), partition.clone(), index.clone())
                .await?;
            chunk_inputs.push(Arc::new(TraceDataLoadedExec::new(
                chunk_exec,
                data_loaded_size.clone(),
            )));
            chunks_to_use.push(chunk.clone());
            // Caps what one compaction downloads and rewrites. Its memory is capped above.
            chunks_total_file_size += chunk.get_row().file_size().unwrap_or(0);
            if chunks_total_file_size > memory_limit {
                break;
            }
        }

        let chunks = chunks_to_use;

        let chunks_row_count = chunks
            .iter()
            .map(|c| c.get_row().get_row_count())
            .sum::<u64>();
        // For multi-partitions, we only compact chunks and never change the main table.
        // And we never split, multi-partitions have a different process for that.
        let new_chunk = match &multi_part {
            None => None,
            Some(_) => {
                if chunks.len() < 2 {
                    return Ok(());
                }

                //We don't track min/max chunk values for multi-parititons
                Some(
                    self.meta_store
                        .create_chunk(partition_id, chunks_row_count as usize, None, None, false)
                        .await?,
                )
            }
        };

        let mut total_rows = chunks_row_count;
        if new_chunk.is_none() {
            total_rows += partition.get_row().main_table_row_count();
        }
        let mut new_partitions = Vec::new();
        if new_chunk.is_none() {
            let pending_rows = all_pending_chunks
                .iter()
                .map(|c| c.get_row().get_row_count())
                .sum::<u64>()
                + partition.get_row().main_table_row_count();
            // Split partitions ahead for more than actual compaction size. The trade off here is partition accuracy vs write amplification
            let new_partitions_count_by_rows = (div_ceil(
                pending_rows,
                table
                    .get_row()
                    .partition_split_threshold_or_default(self.config.partition_split_threshold()),
            ) as usize)
                // Do not allow to much of new partitions to limit partition accuracy trade off
                .min(if first_split {
                    self.config.split_after_import_max_partitions().max(1)
                } else {
                    16
                });
            // Size the split by file size. By default this counts only the existing main table.
            // When compaction_split_by_total_file_size_enabled is on, the pending chunks merged in
            // this pass are added too, so a partition with a small (or empty) main table but large
            // accumulated chunks splits by size in a single pass instead of under-splitting and
            // re-splitting on the next round.
            let new_partitions_count_by_file_size = {
                let pending_file_size = if self.config.compaction_split_by_total_file_size_enabled()
                {
                    chunks_total_file_size
                } else {
                    0
                };
                let total_file_size =
                    partition.get_row().file_size().unwrap_or(0) + pending_file_size;
                if total_file_size > 0 {
                    let threshold = self.config.partition_size_split_threshold_bytes();
                    (div_ceil(total_file_size, threshold) as usize).min(16)
                } else {
                    1
                }
            };

            let new_partitions_count =
                new_partitions_count_by_rows.max(new_partitions_count_by_file_size);

            if self.config.metastore_batch_rpc() {
                let children = (0..new_partitions_count)
                    .map(|_| Partition::new_child(&partition, None))
                    .collect::<Vec<_>>();
                new_partitions = self.meta_store.create_partitions(children).await?;
            } else {
                for _ in 0..new_partitions_count {
                    new_partitions.push(
                        self.meta_store
                            .create_partition(Partition::new_child(&partition, None))
                            .await?,
                    );
                }
            }
        }

        let store = ParquetTableStore::new(
            index.get_row().clone(),
            ROW_GROUP_SIZE,
            self.metadata_cache_factory.clone(),
        );
        let mut new_local_files = Vec::new();
        if let Some(c) = &new_chunk {
            let remote = ChunkStore::chunk_remote_path(c.get_id(), c.get_row().suffix());
            new_local_files.push(self.remote_fs.temp_upload_path(remote).await?);
        } else {
            for p in new_partitions.iter() {
                let new_remote_path = partition_file_name(p.get_id(), p.get_row().suffix());
                new_local_files.push(self.remote_fs.temp_upload_path(new_remote_path).await?);
            }
        }

        let new_local_files2 = new_local_files.clone();

        let new_local_files = scopeguard::guard(new_local_files, |files| {
            for f in files {
                ensure_temp_file_is_dropped(f);
            }
        });

        let key_size = index.get_row().sort_key_size() as usize;

        let session_config = self
            .metadata_cache_factory
            .cache_factory()
            .make_session_config();

        // Merge and write rows.
        let schema = Arc::new(arrow_schema(index.get_row()));
        let main_table: Arc<dyn ExecutionPlan> = match old_partition_local {
            Some(file) => {
                let parquet_source = new_parquet_source(
                    schema,
                    TableParquetOptions::default(),
                    &session_config,
                    self.metadata_cache_factory
                        .cache_factory()
                        .make_noop_cache(),
                );

                let file_scan = FileScanConfigBuilder::new(
                    ObjectStoreUrl::local_filesystem(),
                    Arc::new(parquet_source),
                )
                .with_file(PartitionedFile::from_path(file.to_string())?)
                .build();

                let data_source_exec = DataSourceExec::new(Arc::new(file_scan));

                Arc::new(TraceDataLoadedExec::new(
                    Arc::new(data_source_exec),
                    data_loaded_size.clone(),
                ))
            }
            None => Arc::new(EmptyExec::new(schema.clone())),
        };

        // `table` is already loaded by get_partition_for_compaction above and is immutable for
        // the duration of the job, so reuse it instead of re-fetching over the metastore RPC.
        let unique_key = table.get_row().unique_key_columns();
        let aggregate_columns = match index.get_row().get_type() {
            IndexType::Regular => None,
            IndexType::Aggregate => Some(table.get_row().aggregate_columns()),
        };
        let task_context = merge_task_context(session_config, &input_sizes, memory_limit);
        let records = merge_chunks(
            key_size,
            main_table,
            chunk_inputs,
            unique_key,
            aggregate_columns,
            task_context,
        )
        .await?;
        let count_and_min = write_to_files(
            records,
            total_rows as usize,
            store,
            &table,
            new_local_files2,
        )
        .await?;

        if let Some(c) = &new_chunk {
            assert_eq!(new_local_files.len(), 1);
            let remote = ChunkStore::chunk_remote_path(c.get_id(), c.get_row().suffix());
            let file_size = self
                .remote_fs
                .upload_file(new_local_files[0].clone(), remote.clone())
                .await?;
            let chunk_ids = chunks.iter().map(|c| c.get_id()).collect_vec();
            // In memory chunks shouldn't ever get here. Otherwise replay handle should be defined.
            let swapped = self
                .meta_store
                .swap_compacted_chunks(partition_id, chunk_ids, c.get_id(), file_size)
                .await?;
            if !swapped {
                log::debug!(
                    "Cancelled compaction of {}. It runs concurrently with multi-split",
                    partition_id
                );
                self.remote_fs.delete_file(remote).await?;
            }
            return Ok(());
        }

        let mut filtered_partitions = Vec::new();
        for (i, p) in new_partitions
            .into_iter()
            .zip_longest(count_and_min.iter())
            .enumerate()
        {
            match p {
                EitherOrBoth::Both(p, _) => {
                    let new_remote_path = partition_file_name(p.get_id(), p.get_row().suffix());
                    let file_size = self
                        .remote_fs
                        .upload_file(new_local_files[i].clone(), new_remote_path.to_string())
                        .await?;
                    filtered_partitions.push((p, file_size));
                }
                EitherOrBoth::Left(p) => {
                    self.meta_store.delete_partition(p.get_id()).await?;
                    // TODO: ensure all files get removed on errors.
                    let _ = tokio::fs::remove_file(&new_local_files[i]).await;
                }
                EitherOrBoth::Right(_) => {
                    return Err(CubeError::internal(format!(
                        "Unexpected state during partitioning: {:?}",
                        p
                    )))
                }
            }
        }

        let num_filtered = filtered_partitions.len();

        let partition_min = partition.get_row().get_min_val().clone();
        let partition_max = partition.get_row().get_max_val().clone();
        self.meta_store
            .swap_active_partitions(
                vec![(partition, chunks)],
                filtered_partitions,
                count_and_min
                    .iter()
                    .zip_longest(count_and_min.iter().skip(1 as usize))
                    .enumerate()
                    .map(|(i, item)| -> Result<_, CubeError> {
                        match item {
                            EitherOrBoth::Both((c, min, max), (_, next_min, _)) => {
                                if i == 0 && partition_min.is_none() {
                                    Ok((
                                        *c as u64,
                                        (None, Some(Row::new(next_min.clone()))),
                                        (Some(Row::new(min.clone())), Some(Row::new(max.clone()))),
                                    ))
                                } else if i < num_filtered - 1 {
                                    Ok((
                                        *c as u64,
                                        (
                                            Some(Row::new(min.clone())),
                                            Some(Row::new(next_min.clone())),
                                        ),
                                        (Some(Row::new(min.clone())), Some(Row::new(max.clone()))),
                                    ))
                                } else {
                                    Err(CubeError::internal(format!(
                                        "Unexpected state for {} new partitions: {}, {:?}",
                                        num_filtered, i, item
                                    )))
                                }
                            }
                            EitherOrBoth::Left((c, min, max)) => {
                                if i == 0 && num_filtered == 1 {
                                    Ok((
                                        *c as u64,
                                        (partition_min.clone(), partition_max.clone()),
                                        (Some(Row::new(min.clone())), Some(Row::new(max.clone()))),
                                    ))
                                } else if i == num_filtered - 1 {
                                    Ok((
                                        *c as u64,
                                        (Some(Row::new(min.clone())), partition_max.clone()),
                                        (Some(Row::new(min.clone())), Some(Row::new(max.clone()))),
                                    ))
                                } else {
                                    Err(CubeError::internal(format!(
                                        "Unexpected state for {} new partitions: {}, {:?}",
                                        num_filtered, i, item
                                    )))
                                }
                            }
                            EitherOrBoth::Right(_) => Err(CubeError::internal(format!(
                                "Unexpected state for {} new partitions: {}, {:?}",
                                num_filtered, i, item
                            ))),
                        }
                    })
                    .collect::<Result<Vec<_>, CubeError>>()?,
            )
            .await?;

        Ok(())
    }

    #[tracing::instrument(level = "trace", skip_all)]
    async fn compact_node_in_memory_chunks(&self, node: String) -> Result<(), CubeError> {
        let candidates = self
            .meta_store
            .get_partitions_for_in_memory_compaction(node)
            .await?;
        let mut futures = Vec::new();

        for (partition, index, table, chunks) in candidates.into_iter() {
            if self.is_compaction_needed(&chunks) {
                futures
                    .push(self.compact_prepared_in_memory_chunks(partition, index, table, chunks));
            }
        }

        join_all(futures)
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;
        Ok(())
    }

    async fn deactivate_lost_in_memory_chunks(
        &self,
        node: String,
        started_at: DateTime<Utc>,
    ) -> Result<(), CubeError> {
        let candidates = self
            .meta_store
            .get_partitions_for_in_memory_compaction(node.clone())
            .await?;
        for (partition, _, _, chunks) in candidates.into_iter() {
            let partition_id = partition.get_id();
            // A chunk of the running process leaves the memory once it is compacted, so only
            // chunks from before the start can be told lost by their absence.
            let chunks = chunks
                .into_iter()
                .filter(|c| c.get_row().created_at().map_or(true, |t| t < started_at))
                .collect::<Vec<_>>();
            // A compaction job of the same partition can deactivate these chunks first, which
            // fails the whole write. The other partitions still have to be cleaned up.
            if let Err(e) = self
                .deactivate_lost_partition_in_memory_chunks(&node, partition, chunks)
                .await
            {
                log::error!(
                    "Error deactivating lost in-memory chunks of partition {}: {}",
                    partition_id,
                    e
                );
            }
        }
        Ok(())
    }

    async fn compact_in_memory_chunks(&self, partition_id: u64) -> Result<(), CubeError> {
        let (partition, index, table, _) = self
            .meta_store
            .get_partition_for_compaction(partition_id)
            .await?;

        let chunks = self
            .meta_store
            .get_chunks_by_partition(partition_id, false)
            .await?
            .into_iter()
            .filter(|c| c.get_row().in_memory() && c.get_row().active())
            .collect::<Vec<_>>();

        self.compact_prepared_in_memory_chunks(partition, index, table, chunks)
            .await
    }

    async fn split_multi_partition(&self, multi_partition_id: u64) -> Result<(), CubeError> {
        let (multi_index, multi_partition, partitions) = self
            .meta_store
            .prepare_multi_partition_for_split(multi_partition_id)
            .await?;
        log::trace!(
            "Preparing to split multi-partition {}:{:?} with partitions {:?}",
            multi_partition_id,
            multi_partition.get_row(),
            partitions
        );
        let key_len = multi_index.get_row().key_columns().len();

        // Find key ranges for new partitions.
        // TODO deactivate corrupt tables
        let files = download_files(&partitions, self.remote_fs.clone()).await?;
        let keys = find_partition_keys(
            keys_with_counts(
                &files,
                self.metadata_cache_factory.cache_factory().as_ref(),
                key_len,
                // TODO
                Arc::new(arrow_schema(
                    partitions.iter().next().unwrap().index.get_row(),
                )),
            )
            .await?,
            key_len,
            // TODO should it respect table partition_split_threshold?
            self.config.partition_split_threshold() as usize,
            QueryPlannerImpl::make_execution_context(
                self.metadata_cache_factory
                    .cache_factory()
                    .make_session_config(),
            )
            .task_ctx(),
        )
        .await?;
        // There is no point if we cannot split the partition.
        log::trace!(
            "Split keys for multi-partition {}:{:?}",
            multi_partition_id,
            keys
        );
        if keys.len() == 0 {
            return Ok(());
        }

        // Split multi-partition.
        let create_child = |min, max| {
            self.meta_store
                .create_multi_partition(MultiPartition::new_child(&multi_partition, min, max))
        };
        let mut mchildren = Vec::with_capacity(1 + keys.len());
        mchildren.push(
            create_child(
                multi_partition.get_row().min_row().cloned(),
                Some(keys[0].clone()),
            )
            .await?,
        );
        for i in 0..keys.len() - 1 {
            mchildren.push(create_child(Some(keys[i].clone()), Some(keys[i + 1].clone())).await?);
        }
        mchildren.push(
            create_child(
                Some(keys.last().unwrap().clone()),
                multi_partition.get_row().max_row().cloned(),
            )
            .await?,
        );

        let mut s = MultiSplit::new(
            self.meta_store.clone(),
            self.remote_fs.clone(),
            self.metadata_cache_factory.clone(),
            self.config.metastore_batch_rpc(),
            keys,
            key_len,
            multi_partition_id,
            mchildren,
        );
        for p in partitions {
            s.split_single_partition(p).await?;
        }
        s.finish(true).await
    }

    async fn finish_multi_split(
        &self,
        multi_partition_id: u64,
        partition_id: u64,
    ) -> Result<(), CubeError> {
        let (data, mut children) = self
            .meta_store
            .prepare_multi_split_finish(multi_partition_id, partition_id)
            .await?;
        log::trace!(
            "Preparing to finish split of {} with partition {:?} and multi-part children {:?}",
            multi_partition_id,
            data,
            children
        );

        let key_len = data.index.get_row().sort_key_size() as usize;
        children.sort_unstable_by(|l, r| {
            cmp_min_rows(key_len, l.get_row().min_row(), r.get_row().min_row())
        });
        assert!(2 <= children.len(), "2 <= {}", children.len());

        let keys = children
            .iter()
            .skip(1)
            .map(|c| c.get_row().min_row().cloned().unwrap())
            .collect_vec();

        let mut s = MultiSplit::new(
            self.meta_store.clone(),
            self.remote_fs.clone(),
            self.metadata_cache_factory.clone(),
            self.config.metastore_batch_rpc(),
            keys,
            key_len,
            multi_partition_id,
            children,
        );
        s.split_single_partition(data).await?;
        s.finish(false).await
    }
}

/// Compute keys that partitions must be split by.
async fn find_partition_keys(
    p: AggregateExec,
    key_len: usize,
    rows_per_partition: usize,
    context: Arc<TaskContext>,
) -> Result<Vec<Row>, CubeError> {
    let mut s = p.execute(0, context)?;
    let mut points = Vec::new();
    let mut row_count = 0;
    while let Some(b) = s.next().await.transpose()? {
        let counts = b
            .column(key_len)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .values();
        for i in 0..b.num_rows() {
            let c = counts[i] as usize;
            if rows_per_partition < row_count + c {
                points.push(Row::new(TableValue::from_columns(
                    &b.columns()[0..key_len],
                    i,
                )));
                row_count = 0;
            }
            row_count += c;
        }
    }

    Ok(points)
}

async fn read_files(
    files: &[String],
    metadata_cache_factory: &dyn MetadataCacheFactory,
    key_len: usize,
    projection: Option<Vec<usize>>,
    schema: Arc<Schema>,
) -> Result<Arc<dyn ExecutionPlan>, CubeError> {
    assert!(!files.is_empty());
    // let mut inputs = Vec::<Arc<dyn ExecutionPlan>>::with_capacity(files.len());
    let session_config = metadata_cache_factory.make_session_config();
    let parquet_source = new_parquet_source(
        schema,
        TableParquetOptions::default(),
        &session_config,
        metadata_cache_factory.make_noop_cache(),
    );

    let file_scan =
        FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(parquet_source))
            .with_file_group(
                files
                    .iter()
                    .map(|f| PartitionedFile::from_path(f.to_string()))
                    .collect::<Result<Vec<_>, _>>()?
                    .into(),
            )
            .with_projection(projection)
            .build();

    let plan = DataSourceExec::new(Arc::new(file_scan));

    // TODO upgrade DF
    // for f in files {
    //     inputs.push(Arc::new(ParquetExec::try_from_files_with_cache(
    //         &[f.as_str()],
    //         projection.clone(),
    //         None,
    //         ROW_GROUP_SIZE,
    //         1,
    //         None,
    //         metadata_cache_factory.make_noop_cache(),
    //     )?));
    // }
    // let plan = Arc::new(UnionExec::new(inputs));
    let fields = plan.schema();
    let fields = fields.fields();
    let mut columns = Vec::with_capacity(fields.len());
    for i in 0..key_len {
        columns.push(PhysicalSortExpr::new(
            Arc::new(Column::new(fields[i].name().as_str(), i)),
            SortOptions::default(),
        ));
    }
    let plan = Arc::new(plan);
    Ok(match LexOrdering::new(columns) {
        Some(ordering) => Arc::new(SortPreservingMergeExec::new(ordering, plan)),
        None => Arc::new(CoalescePartitionsExec::new(plan)),
    })
}

/// The returned execution plan computes all keys in sorted order and the count of rows that have
/// this key in the input files.
async fn keys_with_counts(
    files: &[String],
    metadata_cache_factory: &dyn MetadataCacheFactory,
    key_len: usize,
    schema: Arc<Schema>,
) -> Result<AggregateExec, CubeError> {
    let projection = (0..key_len).collect_vec();
    let plan = read_files(
        files,
        metadata_cache_factory,
        key_len,
        Some(projection.clone()),
        schema,
    )
    .await?;

    let fields = plan.schema();
    let fields = fields.fields();
    let mut key = Vec::<(Arc<dyn PhysicalExpr>, String)>::with_capacity(key_len);
    for i in 0..key_len {
        let name = fields[i].name().clone();
        let col = Column::new(fields[i].name().as_str(), i);
        key.push((Arc::new(col), name));
    }
    let agg: Vec<Arc<AggregateFunctionExpr>> = vec![Arc::new(
        AggregateExprBuilder::new(
            count_udaf(),
            vec![Arc::new(Literal::new(ScalarValue::Int64(Some(1))))],
        )
        .build()?,
    )];
    let plan_schema = plan.schema();
    let plan = AggregateExec::try_new(
        AggregateMode::Single,
        PhysicalGroupBy::new_single(key),
        agg,
        Vec::new(),
        plan,
        plan_schema,
    )?;
    Ok(plan)
}

fn collect_remote_files(p: &PartitionData, out: &mut Vec<(String, Option<u64>)>) {
    if p.partition.get_row().is_active() {
        if let Some(f) = p.partition.get_row().get_full_name(p.partition.get_id()) {
            out.push((f, p.partition.get_row().file_size()))
        }
    }
    for c in &p.chunks {
        out.push((
            ChunkStore::chunk_remote_path(c.get_id(), c.get_row().suffix()),
            c.get_row().file_size(),
        ));
    }
}

async fn download_files(
    ps: &[PartitionData],
    fs: Arc<dyn RemoteFs>,
) -> Result<Vec<String>, CubeError> {
    let mut tasks = Vec::new();
    let mut remote_files = Vec::new();
    for p in ps {
        collect_remote_files(p, &mut remote_files);
        for f in &mut remote_files {
            let (f, size) = take(f);
            let fs = fs.clone();
            tasks.push(cube_ext::spawn(
                async move { fs.download_file(f, size).await },
            ))
        }
        remote_files.clear();
    }

    let mut results = Vec::new();
    for t in tasks {
        results.push(t.await??)
    }
    Ok(results)
}

/// Writes [records] into [files], trying to split into equally-sized rows, with an additional
/// restriction that files must have non-intersecting key ranges.
/// [records] must be sorted and have exactly [num_rows] rows.
pub(crate) async fn write_to_files(
    records: SendableRecordBatchStream,
    num_rows: usize,
    store: ParquetTableStore,
    table: &IdRow<Table>,
    files: Vec<String>,
) -> Result<Vec<(usize, Vec<TableValue>, Vec<TableValue>)>, CubeError> {
    let rows_per_file = div_ceil(num_rows as usize, files.len());
    let key_size = store.key_size() as usize;
    let partition_split_key_size = store.partition_split_key_size() as usize;

    let mut last_row = Vec::new();
    // (num_rows, first_row) for all processed writers.
    let stats = Arc::new(Mutex::new(vec![(0, Vec::new(), Vec::new())]));
    let stats_ref = stats.clone();

    let pick_writer = |b: &RecordBatch| -> WriteBatchTo {
        let stats_ref = stats_ref.clone();
        let mut stats = stats_ref.lock().unwrap();

        let (num_rows, first_row, max_row) = stats.last_mut().unwrap();
        if first_row.is_empty() {
            *first_row = TableValue::from_columns(&b.columns()[0..key_size], 0);
        }
        if *num_rows + b.num_rows() < rows_per_file {
            *num_rows += b.num_rows();
            if b.num_rows() > 0 {
                *max_row = TableValue::from_columns(&b.columns()[0..key_size], b.num_rows() - 1);
            }

            return WriteBatchTo::Current;
        }

        let mut i;
        if last_row.is_empty() {
            i = rows_per_file - *num_rows - 1;
            last_row = TableValue::from_columns(&b.columns()[0..key_size], i);
            i += 1;
        } else {
            i = 0;
        }
        // Keep writing into the same file until we see a different key.
        while i < b.num_rows()
            && cmp_partition_key(partition_split_key_size, &last_row, b.columns(), i)
                == Ordering::Equal
        {
            i += 1;
        }
        *max_row = last_row.clone();
        if i == b.num_rows() {
            *num_rows += b.num_rows();
            return WriteBatchTo::Current;
        }

        *num_rows += i;
        stats.push((0, Vec::new(), Vec::new()));
        last_row.clear();
        return WriteBatchTo::Next {
            rows_for_current: i,
        };
    };

    write_to_files_impl(records, store, files, table, pick_writer).await?;

    let mut stats = take(stats.lock().unwrap().deref_mut());
    if stats.last().unwrap().0 == 0 {
        stats.pop();
    }
    Ok(stats)
}

enum WriteBatchTo {
    /// Current batch must be fully written into the current file.
    Current,
    /// Current batch must be written (partially or fully) into the next file.
    Next { rows_for_current: usize },
}

async fn write_to_files_impl(
    records: SendableRecordBatchStream,
    store: ParquetTableStore,
    files: Vec<String>,
    table: &IdRow<Table>,
    mut pick_writer: impl FnMut(&RecordBatch) -> WriteBatchTo,
) -> Result<(), CubeError> {
    let schema = Arc::new(store.arrow_schema());
    let writer_props = store.writer_props(table).await?;
    let mut writers = files
        .clone()
        .into_iter()
        .map(move |f| -> Result<_, CubeError> {
            Ok(ArrowWriter::try_new(
                File::create(f)?,
                schema.clone(),
                Some(writer_props.clone()),
            )?)
        });

    let (write_tx, mut write_rx) = tokio::sync::mpsc::channel::<(usize, RecordBatch)>(1);
    let io_job = cube_ext::spawn_blocking(move || -> Result<_, CubeError> {
        let mut writer = writers.next().transpose()?.unwrap();
        let mut current_writer_i = 0;
        while let Some((writer_i, batch)) = write_rx.blocking_recv() {
            debug_assert!(current_writer_i <= writer_i);
            if current_writer_i != writer_i {
                writer.close()?;

                writer = writers.next().transpose()?.unwrap();
                current_writer_i = writer_i;
            }

            writer.write(&batch)?;
        }

        writer.close()?;
        Ok(())
    });

    let mut writer_i: usize = 0;
    let mut process_row_group =
        move |b: RecordBatch| -> ((usize, RecordBatch), Option<RecordBatch>) {
            match pick_writer(&b) {
                WriteBatchTo::Current => ((writer_i, b), None),
                WriteBatchTo::Next {
                    rows_for_current: n,
                } => {
                    let current_writer = writer_i;
                    writer_i += 1; // Next iteration will write into the next file.
                    (
                        (current_writer, b.slice(0, n)),
                        Some(b.slice(n, b.num_rows() - n)),
                    )
                }
            }
        };
    let err = redistribute(records, store.row_group_size(), move |b| {
        // See if we get an array using more than 512 MB and log it.  This means a default batch
        // size of 8192 might, or our row group size of 16384 really might, get i32 offset overflow
        // when used in an Arrow array with a Utf8 column.

        // First figure out what to log.  (Normally we don't allocate or log anything.)
        let mut loggable_overlongs = Vec::new();
        {
            for (column, field) in b.columns().iter().zip(b.schema_ref().fields().iter()) {
                let memory_size = column.get_buffer_memory_size();
                if memory_size > 512 * 1024 * 1024 {
                    loggable_overlongs.push((field.name().clone(), memory_size, column.len()))
                }
            }
        }

        let r = process_row_group(b);

        // Then, now that we know what file names the rows would be written into, log anything we need to log.
        for (column_name, memory_size, length) in loggable_overlongs {
            // *out of bounds write index* provably can't happen (if pick_writer has nothing wrong with it) but let's not make logging break things.
            let oob = "*out of bounds write index*";
            match r {
                ((write_i, _), None) => {
                    log::warn!("Column {} has large memory size {} with length = {}, writing to file '#{}'", column_name, memory_size, length, files.get(write_i).map(String::as_str).unwrap_or(oob));
                },
                ((write_i, _), Some(_)) => {
                    log::warn!("Column {} has large memory size {} with length = {}, writing across file '#{}' and '#{}'", column_name, memory_size, length, files.get(write_i).map(String::as_str).unwrap_or(oob), files.get(write_i + 1).map(String::as_str).unwrap_or(oob));
                }
            }
        }

        let write_tx = write_tx.clone();
        async move {
            let (to_write, to_return) = r;
            write_tx.send(to_write).await?;
            return Ok(to_return);
        }
    })
    .await;

    // We want to report IO errors first, `err` will be unhelpful ("channel closed") when IO fails.
    io_job.await??;
    err?;

    Ok(())
}

async fn write_to_files_by_keys(
    records: SendableRecordBatchStream,
    store: ParquetTableStore,
    table: &IdRow<Table>,
    files: Vec<String>,
    keys: Vec<Row>,
) -> Result<Vec<usize>, CubeError> {
    assert_eq!(files.len(), 1 + keys.len());
    let mut row_counts = Vec::with_capacity(files.len());
    row_counts.push(0);
    let row_counts = Arc::new(Mutex::new(row_counts));
    let key_size = store.key_size() as usize;
    let mut next_key = 0;
    let row_counts_ref = row_counts.clone();
    let pick_writer = move |b: &RecordBatch| {
        assert_ne!(b.num_rows(), 0);
        let mut row_counts = row_counts_ref.lock().unwrap();
        if next_key == keys.len() {
            *row_counts.last_mut().unwrap() += b.num_rows();
            return WriteBatchTo::Current;
        }
        if cmp_partition_key(
            key_size,
            keys[next_key].values().as_slice(),
            b.columns(),
            b.num_rows() - 1,
        ) > Ordering::Equal
        {
            *row_counts.last_mut().unwrap() += b.num_rows();
            return WriteBatchTo::Current;
        }
        for i in 0..b.num_rows() {
            if cmp_partition_key(key_size, keys[next_key].values().as_slice(), b.columns(), i)
                <= Ordering::Equal
            {
                *row_counts.last_mut().unwrap() += i;
                row_counts.push(0);

                next_key += 1;
                return WriteBatchTo::Next {
                    rows_for_current: i,
                };
            }
        }
        panic!("impossible")
    };
    let num_files = files.len();
    write_to_files_impl(records, store, files, table, pick_writer).await?;

    let mut row_counts: Vec<usize> = take(row_counts.lock().unwrap().as_mut());
    assert!(
        row_counts.len() <= num_files,
        "{} <= {}",
        row_counts.len(),
        num_files
    );
    row_counts.resize(num_files, 0);
    Ok(row_counts)
}

/// One chunk file produced by `write_chunks_split_into_children`: which child (index into the
/// ordered children list) it belongs to, the temp file it was written to, its row count and the
/// min/max sort-key rows. Empty children yield an entry with `num_rows == 0`.
pub(crate) struct WrittenChunk {
    pub child_index: usize,
    pub file: String,
    pub num_rows: usize,
    pub min: Vec<TableValue>,
    pub max: Vec<TableValue>,
}

/// Splits a sorted [records] stream into chunk files for repartitioning a parent's chunks into its
/// already-active children. Cuts a new file whenever a row crosses into the next child (per the
/// exclusive upper bounds in [boundaries], one per child except the last) OR the current file
/// reaches [rows_per_chunk]. [files] must over-estimate the number of produced files
/// (`children + ceil(num_rows / rows_per_chunk)` is a safe bound). Returns the produced files in
/// order; the caller creates a chunk per non-empty file under `children[child_index]`.
pub(crate) async fn write_chunks_split_into_children(
    records: SendableRecordBatchStream,
    store: ParquetTableStore,
    table: &IdRow<Table>,
    files: Vec<String>,
    boundaries: Vec<Row>,
    rows_per_chunk: usize,
) -> Result<Vec<WrittenChunk>, CubeError> {
    assert!(rows_per_chunk > 0);
    let key_size = store.key_size() as usize;
    // Route on the partition-split key prefix (the authoritative partition boundary),
    // but record chunk min/max on the full sort key.
    let partition_split_key_size = store.partition_split_key_size() as usize;
    let written = Arc::new(Mutex::new(vec![WrittenChunk {
        child_index: 0,
        file: files[0].clone(),
        num_rows: 0,
        min: Vec::new(),
        max: Vec::new(),
    }]));
    let written_ref = written.clone();
    let files_ref = files.clone();
    // Current child index == number of boundaries already crossed.
    let mut current_child = 0usize;
    let mut next_file = 1usize;

    let pick_writer = move |b: &RecordBatch| -> WriteBatchTo {
        let n = b.num_rows();
        let mut written = written_ref.lock().unwrap();

        let rows_until_boundary = if current_child < boundaries.len() {
            let mut i = 0;
            while i < n
                && cmp_partition_key(
                    partition_split_key_size,
                    boundaries[current_child].values().as_slice(),
                    b.columns(),
                    i,
                ) > Ordering::Equal
            {
                i += 1;
            }
            i
        } else {
            n
        };

        let cur = written.last_mut().unwrap();
        let rows_until_size = rows_per_chunk.saturating_sub(cur.num_rows);
        let cut = rows_until_boundary.min(rows_until_size);

        if cut >= n {
            if n > 0 {
                if cur.num_rows == 0 {
                    cur.min = TableValue::from_columns(&b.columns()[0..key_size], 0);
                }
                cur.max = TableValue::from_columns(&b.columns()[0..key_size], n - 1);
                cur.num_rows += n;
            }
            return WriteBatchTo::Current;
        }

        if cut > 0 {
            if cur.num_rows == 0 {
                cur.min = TableValue::from_columns(&b.columns()[0..key_size], 0);
            }
            cur.max = TableValue::from_columns(&b.columns()[0..key_size], cut - 1);
            cur.num_rows += cut;
        }

        // Boundary cut advances the child; a pure size cut keeps the same child.
        if rows_until_boundary <= rows_until_size {
            current_child += 1;
        }
        let file = files_ref[next_file].clone();
        next_file += 1;
        written.push(WrittenChunk {
            child_index: current_child,
            file,
            num_rows: 0,
            min: Vec::new(),
            max: Vec::new(),
        });
        WriteBatchTo::Next {
            rows_for_current: cut,
        }
    };

    write_to_files_impl(records, store, files, table, pick_writer).await?;

    Ok(Arc::try_unwrap(written)
        .map_err(|_| CubeError::internal("write_chunks stats still borrowed".to_string()))?
        .into_inner()
        .unwrap())
}

/// Wraps `plan` into a projection that casts every column whose type diverged from `schema`
/// back to the declared type. DataFusion widens some aggregate output types (e.g. a decimal
/// SUM gains 10 digits of precision), while chunk data must keep the index schema.
pub fn cast_plan_to_schema(
    plan: Arc<dyn ExecutionPlan>,
    schema: &Arc<Schema>,
) -> Result<Arc<dyn ExecutionPlan>, CubeError> {
    let plan_schema = plan.schema();
    if plan_schema.fields().len() != schema.fields().len() {
        return Err(CubeError::internal(format!(
            "Cannot cast plan schema {} to {}: different number of columns",
            plan_schema, schema
        )));
    }
    let mut exprs: Vec<(Arc<dyn PhysicalExpr>, String)> = Vec::with_capacity(schema.fields().len());
    let mut needs_cast = false;
    for (i, target) in schema.fields().iter().enumerate() {
        let source = plan_schema.field(i);
        let col: Arc<dyn PhysicalExpr> = Arc::new(Column::new(source.name().as_str(), i));
        let expr: Arc<dyn PhysicalExpr> = if source.data_type() == target.data_type() {
            col
        } else {
            // Only a precision change of a decimal aggregate is a known-legitimate
            // divergence. Anything else means the plan output no longer lines up with
            // the index columns positionally, and casting it would silently corrupt
            // the stored data — fail loudly instead.
            let same_scale_decimals = match (source.data_type(), target.data_type()) {
                (DataType::Decimal128(_, s1), DataType::Decimal128(_, s2)) => s1 == s2,
                _ => false,
            };
            if !same_scale_decimals {
                return Err(CubeError::internal(format!(
                    "Cannot cast column {} of type {} to column {} of type {}: only a decimal precision change is expected here",
                    source.name(),
                    source.data_type(),
                    target.name(),
                    target.data_type()
                )));
            }
            needs_cast = true;
            // safe: false so a value that doesn't fit the declared type (e.g. a sum
            // overflowing the declared decimal precision) fails the job instead of
            // silently becoming NULL.
            Arc::new(CastExpr::new(
                col,
                target.data_type().clone(),
                Some(CastOptions {
                    safe: false,
                    format_options: FormatOptions::default(),
                }),
            ))
        };
        exprs.push((expr, target.name().clone()));
    }
    if !needs_cast {
        return Ok(plan);
    }
    Ok(Arc::new(ProjectionExec::try_new(exprs, plan)?))
}

/// Builds a `SendableRecordBatchStream` merging the persistent partition data `l` with the
/// already-sorted chunk inputs `r` (one sorted ExecutionPlan per chunk). Inputs are merged with a
/// k-way `SortPreservingMergeExec` instead of being concatenated and re-sorted.
pub async fn merge_chunks(
    key_size: usize,
    l: Arc<dyn ExecutionPlan>,
    r: Vec<Arc<dyn ExecutionPlan>>,
    unique_key_columns: Option<Vec<&crate::metastore::Column>>,
    aggregate_columns: Option<Vec<AggregateColumn>>,
    task_context: Arc<TaskContext>,
) -> Result<SendableRecordBatchStream, CubeError> {
    let schema = l.schema();

    let mut key = Vec::with_capacity(key_size);
    for i in 0..key_size {
        let f = schema.field(i);
        key.push(PhysicalSortExpr::new(
            Arc::new(Column::new(f.name().as_str(), i)),
            SortOptions::default(),
        ));
    }

    let inputs: Arc<dyn ExecutionPlan> = if r.is_empty() {
        l
    } else {
        let mut union_inputs = Vec::with_capacity(r.len() + 1);
        union_inputs.push(l);
        union_inputs.extend(r);
        UnionExec::try_new(union_inputs)?
    };
    let mut res: Arc<dyn ExecutionPlan> = match LexOrdering::new(key) {
        Some(ordering) => Arc::new(SortPreservingMergeExec::new(ordering, inputs)),
        None => Arc::new(CoalescePartitionsExec::new(inputs)),
    };

    if let Some(aggregate_columns) = aggregate_columns {
        let mut groups = Vec::with_capacity(key_size);
        let schema = res.schema();
        for i in 0..key_size {
            let f = schema.field(i);
            let col: Arc<dyn PhysicalExpr> = Arc::new(Column::new(f.name().as_str(), i));
            groups.push((col, f.name().clone()));
        }
        let aggregates = aggregate_columns
            .iter()
            .map(|aggr_col| aggr_col.aggregate_expr(&res.schema()).map(Arc::new))
            .collect::<Result<Vec<_>, _>>()?;
        let aggregates_len = aggregates.len();

        res = Arc::new(AggregateExec::try_new(
            AggregateMode::Final,
            PhysicalGroupBy::new_single(groups),
            aggregates,
            vec![None; aggregates_len],
            res.clone(),
            schema.clone(),
        )?);
        res = cast_plan_to_schema(res, &schema)?;
    } else if let Some(key_columns) = unique_key_columns {
        res = Arc::new(LastRowByUniqueKeyExec::try_new(
            res.clone(),
            key_columns
                .iter()
                .map(|c| {
                    datafusion::physical_plan::expressions::Column::new_with_schema(
                        c.get_name().as_str(),
                        &res.schema(),
                    )
                })
                .collect::<Result<Vec<_>, _>>()?,
        )?);
    }

    Ok(res.execute(0, task_context)?)
}

pub async fn merge_replay_handles(
    meta_store: Arc<dyn MetaStore>,
    chunks: &Vec<IdRow<Chunk>>,
    table_id: u64,
) -> Result<Option<u64>, CubeError> {
    let handles = meta_store
        .get_replay_handles_by_ids(
            chunks
                .iter()
                .filter_map(|c| c.get_row().replay_handle_id().clone())
                .collect(),
        )
        .await?;
    let mut seq_pointer_by_location = None;
    for handle in handles.iter() {
        union_seq_pointer_by_location(
            &mut seq_pointer_by_location,
            handle.get_row().seq_pointers_by_location(),
        )?;
    }
    if let Some(_) = seq_pointer_by_location {
        let replay_handle = meta_store
            .create_replay_handle_from_seq_pointers(table_id, seq_pointer_by_location)
            .await?;

        Ok(Some(replay_handle.get_id()))
    } else {
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::MockCluster;
    use crate::config::Config;
    use crate::config::MockConfigObj;
    use crate::metastore::{
        BaseRocksStoreFs, Column, ColumnType, IndexDef, IndexType, RocksMetaStore,
    };
    use crate::queryplanner::metadata_cache::BasicMetadataCacheFactory;
    use crate::remotefs::LocalDirRemoteFs;
    use crate::store::MockChunkDataStore;
    use crate::table::data::rows_to_columns;
    use crate::table::parquet::CubestoreMetadataCacheFactoryImpl;
    use crate::table::{cmp_same_types, Row, TableValue};
    use cuberockstore::rocksdb::{Options, DB};
    use datafusion::arrow::array::{ArrayRef, Decimal128Array, Int64Array, StringArray};
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::datasource::physical_plan::parquet::DefaultParquetFileReaderFactory;
    use datafusion::physical_plan::collect;
    use datafusion::prelude::SessionConfig;
    use futures::TryStreamExt;
    use object_store::local::LocalFileSystem;
    use std::fs;
    use std::path::{Path, PathBuf};

    #[test]
    fn spread_sample_fits_file_size_cap() {
        let chunks = (0..10)
            .map(|i| {
                let min = Row::new(vec![TableValue::Int(i * 10)]);
                let chunk = Chunk::new(1, 100, Some(min.clone()), Some(min), false)
                    .set_file_size(1000)
                    .unwrap();
                IdRow::new(i as u64, chunk)
            })
            .collect::<Vec<_>>();
        let sample = chunks_spread_over_keys(chunks, 1, 1_000_000, 3000);
        let mins = sample
            .iter()
            .map(|c| c.get_row().min().as_ref().unwrap().values()[0].clone())
            .collect::<Vec<_>>();
        assert_eq!(
            mins,
            vec![TableValue::Int(0), TableValue::Int(30), TableValue::Int(60)]
        );
    }

    #[tokio::test]
    async fn split_after_import_waits_for_imports_then_splits_once() {
        let (remote_fs, metastore) =
            RocksMetaStore::prepare_test_metastore("split_after_import_waits_for_imports");
        let mut chunk_store = MockChunkDataStore::new();
        let mut config = MockConfigObj::new();
        metastore
            .create_schema("foo".to_string(), false)
            .await
            .unwrap();
        let cols = vec![Column::new("name".to_string(), ColumnType::String, 0)];
        let table = metastore
            .create_table(
                "foo".to_string(),
                "bar".to_string(),
                cols.clone(),
                Some(vec!["loc".to_string()]),
                None,
                vec![],
                false,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                false,
                None,
            )
            .await
            .unwrap();
        let index = metastore.get_default_index(table.get_id()).await.unwrap();
        let partition = metastore
            .get_active_partitions_by_index_id(index.get_id())
            .await
            .unwrap()[0]
            .clone();
        let mut chunk_rows = std::collections::HashMap::new();
        for rows in [10, 16, 20] {
            let chunk = metastore
                .create_chunk(partition.get_id(), rows, None, None, false)
                .await
                .unwrap();
            metastore.chunk_uploaded(chunk.get_id()).await.unwrap();
            chunk_rows.insert(chunk.get_id(), rows);
        }
        let import = metastore
            .add_job(crate::metastore::job::Job::new(
                RowKey::Table(TableId::Tables, table.get_id()),
                JobType::TableImportCSV("loc".to_string()),
                "node".to_string(),
            ))
            .await
            .unwrap()
            .unwrap();

        let cols_to_move = cols.clone();
        chunk_store.expect_chunk_exec().returning(move |c, _p, _i| {
            let mut strings = (0..chunk_rows[&c.get_id()])
                .map(|i| format!("foo{:02}", i))
                .collect::<Vec<_>>();
            strings.sort();
            let schema = Arc::new(Schema::new(vec![<&Column as Into<Field>>::into(
                &cols_to_move[0],
            )]));
            let batch =
                RecordBatch::try_new(schema.clone(), vec![Arc::new(StringArray::from(strings))])?;
            Ok(try_make_memory_data_source(&[vec![batch]], schema, None)?)
        });
        config
            .expect_split_after_import_enabled()
            .returning(|| true);
        config
            .expect_split_after_import_max_partitions()
            .returning(|| 128);
        config.expect_partition_split_threshold().returning(|| 2);
        config
            .expect_compaction_chunks_in_memory_size_threshold()
            .returning(|| 3 * 1024 * 1024 * 1024);
        config
            .expect_partition_size_split_threshold_bytes()
            .returning(|| 100 * 1024 * 1024);
        config
            .expect_compaction_chunks_total_size_threshold()
            .returning(|| 100);
        config
            .expect_compaction_split_by_total_file_size_enabled()
            .returning(|| false);
        config.expect_metastore_batch_rpc().returning(|| true);

        let compaction_service = CompactionServiceImpl::new(
            metastore.clone(),
            Arc::new(chunk_store),
            remote_fs,
            Arc::new(config),
            CubestoreMetadataCacheFactoryImpl::new(Arc::new(BasicMetadataCacheFactory::new())),
        );
        let active_partitions = || async {
            metastore
                .get_active_partitions_by_index_id(index.get_id())
                .await
                .unwrap()
                .len()
        };

        compaction_service
            .compact(partition.get_id(), DataLoadedSize::new())
            .await
            .unwrap();
        assert_eq!(active_partitions().await, 1);

        metastore.delete_job(import.get_id()).await.unwrap();
        metastore.table_ready(table.get_id(), true).await.unwrap();
        compaction_service
            .compact(partition.get_id(), DataLoadedSize::new())
            .await
            .unwrap();
        // 46 rows at 2 rows per partition, past the 16 partitions one regular split may create.
        assert!(active_partitions().await > 16);

        RocksMetaStore::cleanup_test_metastore("split_after_import_waits_for_imports");
    }

    #[tokio::test]
    async fn compaction() {
        let (remote_fs, metastore) = RocksMetaStore::prepare_test_metastore("compaction");
        let mut chunk_store = MockChunkDataStore::new();
        let mut config = MockConfigObj::new();
        metastore
            .create_schema("foo".to_string(), false)
            .await
            .unwrap();
        let cols = vec![Column::new("name".to_string(), ColumnType::String, 0)];
        metastore
            .create_table(
                "foo".to_string(),
                "bar".to_string(),
                cols.clone(),
                None,
                None,
                vec![],
                true,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                false,
                None,
            )
            .await
            .unwrap();
        metastore.get_default_index(1).await.unwrap();
        let partition = metastore.get_partition(1).await.unwrap();
        metastore
            .create_chunk(partition.get_id(), 10, None, None, false)
            .await
            .unwrap();
        metastore.chunk_uploaded(1).await.unwrap();
        metastore
            .create_chunk(partition.get_id(), 16, None, None, false)
            .await
            .unwrap();
        metastore.chunk_uploaded(2).await.unwrap();
        metastore
            .create_chunk(partition.get_id(), 20, None, None, false)
            .await
            .unwrap();
        metastore.chunk_uploaded(3).await.unwrap();

        let cols_to_move = cols.clone();
        chunk_store.expect_get_chunk_columns().returning(move |i| {
            let limit = match i.get_id() {
                1 => 10,
                2 => 16,
                3 => 20,
                4 => 2,
                _ => unimplemented!(),
            };

            let mut strings = Vec::with_capacity(limit);
            for i in 0..limit {
                strings.push(format!("foo{}", i));
            }
            // Chunks are always written sorted by the index sort key.
            strings.sort();
            let schema = Arc::new(Schema::new(vec![<&Column as Into<Field>>::into(
                &cols_to_move[0],
            )]));
            Ok(vec![RecordBatch::try_new(
                schema,
                vec![Arc::new(StringArray::from(strings))],
            )?])
        });
        let cols_to_move = cols.clone();
        chunk_store.expect_chunk_exec().returning(move |c, _p, _i| {
            let limit = match c.get_id() {
                1 => 10,
                2 => 16,
                3 => 20,
                4 => 2,
                _ => unimplemented!(),
            };
            let mut strings = Vec::with_capacity(limit);
            for i in 0..limit {
                strings.push(format!("foo{}", i));
            }
            // Chunks are always written sorted by the index sort key.
            strings.sort();
            let schema = Arc::new(Schema::new(vec![<&Column as Into<Field>>::into(
                &cols_to_move[0],
            )]));
            let batch =
                RecordBatch::try_new(schema.clone(), vec![Arc::new(StringArray::from(strings))])?;
            Ok(try_make_memory_data_source(&[vec![batch]], schema, None)?)
        });
        chunk_store
            .expect_chunk_merge_size()
            .returning(|_c, _p, _i| Ok(MergeInputSize::default()));

        config.expect_partition_split_threshold().returning(|| 20);
        config
            .expect_compaction_chunks_in_memory_size_threshold()
            .returning(|| 3 * 1024 * 1024 * 1024);

        config
            .expect_partition_size_split_threshold_bytes()
            .returning(|| 100 * 1024 * 1024);

        config
            .expect_compaction_chunks_total_size_threshold()
            .returning(|| 30);

        config
            .expect_compaction_split_by_total_file_size_enabled()
            .returning(|| false);

        // Exercise the batched create_partitions path for the split below.
        config.expect_metastore_batch_rpc().returning(|| true);

        let compaction_service = CompactionServiceImpl::new(
            metastore.clone(),
            Arc::new(chunk_store),
            remote_fs,
            Arc::new(config),
            CubestoreMetadataCacheFactoryImpl::new(Arc::new(BasicMetadataCacheFactory::new())),
        );
        compaction_service
            .compact(1, DataLoadedSize::new())
            .await
            .unwrap();

        fn sort_fn(
            a: &(u64, Option<Row>, Option<Row>),
            b: &(u64, Option<Row>, Option<Row>),
        ) -> Ordering {
            if a.1.is_none() && b.1.is_some() {
                Ordering::Less
            } else if a.1.is_some() && b.1.is_none() {
                Ordering::Greater
            } else if a.1.is_none() && b.1.is_none() {
                Ordering::Equal
            } else {
                cmp_same_types(
                    &a.1.as_ref().unwrap().values()[0],
                    &b.1.as_ref().unwrap().values()[0],
                )
            }
        }

        let active_partitions = metastore
            .get_active_partitions_by_index_id(1)
            .await
            .unwrap();
        let mut result = active_partitions
            .iter()
            .map(|p| {
                (
                    p.get_row().main_table_row_count(),
                    p.get_row().get_min_val().as_ref().cloned(),
                    p.get_row().get_max_val().as_ref().cloned(),
                )
            })
            .collect::<Vec<_>>();

        result.sort_by(sort_fn);
        let mut expected = vec![
            (
                9,
                // 0, 0, 1, 1, 10, 11, 12, 13, 14,
                None,
                Some(Row::new(vec![TableValue::String("foo15".to_string())])),
            ),
            (
                9,
                Some(Row::new(vec![TableValue::String("foo15".to_string())])),
                // 15, 2, 2, 3, 3, 4, 4, 5, 5,
                Some(Row::new(vec![TableValue::String("foo6".to_string())])),
            ),
            (
                8,
                //  6, 6, 7, 7, 8, 8, 9, 9
                Some(Row::new(vec![TableValue::String("foo6".to_string())])),
                None,
            ),
        ];
        expected.sort_by(sort_fn);
        assert_eq!(result, expected);

        let next_partition_id = active_partitions
            .iter()
            .find(|p| p.get_row().get_min_val().is_none())
            .unwrap()
            .get_id();
        metastore
            .create_chunk(next_partition_id, 2, None, None, false)
            .await
            .unwrap();
        metastore.chunk_uploaded(4).await.unwrap();

        compaction_service
            .compact(next_partition_id, DataLoadedSize::new())
            .await
            .unwrap();

        let active_partitions = metastore
            .get_active_partitions_by_index_id(1)
            .await
            .unwrap();
        let mut result = active_partitions
            .iter()
            .map(|p| {
                (
                    p.get_row().main_table_row_count(),
                    p.get_row().get_min_val().as_ref().cloned(),
                    p.get_row().get_max_val().as_ref().cloned(),
                )
            })
            .collect::<Vec<_>>();

        result.sort_by(sort_fn);
        let mut expected = vec![
            (
                11,
                // 0, 0, 0, 1, 1, 1, 10, 11, 12, 13, 14,
                None,
                Some(Row::new(vec![TableValue::String("foo15".to_string())])),
            ),
            (
                9,
                Some(Row::new(vec![TableValue::String("foo15".to_string())])),
                // 15, 2, 2, 3, 3, 4, 4, 5, 5,
                Some(Row::new(vec![TableValue::String("foo6".to_string())])),
            ),
            (
                8,
                //  6, 6, 7, 7, 8, 8, 9, 9
                Some(Row::new(vec![TableValue::String("foo6".to_string())])),
                None,
            ),
        ];
        expected.sort_by(sort_fn);
        assert_eq!(result, expected);

        RocksMetaStore::cleanup_test_metastore("compaction");
    }

    #[tokio::test]
    async fn deactivate_lost_in_memory_chunks() {
        let name = "deactivate_lost_in_memory_chunks";
        let (remote_fs, metastore) = RocksMetaStore::prepare_test_metastore(name);
        let config = Config::test(name);
        let node = config.config_obj().server_name().clone();
        let mut cluster = MockCluster::new();
        cluster.expect_server_name().return_const(node.clone());
        let node_to_move = node.clone();
        cluster
            .expect_node_name_by_partition()
            .returning(move |_i| node_to_move.clone());
        let chunk_store = ChunkStore::new(
            metastore.clone(),
            remote_fs.clone(),
            Arc::new(cluster),
            config.config_obj(),
            CubestoreMetadataCacheFactoryImpl::new(Arc::new(BasicMetadataCacheFactory::new())),
            10,
        );
        metastore
            .create_schema("foo".to_string(), false)
            .await
            .unwrap();
        let cols = vec![Column::new("name".to_string(), ColumnType::String, 0)];
        metastore
            .create_table(
                "foo".to_string(),
                "bar".to_string(),
                cols.clone(),
                None,
                None,
                vec![],
                true,
                None,
                None,
                None,
                None,
                None,
                Some(vec!["name".to_string()]),
                None,
                None,
                None,
                false,
                None,
            )
            .await
            .unwrap();
        let partition = metastore.get_partition(1).await.unwrap();
        let index = metastore
            .get_index(partition.get_row().get_index_id())
            .await
            .unwrap();
        let replay_handle = metastore
            .create_replay_handle_from_seq_pointers(1, None)
            .await
            .unwrap();

        let mut chunks = Vec::new();
        for _ in 0..2 {
            let chunk = metastore
                .create_chunk(partition.get_id(), 1, None, None, true)
                .await
                .unwrap();
            metastore
                .swap_chunks(
                    Vec::new(),
                    vec![(chunk.get_id(), None)],
                    Some(replay_handle.get_id()),
                )
                .await
                .unwrap();
            chunks.push(chunk);
        }
        let (held, lost) = (&chunks[0], &chunks[1]);
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        let started_at = Utc::now();
        let created_after_start = metastore
            .create_chunk(partition.get_id(), 1, None, None, true)
            .await
            .unwrap();
        metastore
            .swap_chunks(
                Vec::new(),
                vec![(created_after_start.get_id(), None)],
                Some(replay_handle.get_id()),
            )
            .await
            .unwrap();
        chunk_store
            .add_memory_chunk(
                chunk_file_name(held.get_id(), held.get_row().suffix()),
                RecordBatch::new_empty(Arc::new(arrow_schema(index.get_row()))),
            )
            .await
            .unwrap();

        let compaction_service = CompactionServiceImpl::new(
            metastore.clone(),
            chunk_store.clone(),
            remote_fs,
            config.config_obj(),
            CubestoreMetadataCacheFactoryImpl::new(Arc::new(BasicMetadataCacheFactory::new())),
        );
        compaction_service
            .deactivate_lost_in_memory_chunks(node, started_at)
            .await
            .unwrap();

        assert!(metastore
            .get_chunk(held.get_id())
            .await
            .unwrap()
            .get_row()
            .active());
        assert!(!metastore
            .get_chunk(lost.get_id())
            .await
            .unwrap()
            .get_row()
            .active());
        assert!(metastore
            .get_chunk(created_after_start.get_id())
            .await
            .unwrap()
            .get_row()
            .active());
        let handles = metastore.all_replay_handles().await.unwrap();
        assert!(handles[0].get_row().has_failed_to_persist_chunks());

        RocksMetaStore::cleanup_test_metastore(name);
    }

    #[tokio::test]
    async fn compact_in_memory_chunks() {
        // arrange
        let (remote_fs, metastore) =
            RocksMetaStore::prepare_test_metastore("compact_in_memory_chunks");
        let config = Config::test("compact_in_memory_chunks");
        let mut cluster = MockCluster::new();
        cluster
            .expect_server_name()
            .return_const("test".to_string());
        cluster
            .expect_node_name_by_partition()
            .returning(move |_i| "test".to_string());
        let chunk_store = ChunkStore::new(
            metastore.clone(),
            remote_fs.clone(),
            Arc::new(cluster),
            config.config_obj(),
            CubestoreMetadataCacheFactoryImpl::new(Arc::new(BasicMetadataCacheFactory::new())),
            10,
        );
        metastore
            .create_schema("foo".to_string(), false)
            .await
            .unwrap();
        let cols = vec![Column::new("name".to_string(), ColumnType::String, 0)];
        metastore
            .create_table(
                "foo".to_string(),
                "bar".to_string(),
                cols.clone(),
                None,
                None,
                vec![],
                true,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                false,
                None,
            )
            .await
            .unwrap();
        metastore.get_default_index(1).await.unwrap();
        let partition = metastore.get_partition(1).await.unwrap();

        let rows = (0..5)
            .map(|i| Row::new(vec![TableValue::String(format!("Foo {}", i))]))
            .collect::<Vec<_>>();
        let rows2 = (3..7)
            .map(|i| Row::new(vec![TableValue::String(format!("Foo {}", i))]))
            .collect::<Vec<_>>();
        let data = rows_to_columns(&cols, &rows);
        let data2 = rows_to_columns(&cols, &rows2);
        let index = metastore
            .get_index(partition.get_row().get_index_id())
            .await
            .unwrap();
        let schema = Arc::new(arrow_schema(index.get_row()));
        let batch = RecordBatch::try_new(schema.clone(), data).unwrap();
        let batch2 = RecordBatch::try_new(schema.clone(), data2).unwrap();
        let chunk_first = metastore
            .create_chunk(partition.get_id(), 5, None, None, true)
            .await
            .unwrap();
        let chunk_second = metastore
            .create_chunk(partition.get_id(), 4, None, None, true)
            .await
            .unwrap();

        metastore
            .chunk_uploaded(chunk_first.get_id())
            .await
            .unwrap();
        metastore
            .chunk_uploaded(chunk_second.get_id())
            .await
            .unwrap();

        chunk_store
            .add_memory_chunk(
                chunk_file_name(chunk_first.get_id(), chunk_first.get_row().suffix()),
                batch.clone(),
            )
            .await
            .unwrap();
        chunk_store
            .add_memory_chunk(
                chunk_file_name(chunk_second.get_id(), chunk_second.get_row().suffix()),
                batch2.clone(),
            )
            .await
            .unwrap();

        // act
        let compaction_service = CompactionServiceImpl::new(
            metastore.clone(),
            chunk_store.clone(),
            remote_fs,
            config.config_obj(),
            CubestoreMetadataCacheFactoryImpl::new(Arc::new(BasicMetadataCacheFactory::new())),
        );
        compaction_service
            .compact_in_memory_chunks(partition.get_id())
            .await
            .unwrap();

        // assert
        let chunks = metastore
            .get_chunks_by_partition(partition.get_id(), false)
            .await
            .unwrap();

        let chunks_row_count = chunks
            .iter()
            .map(|c| c.get_row().get_row_count())
            .sum::<u64>();

        assert_eq!(chunks.len(), 1);
        assert_eq!(
            chunks[0].get_row().min(),
            &Some(Row::new(vec![TableValue::String("Foo 0".to_string())]))
        );
        assert_eq!(
            chunks[0].get_row().max(),
            &Some(Row::new(vec![TableValue::String("Foo 6".to_string())]))
        );

        let mut data = Vec::new();
        for chunk in chunks.iter() {
            for b in chunk_store.get_chunk_columns(chunk.clone()).await.unwrap() {
                data.push(b)
            }
        }

        let batch = data[0].clone();
        assert_eq!(9, chunks_row_count);

        let rows = (0..9)
            .map(|i| Row::new(TableValue::from_columns(&batch.columns(), i)))
            .collect::<Vec<_>>();

        let expected = vec![
            Row::new(vec![TableValue::String("Foo 0".to_string())]),
            Row::new(vec![TableValue::String("Foo 1".to_string())]),
            Row::new(vec![TableValue::String("Foo 2".to_string())]),
            Row::new(vec![TableValue::String("Foo 3".to_string())]),
            Row::new(vec![TableValue::String("Foo 3".to_string())]),
            Row::new(vec![TableValue::String("Foo 4".to_string())]),
            Row::new(vec![TableValue::String("Foo 4".to_string())]),
            Row::new(vec![TableValue::String("Foo 5".to_string())]),
            Row::new(vec![TableValue::String("Foo 6".to_string())]),
        ];

        assert_eq!(expected, rows);

        RocksMetaStore::cleanup_test_metastore("compact_in_memory_chunks");
    }

    #[tokio::test]
    async fn compact_in_memory_chunks_to_persistent() {
        // arrange
        let (remote_fs, metastore) =
            RocksMetaStore::prepare_test_metastore("compact_in_memory_chunks_to_persistent");
        // Force the in-memory chunks into the persistent (parquet) branch by making any
        // non-trivial chunk exceed the in-memory size limit.
        let config =
            Config::test("compact_in_memory_chunks_to_persistent").update_config(|mut c| {
                c.compaction_in_memory_chunks_size_limit = 1;
                c
            });
        let mut cluster = MockCluster::new();
        cluster
            .expect_server_name()
            .return_const("test".to_string());
        cluster
            .expect_node_name_by_partition()
            .returning(move |_i| "test".to_string());
        let chunk_store = ChunkStore::new(
            metastore.clone(),
            remote_fs.clone(),
            Arc::new(cluster),
            config.config_obj(),
            CubestoreMetadataCacheFactoryImpl::new(Arc::new(BasicMetadataCacheFactory::new())),
            10,
        );
        metastore
            .create_schema("foo".to_string(), false)
            .await
            .unwrap();
        let cols = vec![Column::new("name".to_string(), ColumnType::String, 0)];
        metastore
            .create_table(
                "foo".to_string(),
                "bar".to_string(),
                cols.clone(),
                None,
                None,
                vec![],
                true,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                false,
                None,
            )
            .await
            .unwrap();
        metastore.get_default_index(1).await.unwrap();
        let partition = metastore.get_partition(1).await.unwrap();

        let rows = (0..5)
            .map(|i| Row::new(vec![TableValue::String(format!("Foo {}", i))]))
            .collect::<Vec<_>>();
        let rows2 = (3..7)
            .map(|i| Row::new(vec![TableValue::String(format!("Foo {}", i))]))
            .collect::<Vec<_>>();
        let data = rows_to_columns(&cols, &rows);
        let data2 = rows_to_columns(&cols, &rows2);
        let index = metastore
            .get_index(partition.get_row().get_index_id())
            .await
            .unwrap();
        let schema = Arc::new(arrow_schema(index.get_row()));
        let batch = RecordBatch::try_new(schema.clone(), data).unwrap();
        let batch2 = RecordBatch::try_new(schema.clone(), data2).unwrap();
        let chunk_first = metastore
            .create_chunk(partition.get_id(), 5, None, None, true)
            .await
            .unwrap();
        let chunk_second = metastore
            .create_chunk(partition.get_id(), 4, None, None, true)
            .await
            .unwrap();

        metastore
            .chunk_uploaded(chunk_first.get_id())
            .await
            .unwrap();
        metastore
            .chunk_uploaded(chunk_second.get_id())
            .await
            .unwrap();

        chunk_store
            .add_memory_chunk(
                chunk_file_name(chunk_first.get_id(), chunk_first.get_row().suffix()),
                batch.clone(),
            )
            .await
            .unwrap();
        chunk_store
            .add_memory_chunk(
                chunk_file_name(chunk_second.get_id(), chunk_second.get_row().suffix()),
                batch2.clone(),
            )
            .await
            .unwrap();

        // act
        let compaction_service = CompactionServiceImpl::new(
            metastore.clone(),
            chunk_store.clone(),
            remote_fs,
            config.config_obj(),
            CubestoreMetadataCacheFactoryImpl::new(Arc::new(BasicMetadataCacheFactory::new())),
        );
        compaction_service
            .compact_in_memory_chunks(partition.get_id())
            .await
            .unwrap();

        // assert
        let chunks = metastore
            .get_chunks_by_partition(partition.get_id(), false)
            .await
            .unwrap();

        assert_eq!(chunks.len(), 1);
        // The merged chunk must be persisted to parquet, not kept in memory.
        assert!(!chunks[0].get_row().in_memory());
        assert_eq!(
            chunks[0].get_row().min(),
            &Some(Row::new(vec![TableValue::String("Foo 0".to_string())]))
        );
        assert_eq!(
            chunks[0].get_row().max(),
            &Some(Row::new(vec![TableValue::String("Foo 6".to_string())]))
        );

        let chunks_row_count = chunks
            .iter()
            .map(|c| c.get_row().get_row_count())
            .sum::<u64>();
        assert_eq!(9, chunks_row_count);

        let mut data = Vec::new();
        for chunk in chunks.iter() {
            for b in chunk_store.get_chunk_columns(chunk.clone()).await.unwrap() {
                data.push(b)
            }
        }
        let batch = data[0].clone();
        let rows = (0..9)
            .map(|i| Row::new(TableValue::from_columns(&batch.columns(), i)))
            .collect::<Vec<_>>();
        let expected = vec![
            Row::new(vec![TableValue::String("Foo 0".to_string())]),
            Row::new(vec![TableValue::String("Foo 1".to_string())]),
            Row::new(vec![TableValue::String("Foo 2".to_string())]),
            Row::new(vec![TableValue::String("Foo 3".to_string())]),
            Row::new(vec![TableValue::String("Foo 3".to_string())]),
            Row::new(vec![TableValue::String("Foo 4".to_string())]),
            Row::new(vec![TableValue::String("Foo 4".to_string())]),
            Row::new(vec![TableValue::String("Foo 5".to_string())]),
            Row::new(vec![TableValue::String("Foo 6".to_string())]),
        ];
        assert_eq!(expected, rows);

        RocksMetaStore::cleanup_test_metastore("compact_in_memory_chunks_to_persistent");
    }

    #[tokio::test]
    async fn aggr_index_compaction() {
        let config = Config::test("create_aggr_chunk_test").update_config(|mut c| {
            c.compaction_chunks_total_size_threshold = 50;
            c
        });
        let path = "/tmp/test_create_aggr_chunk";
        let chunk_store_path = path.to_string() + &"_store_chunk".to_string();
        let chunk_remote_store_path = path.to_string() + &"_remote_store_chunk".to_string();

        let _ = DB::destroy(&Options::default(), path);
        let _ = fs::remove_dir_all(chunk_store_path.clone());
        let _ = fs::remove_dir_all(chunk_remote_store_path.clone());

        let remote_fs = LocalDirRemoteFs::new(
            Some(PathBuf::from(chunk_remote_store_path.clone())),
            PathBuf::from(chunk_store_path.clone()),
        );
        let metastore = RocksMetaStore::new(
            Path::new(path),
            BaseRocksStoreFs::new_for_metastore(remote_fs.clone(), config.config_obj()),
            config.config_obj(),
        )
        .unwrap();
        let chunk_store = ChunkStore::new(
            metastore.clone(),
            remote_fs.clone(),
            Arc::new(MockCluster::new()),
            config.config_obj(),
            CubestoreMetadataCacheFactoryImpl::new(Arc::new(BasicMetadataCacheFactory::new())),
            50,
        );

        metastore
            .create_schema("foo".to_string(), false)
            .await
            .unwrap();

        let ind = IndexDef {
            name: "aggr".to_string(),
            columns: vec!["foo".to_string(), "boo".to_string()],
            multi_index: None,
            index_type: IndexType::Aggregate,
        };
        let cols = vec![
            Column::new("foo".to_string(), ColumnType::String, 0),
            Column::new("boo".to_string(), ColumnType::Int, 1),
            Column::new("sum_int".to_string(), ColumnType::Int, 2),
            Column::new(
                "sum_dec".to_string(),
                ColumnType::Decimal {
                    scale: 5,
                    precision: 18,
                },
                3,
            ),
        ];
        let table = metastore
            .create_table(
                "foo".to_string(),
                "bar".to_string(),
                cols.clone(),
                None,
                None,
                vec![ind],
                true,
                None,
                None,
                None,
                None,
                None,
                None,
                Some(vec![
                    ("sum".to_string(), "sum_int".to_string()),
                    ("sum".to_string(), "sum_dec".to_string()),
                ]),
                None,
                None,
                false,
                None,
            )
            .await
            .unwrap();

        let indices = metastore.get_table_indexes(table.get_id()).await.unwrap();

        let aggr_index = indices
            .iter()
            .find(|i| i.get_row().get_name() == "aggr")
            .unwrap();

        let partition = &metastore
            .get_active_partitions_by_index_id(aggr_index.get_id())
            .await
            .unwrap()[0];

        let data1: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(vec![
                "a".to_string(),
                "a".to_string(),
                "b".to_string(),
                "b".to_string(),
                "c".to_string(),
            ])),
            Arc::new(Int64Array::from(vec![1, 10, 2, 20, 10])),
            Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5])),
            Arc::new(
                Decimal128Array::from(vec![100000_i128, 200000, 300000, 400000, 500000])
                    .with_precision_and_scale(18, 5)
                    .unwrap(),
            ),
        ];
        let data2: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(vec![
                "a".to_string(),
                "a".to_string(),
                "b".to_string(),
                "b".to_string(),
                "c".to_string(),
                "c".to_string(),
            ])),
            Arc::new(Int64Array::from(vec![1, 10, 2, 20, 10, 30])),
            Arc::new(Int64Array::from(vec![10, 20, 30, 40, 50, 60])),
            Arc::new(
                Decimal128Array::from(vec![
                    1000000_i128,
                    2000000,
                    3000000,
                    4000000,
                    5000000,
                    6000000,
                ])
                .with_precision_and_scale(18, 5)
                .unwrap(),
            ),
        ];

        let (chunk, _) = chunk_store
            .add_chunk_columns(
                aggr_index.clone(),
                &table,
                partition.clone(),
                data1.clone(),
                false,
            )
            .await
            .unwrap()
            .await
            .unwrap()
            .unwrap();
        metastore.chunk_uploaded(chunk.get_id()).await.unwrap();

        let (chunk, _) = chunk_store
            .add_chunk_columns(
                aggr_index.clone(),
                &table,
                partition.clone(),
                data2.clone(),
                false,
            )
            .await
            .unwrap()
            .await
            .unwrap()
            .unwrap();
        metastore.chunk_uploaded(chunk.get_id()).await.unwrap();

        let compaction_service = CompactionServiceImpl::new(
            metastore.clone(),
            chunk_store.clone(),
            remote_fs.clone(),
            config.config_obj(),
            CubestoreMetadataCacheFactoryImpl::new(Arc::new(BasicMetadataCacheFactory::new())),
        );
        compaction_service
            .compact(partition.get_id(), DataLoadedSize::new())
            .await
            .unwrap();

        let partitions = metastore
            .get_active_partitions_by_index_id(aggr_index.get_id())
            .await
            .unwrap();
        assert_eq!(partitions.len(), 1);
        let partition = &partitions[0];
        assert_eq!(partition.get_row().main_table_row_count(), 6);

        let remote = partition
            .get_row()
            .get_full_name(partition.get_id())
            .unwrap();
        let local = remote_fs
            .download_file(remote.clone(), partition.get_row().file_size())
            .await
            .unwrap();

        let task_ctx = Arc::new(TaskContext::default());

        let reader_factory = DefaultParquetFileReaderFactory::new(Arc::new(LocalFileSystem::new()));
        let parquet_source = new_parquet_source(
            Arc::new(arrow_schema(aggr_index.get_row())),
            TableParquetOptions::default(),
            task_ctx.session_config(),
            Arc::new(reader_factory),
        );

        let file_scan = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(parquet_source),
        )
        .with_file(PartitionedFile::from_path(local.to_string()).unwrap())
        .build();
        let data_source_exec = DataSourceExec::new(Arc::new(file_scan));

        let reader = Arc::new(data_source_exec);
        let res_data = &collect(reader, task_ctx).await.unwrap()[0];

        let foos = Arc::new(StringArray::from(vec![
            "a".to_string(),
            "a".to_string(),
            "b".to_string(),
            "b".to_string(),
            "c".to_string(),
            "c".to_string(),
        ]));
        let boos = Arc::new(Int64Array::from(vec![1, 10, 2, 20, 10, 30]));

        let sums = Arc::new(Int64Array::from(vec![11, 22, 33, 44, 55, 60]));
        // The decimal sum's DataFusion output is wider than the declared Decimal128(18, 5);
        // compaction must cast it back to the index schema.
        let dec_sums = Arc::new(
            Decimal128Array::from(vec![
                1100000_i128,
                2200000,
                3300000,
                4400000,
                5500000,
                6000000,
            ])
            .with_precision_and_scale(18, 5)
            .unwrap(),
        );
        let expected: Vec<ArrayRef> = vec![foos, boos, sums, dec_sums];

        assert_eq!(res_data.columns(), &expected);

        let _ = DB::destroy(&Options::default(), path);
        let _ = fs::remove_dir_all(chunk_store_path.clone());
        let _ = fs::remove_dir_all(chunk_remote_store_path.clone());
    }

    #[tokio::test]
    async fn partition_compaction_int96() {
        Config::test("partition_compaction_int96")
            .update_config(|mut c| {
                c.partition_split_threshold = 20;
                c
            })
            .start_test(async move |services| {
                let service = services.sql_service;
                let _ = service
                    .exec_query("CREATE SCHEMA test")
                    .await
                    .unwrap()
                    .collect()
                    .await
                    .unwrap();
                let compaction_service = services
                    .injector
                    .get_service_typed::<dyn CompactionService>()
                    .await;
                service
                    .exec_query("create table test.a (a int, b int96)")
                    .await
                    .unwrap()
                    .collect()
                    .await
                    .unwrap();
                let values = (0..15)
                    .map(|i| format!("({}, {})", i, i))
                    .collect::<Vec<_>>()
                    .join(", ");
                let query = format!("insert into test.a (a, b) values {}", values);
                service
                    .exec_query(&query)
                    .await
                    .unwrap()
                    .collect()
                    .await
                    .unwrap();
                compaction_service
                    .compact(1, DataLoadedSize::new())
                    .await
                    .unwrap();
                let partitions = services
                    .meta_store
                    .get_active_partitions_by_index_id(1)
                    .await
                    .unwrap();
                assert_eq!(partitions.len(), 1);
                let values = (0..30)
                    .map(|i| format!("({}, {})", i, i))
                    .collect::<Vec<_>>()
                    .join(", ");

                let query = format!("insert into test.a (a, b) values {}", values);

                service
                    .exec_query(&query)
                    .await
                    .unwrap()
                    .collect()
                    .await
                    .unwrap();
                compaction_service
                    .compact(partitions[0].get_id(), DataLoadedSize::new())
                    .await
                    .unwrap();
                let partitions = services
                    .meta_store
                    .get_active_partitions_by_index_id(1)
                    .await
                    .unwrap();
                assert_eq!(partitions.len(), 3);
                Ok::<(), CubeError>(())
            })
            .await;
    }

    #[tokio::test]
    async fn partition_compaction_decimal96() {
        Config::test("partition_compaction_decimal96")
            .update_config(|mut c| {
                c.partition_split_threshold = 20;
                // Keep the split row-based: this test covers decimal handling, not size split.
                c.partition_size_split_threshold_bytes = 1024 * 1024;
                c
            })
            .start_test(async move |services| {
                let service = services.sql_service;
                let _ = service.exec_query("CREATE SCHEMA test").await.unwrap().collect().await.unwrap();
                let compaction_service = services
                    .injector
                    .get_service_typed::<dyn CompactionService>()
                    .await;
                service
                    .exec_query("create table test.a (a int, d0 decimal(20,0), d1 decimal(20, 1), d2 decimal(20, 2), d3 decimal(20, 3), d4 decimal(20, 4), d5 decimal(20, 5), d10 decimal(20, 10))")
                    .await
                    .unwrap().collect().await.unwrap();
                let values = (0..15)
                    .map(|i| format!("({}, {}, {}, {}, {}, {}, {}, {})", i, i, i, i, i, i, i, i))
                    .collect::<Vec<_>>()
                    .join(", ");
                let query = format!("insert into test.a (a, d0, d1, d2, d3, d4, d5, d10) values {}", values);
                service.exec_query(&query).await.unwrap().collect().await.unwrap();
                compaction_service
                    .compact(1, DataLoadedSize::new())
                    .await
                    .unwrap();
                let partitions = services
                    .meta_store
                    .get_active_partitions_by_index_id(1)
                    .await
                    .unwrap();
                assert_eq!(partitions.len(), 1);
                let values = (0..30)
                    .map(|i| format!("({}, {}, {}, {}, {}, {}, {}, {})", i, i, i, i, i, i, i, i))
                    .collect::<Vec<_>>()
                    .join(", ");
                let query = format!("insert into test.a (a, d0, d1, d2, d3, d4, d5, d10) values {}", values);

                service.exec_query(&query).await.unwrap().collect().await.unwrap();
                compaction_service
                    .compact(partitions[0].get_id(), DataLoadedSize::new())
                    .await
                    .unwrap();
                let partitions = services
                    .meta_store
                    .get_active_partitions_by_index_id(1)
                    .await
                    .unwrap();
                assert_eq!(partitions.len(), 3);
                Ok::<(), CubeError>(())
            })
            .await;
    }

    #[tokio::test]
    async fn partition_split_by_file_size() {
        Config::test("partition_split_by_file_size")
            .update_config(|mut c| {
                c.partition_split_threshold = 2000;
                c.partition_size_split_threshold_bytes = 10000;
                c.compaction_split_by_total_file_size_enabled = true;
                c
            })
            .start_test(async move |services| {
                let service = services.sql_service;
                let _ = service
                    .exec_query("CREATE SCHEMA test")
                    .await
                    .unwrap()
                    .collect()
                    .await
                    .unwrap();
                let compaction_service = services
                    .injector
                    .get_service_typed::<dyn CompactionService>()
                    .await;
                service
                    .exec_query("create table test.a (a varchar(255), b varchar(255))")
                    .await
                    .unwrap()
                    .collect()
                    .await
                    .unwrap();
                let values = (0..1000)
                    .map(|i| format!("('{}{}', '{}{}')", i, "a".repeat(10), i, "b".repeat(10)))
                    .collect::<Vec<_>>()
                    .join(", ");
                let query = format!("insert into test.a (a, b) values {}", values);
                service
                    .exec_query(&query)
                    .await
                    .unwrap()
                    .collect()
                    .await
                    .unwrap();
                compaction_service
                    .compact(1, DataLoadedSize::new())
                    .await
                    .unwrap();
                let partitions = services
                    .meta_store
                    .get_active_partitions_by_index_id(1)
                    .await
                    .unwrap();
                // Eager split-by-file-size: the first compaction already splits because the
                // pending chunks exceed partition_size_split_threshold_bytes.
                assert!(partitions.len() > 1);
                let values = (0..10)
                    .map(|_| format!("('{}', '{}')", "a".repeat(10), "b".repeat(10)))
                    .collect::<Vec<_>>()
                    .join(", ");
                let query = format!("insert into test.a (a, b) values {}", values);

                service
                    .exec_query(&query)
                    .await
                    .unwrap()
                    .collect()
                    .await
                    .unwrap();
                compaction_service
                    .compact(partitions[0].get_id(), DataLoadedSize::new())
                    .await
                    .unwrap();
                let partitions = services
                    .meta_store
                    .get_active_partitions_by_index_id(1)
                    .await
                    .unwrap();
                assert!(partitions.len() > 1);
                for p in partitions.iter() {
                    assert!(p.get_row().file_size().unwrap() <= 10000);
                }
                Ok::<(), CubeError>(())
            })
            .await;
    }

    #[tokio::test]
    async fn unique_key_compaction_dedup() {
        // Force the streaming in-memory chunks into the persistent (parquet) branch so the
        // unique-key deduplication is exercised both when persisting in-memory chunks and when
        // compacting persisted chunks into the partition main table.
        Config::test("unique_key_compaction_dedup")
            .update_config(|mut c| {
                c.compaction_in_memory_chunks_size_limit = 1;
                c
            })
            .start_test(async move |services| {
                let service = services.sql_service;
                service
                    .exec_query("CREATE SCHEMA test")
                    .await
                    .unwrap()
                    .collect()
                    .await
                    .unwrap();
                let compaction_service = services
                    .injector
                    .get_service_typed::<dyn CompactionService>()
                    .await;
                service
                    .exec_query("CREATE TABLE test.versions (a int, val int) unique key (a)")
                    .await
                    .unwrap()
                    .collect()
                    .await
                    .unwrap();
                // Two inserts produce two in-memory chunks. Key 1 appears in both with increasing
                // __seq, so the newer version (val 30) must win after deduplication.
                service
                    .exec_query(
                        "INSERT INTO test.versions (a, val, __seq) VALUES (1, 10, 1), (2, 20, 2)",
                    )
                    .await
                    .unwrap()
                    .collect()
                    .await
                    .unwrap();
                service
                    .exec_query(
                        "INSERT INTO test.versions (a, val, __seq) VALUES (1, 30, 3), (3, 40, 4)",
                    )
                    .await
                    .unwrap()
                    .collect()
                    .await
                    .unwrap();

                // Persist + dedup the in-memory chunks into a single persisted chunk.
                compaction_service
                    .compact_in_memory_chunks(1)
                    .await
                    .unwrap();
                let chunks = services
                    .meta_store
                    .get_chunks_by_partition(1, false)
                    .await
                    .unwrap();
                assert_eq!(chunks.len(), 1);
                assert!(!chunks[0].get_row().in_memory());
                assert_eq!(chunks[0].get_row().get_row_count(), 3);

                // Merge the persisted chunk into the partition main table.
                compaction_service
                    .compact(1, DataLoadedSize::new())
                    .await
                    .unwrap();
                let partitions = services
                    .meta_store
                    .get_active_partitions_by_index_id(1)
                    .await
                    .unwrap();
                assert_eq!(partitions.len(), 1);
                assert_eq!(partitions[0].get_row().main_table_row_count(), 3);

                let result = service
                    .exec_query("SELECT a, val FROM test.versions ORDER BY a")
                    .await
                    .unwrap()
                    .collect()
                    .await
                    .unwrap();
                assert_eq!(
                    result.get_rows(),
                    &vec![
                        Row::new(vec![TableValue::Int(1), TableValue::Int(30)]),
                        Row::new(vec![TableValue::Int(2), TableValue::Int(20)]),
                        Row::new(vec![TableValue::Int(3), TableValue::Int(40)]),
                    ]
                );
                Ok::<(), CubeError>(())
            })
            .await;
    }

    #[tokio::test]
    async fn compaction_of_long_texts_keeps_the_memory_limit() {
        const CHUNKS: usize = 12;
        const ROWS: usize = 1000;
        const LIMIT: u64 = 5 * 1024 * 1024 / 2;
        Config::test("compaction_of_long_texts_keeps_the_memory_limit")
            .update_config(|mut c| {
                c.partition_split_threshold = 1_000_000;
                c.partition_size_split_threshold_bytes = 1_000_000_000;
                c.compaction_chunks_total_size_threshold = 1_000_000;
                // Compactions run only where the test starts them.
                c.compaction_chunks_count_threshold = 1_000_000;
                c.compaction_chunks_max_lifetime_threshold = 1_000_000;
                c.compaction_chunks_in_memory_size_threshold = LIMIT;
                c
            })
            .start_test(async move |services| {
                let service = services.sql_service;
                for sql in [
                    "CREATE SCHEMA test",
                    "CREATE TABLE test.long (a int, s text)",
                ] {
                    let result = service.exec_query(sql).await?;
                    result.collect().await?;
                }
                let injector = &services.injector;
                let compaction = injector.get_service_typed::<dyn CompactionService>().await;
                let chunk_store = injector.get_service_typed::<dyn ChunkDataStore>().await;
                let index = services.meta_store.get_index(1).await?;
                let partition = services.meta_store.get_partition(1).await?;
                let schema = Arc::new(arrow_schema(index.get_row()));

                let mut added = Vec::new();
                for chunk in 0..CHUNKS {
                    let a = (0..ROWS).map(|i| (i * CHUNKS + chunk) as i64);
                    // Texts that repeat take little space in the file and all of it once decoded.
                    let s = (0..ROWS).map(|i| format!("{:04}", i % 10).repeat(1000));
                    let batch = RecordBatch::try_new(
                        schema.clone(),
                        vec![
                            Arc::new(Int64Array::from_iter_values(a)),
                            Arc::new(StringArray::from_iter_values(s)),
                        ],
                    )?;
                    let (chunk, file_size) = chunk_store
                        .add_persistent_chunk(index.clone(), partition.clone(), batch)
                        .await?;
                    assert!(file_size.unwrap() < 200_000);
                    added.push((chunk.get_id(), file_size));
                }
                services.meta_store.swap_chunks(vec![], added, None).await?;

                let chunk = services.meta_store.get_chunk(1).await?;
                let size = chunk_store
                    .chunk_merge_size(chunk, partition.clone(), index.clone())
                    .await?;
                assert_eq!(inputs_within_limit(&[size; CHUNKS], LIMIT), 2);

                // Both the files and the merged rows are read in batches of the size for the limit.
                let context = merge_task_context(SessionConfig::new(), &[size; 2], LIMIT);
                let batch_rows = context.session_config().batch_size();
                assert!(batch_rows < 100, "{}", batch_rows);
                let mut inputs = Vec::new();
                for id in 1..=2 {
                    let chunk = services.meta_store.get_chunk(id).await?;
                    // A plan reads its file once, so the merge gets a new one.
                    let input = chunk_store
                        .chunk_exec(chunk.clone(), partition.clone(), index.clone())
                        .await?;
                    let batches = collect(input, context.clone()).await?;
                    assert!(batches.iter().all(|b| b.num_rows() <= batch_rows));
                    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), ROWS);
                    inputs.push(
                        chunk_store
                            .chunk_exec(chunk, partition.clone(), index.clone())
                            .await?,
                    );
                }
                let main_table = Arc::new(EmptyExec::new(schema.clone()));
                let merged = merge_chunks(1, main_table, inputs, None, None, context).await?;
                let batches = TryStreamExt::try_collect::<Vec<_>>(merged).await?;
                assert!(batches.iter().all(|b| b.num_rows() <= batch_rows));
                let rows = batches.iter().map(|b| b.num_rows()).sum::<usize>();
                assert_eq!(rows, 2 * ROWS);

                let mut left = CHUNKS;
                let mut merged = 2;
                while left > 0 {
                    let partitions = services
                        .meta_store
                        .get_active_partitions_by_index_id(1)
                        .await?;
                    assert_eq!(partitions.len(), 1);
                    let id = partitions[0].get_id();
                    let chunks = services
                        .meta_store
                        .get_chunks_by_partition(id, false)
                        .await?;
                    assert_eq!(chunks.len(), left);
                    compaction.compact(id, DataLoadedSize::new()).await?;
                    left -= merged;
                    // From now on the main table is one of the two inputs that fit.
                    merged = 1;
                }

                let result = service
                    .exec_query(
                        "SELECT count(*), count(distinct a), count(distinct s), min(length(s)) \
                         FROM test.long",
                    )
                    .await?
                    .collect()
                    .await?;
                assert_eq!(
                    result.get_rows()[0],
                    Row::new(vec![
                        TableValue::Int((CHUNKS * ROWS) as i64),
                        TableValue::Int((CHUNKS * ROWS) as i64),
                        TableValue::Int(10),
                        TableValue::Int(4000),
                    ])
                );
                Ok::<(), CubeError>(())
            })
            .await;
    }

    #[tokio::test]
    async fn compaction_wide_string_batches() {
        // Each chunk is read as a single sorted run whose batches keep their on-disk row-group
        // size (larger than the merge output batch size). Feed chunks whose batches exceed the
        // old 8192-row regroup boundary, with non-trivial string widths, so the wide Utf8 columns
        // flow through the k-way merge as inputs rather than being concatenated and re-chunked.
        Config::test("compaction_wide_string_batches")
            .update_config(|mut c| {
                c.partition_split_threshold = 1_000_000;
                c.partition_size_split_threshold_bytes = 1_000_000_000;
                c.compaction_chunks_total_size_threshold = 1_000_000;
                c
            })
            .start_test(async move |services| {
                let service = services.sql_service;
                service
                    .exec_query("CREATE SCHEMA test")
                    .await
                    .unwrap()
                    .collect()
                    .await
                    .unwrap();
                let compaction_service = services
                    .injector
                    .get_service_typed::<dyn CompactionService>()
                    .await;
                service
                    .exec_query("CREATE TABLE test.wide (a int, s text)")
                    .await
                    .unwrap()
                    .collect()
                    .await
                    .unwrap();
                let big = "x".repeat(256);
                // Two inserts of 9000 rows each: one persisted chunk per insert, read back as a
                // ~9000-row batch (above the former 8192-row regroup boundary).
                for chunk in 0..2 {
                    let base = chunk * 9000;
                    let values = (0..9000)
                        .map(|i| format!("({}, '{}')", base + i, big))
                        .collect::<Vec<_>>()
                        .join(",");
                    service
                        .exec_query(&format!("INSERT INTO test.wide (a, s) VALUES {}", values))
                        .await
                        .unwrap()
                        .collect()
                        .await
                        .unwrap();
                }

                compaction_service
                    .compact(1, DataLoadedSize::new())
                    .await
                    .unwrap();

                let partitions = services
                    .meta_store
                    .get_active_partitions_by_index_id(1)
                    .await
                    .unwrap();
                assert_eq!(partitions.len(), 1);
                assert_eq!(partitions[0].get_row().main_table_row_count(), 18000);

                let result = service
                    .exec_query(
                        "SELECT count(*), min(a), max(a), min(length(s)), max(length(s)) FROM test.wide",
                    )
                    .await
                    .unwrap()
                    .collect()
                    .await
                    .unwrap();
                assert_eq!(
                    result.get_rows()[0],
                    Row::new(vec![
                        TableValue::Int(18000),
                        TableValue::Int(0),
                        TableValue::Int(17999),
                        TableValue::Int(256),
                        TableValue::Int(256),
                    ])
                );
                Ok::<(), CubeError>(())
            })
            .await;
    }
}

struct MultiSplit {
    meta: Arc<dyn MetaStore>,
    fs: Arc<dyn RemoteFs>,
    metadata_cache_factory: Arc<dyn CubestoreMetadataCacheFactory>,
    metastore_batch_rpc: bool,
    keys: Vec<Row>,
    key_len: usize,
    multi_partition_id: u64,
    new_multi_parts: Vec<IdRow<MultiPartition>>,
    new_multi_rows: Vec<u64>,
    old_partitions: Vec<(IdRow<Partition>, Vec<IdRow<Chunk>>)>,
    new_partitions: Vec<IdRow<Partition>>,
    new_partition_rows: Vec<u64>,
    uploads: Vec<JoinHandle<Result<u64, CubeError>>>,
}

impl MultiSplit {
    fn new(
        meta: Arc<dyn MetaStore>,
        fs: Arc<dyn RemoteFs>,
        metadata_cache_factory: Arc<dyn CubestoreMetadataCacheFactory>,
        metastore_batch_rpc: bool,
        keys: Vec<Row>,
        key_len: usize,
        multi_partition_id: u64,
        new_multi_parts: Vec<IdRow<MultiPartition>>,
    ) -> MultiSplit {
        let new_multi_rows = vec![0; new_multi_parts.len()];
        MultiSplit {
            meta,
            fs,
            metadata_cache_factory,
            metastore_batch_rpc,
            keys,
            key_len,
            multi_partition_id,
            new_multi_parts,
            new_multi_rows,
            old_partitions: Vec::new(),
            new_partitions: Vec::new(),
            new_partition_rows: Vec::new(),
            uploads: Vec::new(),
        }
    }

    async fn split_single_partition(&mut self, p: PartitionData) -> Result<(), CubeError> {
        let mchildren = &self.new_multi_parts;
        let mrow_counts = &mut self.new_multi_rows;
        let old_partitions = &mut self.old_partitions;
        let new_partitions = &mut self.new_partitions;
        let new_partition_rows = &mut self.new_partition_rows;
        let uploads = &mut self.uploads;

        let child_defs = mchildren
            .iter()
            .map(|mc| {
                let c = Partition::new_child(&p.partition, Some(mc.get_id()));
                c.update_min_max_and_row_count(
                    mc.get_row().min_row().cloned(),
                    mc.get_row().max_row().cloned(),
                    0,
                    None,
                    None,
                )
            })
            .collect::<Vec<_>>();
        let children = if self.metastore_batch_rpc {
            self.meta.create_partitions(child_defs).await?
        } else {
            let mut children = Vec::with_capacity(child_defs.len());
            for c in child_defs {
                children.push(self.meta.create_partition(c).await?);
            }
            children
        };

        let mut in_files = Vec::new();
        collect_remote_files(&p, &mut in_files);
        for (f, _) in &mut in_files {
            *f = self.fs.local_file(f.clone()).await?;
        }

        let mut out_files = Vec::with_capacity(children.len());
        let mut out_remote_paths = Vec::with_capacity(children.len());
        for c in &children {
            let remote_path = partition_file_name(c.get_id(), c.get_row().suffix());
            out_files.push(self.fs.temp_upload_path(remote_path.clone()).await?);
            out_remote_paths.push(remote_path);
        }

        let out_files = scopeguard::guard(out_files, |files| {
            for f in files {
                ensure_temp_file_is_dropped(f);
            }
        });

        let table = self
            .meta
            .get_table_by_id(p.index.get_row().table_id())
            .await?;
        let store = ParquetTableStore::new(
            p.index.get_row().clone(),
            ROW_GROUP_SIZE,
            self.metadata_cache_factory.clone(),
        );
        let task_context = QueryPlannerImpl::make_execution_context(
            self.metadata_cache_factory
                .cache_factory()
                .make_session_config(),
        )
        .task_ctx();
        let records = if !in_files.is_empty() {
            read_files(
                &in_files.into_iter().map(|(f, _)| f).collect::<Vec<_>>(),
                self.metadata_cache_factory.cache_factory().as_ref(),
                self.key_len,
                None,
                Arc::new(store.arrow_schema()),
            )
            .await?
            .execute(0, task_context)?
        } else {
            EmptyExec::new(Arc::new(store.arrow_schema())).execute(0, task_context)?
        };
        let row_counts = write_to_files_by_keys(
            records,
            store,
            &table,
            out_files.to_vec(),
            self.keys.clone(),
        )
        .await?;

        for i in 0..row_counts.len() {
            mrow_counts[i] += row_counts[i] as u64;
        }
        old_partitions.push((p.partition, p.chunks));
        assert_eq!(children.len(), row_counts.len());
        new_partitions.extend(children);
        new_partition_rows.extend(row_counts.iter().map(|n| *n as u64));
        for i in 0..row_counts.len() {
            if row_counts[i] == 0 {
                continue;
            }
            let fs = self.fs.clone();
            let local_path = out_files[i].to_string();
            let remote_path = out_files[i].to_string();
            uploads.push(cube_ext::spawn(async move {
                fs.upload_file(local_path, remote_path).await
            }));
        }
        Ok(())
    }

    async fn finish(self, initial_split: bool) -> Result<(), CubeError> {
        let mut upload_res = Vec::new();
        for u in self.uploads {
            upload_res.push(u.await??);
        }

        let mids = self
            .new_multi_parts
            .into_iter()
            .map(|p| p.get_id())
            .collect_vec();
        self.meta
            .commit_multi_partition_split(
                self.multi_partition_id,
                mids,
                self.new_multi_rows,
                self.old_partitions,
                self.new_partitions
                    .clone()
                    .into_iter()
                    .zip_eq(upload_res.into_iter())
                    .collect(),
                self.new_partition_rows,
                initial_split,
            )
            .await
    }
}
