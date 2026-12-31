use crate::app_metrics;
use crate::cluster::ingestion::job_processor::{JobProcessResult, JobProcessor};
use crate::cluster::rate_limiter::{ProcessRateLimiter, TaskType, TraceIndex};
use crate::config::ConfigObj;
use crate::import::ImportService;
use crate::metastore::job::{
    job_error_class, Job, JobRunnerPool, JobStatus, JobType, JOB_SHUTTING_DOWN_MESSAGE,
    JOB_TIMED_OUT_MESSAGE,
};
use crate::metastore::table::Table;
use crate::metastore::{IdRow, MetaStore, RowKey, TableId};
use crate::queryplanner::trace_data_loaded::DataLoadedSize;
use crate::store::compaction::CompactionService;
use crate::store::ChunkDataStore;
use crate::telemetry::tracing::{record_error, record_trace_obj};
use crate::util::aborting_join_handle::AbortingJoinHandle;
use crate::{CubeError, CubeErrorCauseType};
use core::mem;
use datafusion::cube_ext;
use futures_timer::Delay;
use log::{debug, error, info};
use std::sync::Arc;
use std::time::Duration;
use std::time::SystemTime;
use tokio::sync::{oneshot, Notify};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, Span};

fn report_job_failure(job_type_tag: String, message: &str, is_panic: bool) {
    app_metrics::JOBS_FAILED.add_with_tags(
        1,
        Some(&vec![
            job_type_tag,
            format!("error_class:{}", job_error_class(message, is_panic)),
        ]),
    );
}

fn record_job_result(job_span: &Span, job_result: &JobProcessResult) {
    job_span.record(
        "cubestore.data_loaded_bytes",
        job_result.data_loaded_size() as u64,
    );
    if let Some(process_memory) = job_result.process_memory() {
        process_memory.record(job_span);
    }
}

fn record_job_table(job_span: &Span, trace_index: &TraceIndex) {
    job_span.record("cubestore.table.id", trace_index.table_id);
    record_trace_obj(job_span, trace_index.trace_obj.as_deref());
}

pub struct JobRunner {
    pub config_obj: Arc<dyn ConfigObj>,
    pub meta_store: Arc<dyn MetaStore>,
    pub chunk_store: Arc<dyn ChunkDataStore>,
    pub compaction_service: Arc<dyn CompactionService>,
    pub import_service: Arc<dyn ImportService>,
    pub process_rate_limiter: Arc<dyn ProcessRateLimiter>,
    pub server_name: String,
    pub notify: Arc<Notify>,
    pub stop_token: CancellationToken,
    pub pool: JobRunnerPool,
    pub job_processor: Arc<dyn JobProcessor>,
}

impl JobRunner {
    pub async fn processing_loop(&self) {
        loop {
            let res = tokio::select! {
                _ = self.stop_token.cancelled() => {
                    let _ = self.job_processor.stop_processing_loops().await;
                    return;
                }
                _ = self.notify.notified() => {
                    self.fetch_and_process().await
                }
            };
            if let Err(e) = res {
                error!("Error in processing loop: {}", e);
            }
        }
    }

    async fn fetch_and_process(&self) -> Result<(), CubeError> {
        let job = self
            .meta_store
            .start_processing_job(self.server_name.to_string(), self.pool)
            .await?;
        if let Some(to_process) = job {
            // A stream import never ends, and a span that never closes is never exported.
            let span = if !is_stream_import(&to_process) {
                crate::work_span!(
                    "Run job",
                    "cubestore.job.id" = to_process.get_id(),
                    "cubestore.job.type" = to_process.get_row().job_type().name(),
                    "cubestore.table.id" = tracing::field::Empty,
                )
            } else {
                Span::none()
            };
            self.run_local(to_process).instrument(span).await?;
            // In case of job queue is in place jump to the next job immediately
            self.notify.notify_one();
        }
        Ok(())
    }

    fn job_timeout(&self, job: &IdRow<Job>) -> Option<Duration> {
        // The router limits the time of writes, and closes their connections when it's over.
        let is_write = matches!(job.get_row().job_type(), JobType::IcebergWrite(_));
        if is_write || is_stream_import(job) {
            return None;
        }
        Some(Duration::from_secs(self.config_obj.import_job_timeout()))
    }

    async fn run_local(&self, job: IdRow<Job>) -> Result<(), CubeError> {
        let start = SystemTime::now();
        let job_id = job.get_id();
        let (mut tx, rx) = oneshot::channel::<()>();
        let meta_store = self.meta_store.clone();
        let heart_beat_timer = cube_ext::spawn(async move {
            loop {
                tokio::select! {
                    _ = tx.closed() => {
                        break;
                    }
                    _ = Delay::new(Duration::from_secs(30)) => {
                        let _ = meta_store.update_heart_beat(job_id).await; // TODO handle result
                    }
                }
            }
        });
        debug!("Running job: {:?}", job);
        let handle = AbortingJoinHandle::new(
            self.route_job(job.get_row())
                .inspect_err(|e| record_error(&Span::current(), e))?,
        );
        // TODO cancel job if this worker isn't job owner anymore
        let res = if let Some(duration) = self.job_timeout(&job) {
            let future = timeout(duration, handle);
            // TODO duplicate
            tokio::select! {
                _ = self.stop_token.cancelled() => {
                    Err(CubeError::user(JOB_SHUTTING_DOWN_MESSAGE.to_string()))
                }
                res = future => {
                    res.map_err(|_| CubeError::user(JOB_TIMED_OUT_MESSAGE.to_string()))
                }
            }
        } else {
            // TODO duplicate
            tokio::select! {
                _ = self.stop_token.cancelled() => {
                    Err(CubeError::user(JOB_SHUTTING_DOWN_MESSAGE.to_string()))
                }
                res = handle => {
                    Ok(res)
                }
            }
        };

        mem::drop(rx);
        heart_beat_timer.await?;
        match &res {
            Err(e) | Ok(Ok(Err(e))) => record_error(&Span::current(), e),
            Ok(Err(e)) if e.is_panic() => {
                record_error(&Span::current(), &CubeError::panic(e.to_string()))
            }
            Ok(Err(e)) => record_error(&Span::current(), &CubeError::internal(e.to_string())),
            Ok(Ok(Ok(()))) => {}
        }
        let job_type_tag = format!("job_type:{}", job.get_row().job_type().name());
        match &res {
            Ok(Ok(Ok(()))) => {
                app_metrics::JOBS_COMPLETED.add_with_tags(1, Some(&vec![job_type_tag]));
            }
            Err(e) | Ok(Ok(Err(e))) => report_job_failure(
                job_type_tag,
                &e.message,
                e.cause == CubeErrorCauseType::Panic,
            ),
            Ok(Err(e)) => report_job_failure(job_type_tag, &e.to_string(), e.is_panic()),
        }
        if let Err(e) = res {
            self.meta_store
                .update_status(job_id, JobStatus::Timeout)
                .await?;
            error!(
                "Running job {} ({:?}): {:?}",
                e.message,
                start.elapsed()?,
                // Job can be removed by the time of fetch
                self.meta_store.get_job(job_id).await.unwrap_or(job)
            );
        } else if let Ok(Err(cube_err)) = res {
            self.meta_store
                .update_status(job_id, JobStatus::Error(cube_err.to_string()))
                .await?;
            error!(
                "Running job join error ({:?}): {:?}",
                start.elapsed()?,
                // Job can be removed by the time of fetch
                self.meta_store.get_job(job_id).await.unwrap_or(job)
            );
        } else if let Ok(Ok(Err(cube_err))) = res {
            self.meta_store
                .update_status(job_id, JobStatus::Error(cube_err.to_string()))
                .await?;
            error!(
                "Error while running job {}: {}",
                job_id,
                cube_err.display_with_backtrace()
            );
            error!(
                "Running job error ({:?}): {:?}",
                start.elapsed()?,
                // Job can be removed by the time of fetch
                self.meta_store.get_job(job_id).await.unwrap_or(job)
            );
        } else {
            let job = self
                .meta_store
                .update_status(job_id, JobStatus::Completed)
                .await?;
            info!("Running job completed ({:?}): {:?}", start.elapsed()?, job);
            // TODO delete jobs on reconciliation
            self.meta_store.delete_job(job_id).await?;
        }
        Ok(())
    }

    fn route_job(&self, job: &Job) -> Result<JoinHandle<Result<(), CubeError>>, CubeError> {
        let job_span = Span::current();
        // spawn here is required in case there's a panic in a job. If job panics worker process loop will survive it.
        match job.job_type() {
            JobType::WalPartitioning => {
                if let RowKey::Table(TableId::WALs, wal_id) = job.row_reference() {
                    let chunk_store = self.chunk_store.clone();
                    let wal_id = *wal_id;
                    Ok(cube_ext::spawn(async move {
                        chunk_store.partition(wal_id).await
                    }))
                } else {
                    Self::fail_job_row_key(job)
                }
            }
            JobType::Repartition => {
                if let RowKey::Table(TableId::Partitions, partition_id) = job.row_reference() {
                    let chunk_store = self.chunk_store.clone();
                    let partition_id = *partition_id;
                    Ok(cube_ext::spawn(async move {
                        chunk_store.repartition(partition_id).await
                    }))
                } else {
                    Self::fail_job_row_key(job)
                }
            }
            JobType::PartitionCompaction => {
                if let RowKey::Table(TableId::Partitions, partition_id) = job.row_reference() {
                    let partition_id = *partition_id;
                    let process_rate_limiter = self.process_rate_limiter.clone();
                    let timeout = Some(Duration::from_secs(self.config_obj.import_job_timeout()));
                    let metastore = self.meta_store.clone();
                    let job_processor = self.job_processor.clone();
                    let job_to_move = job.clone();
                    Ok(cube_ext::spawn(async move {
                        let wait_ms = process_rate_limiter
                            .wait_for_allow(TaskType::Job, timeout)
                            .await?; //TODO config, may be same ad orphaned timeout

                        let (_, _, table, _) =
                            metastore.get_partition_for_compaction(partition_id).await?;
                        let table_id = table.get_id();
                        let trace_obj = metastore.get_trace_obj_by_table_id(table_id).await?;
                        let trace_index = TraceIndex {
                            table_id: Some(table_id),
                            trace_obj,
                        };

                        record_job_table(&job_span, &trace_index);
                        match job_processor.process_job(job_to_move).await {
                            Ok(job_res) => {
                                record_job_result(&job_span, &job_res);
                                process_rate_limiter
                                    .commit_task_usage(
                                        TaskType::Job,
                                        job_res.data_loaded_size() as i64,
                                        wait_ms,
                                        trace_index,
                                    )
                                    .await;
                                Ok(())
                            }
                            Err(e) => Err(e),
                        }
                    }))
                } else {
                    Self::fail_job_row_key(job)
                }
            }
            JobType::InMemoryChunksCompaction => {
                if let RowKey::Table(TableId::Partitions, partition_id) = job.row_reference() {
                    let compaction_service = self.compaction_service.clone();
                    let partition_id = *partition_id;
                    log::warn!(
                        "JobType::InMemoryChunksCompaction is deprecated and should not be used"
                    );
                    Ok(cube_ext::spawn(async move {
                        compaction_service
                            .compact_in_memory_chunks(partition_id)
                            .await
                    }))
                } else {
                    Self::fail_job_row_key(job)
                }
            }
            JobType::NodeInMemoryChunksCompaction(_) => {
                if let RowKey::Table(TableId::Tables, _) = job.row_reference() {
                    let compaction_service = self.compaction_service.clone();
                    let node_name = self.server_name.clone();
                    Ok(cube_ext::spawn(async move {
                        compaction_service
                            .compact_node_in_memory_chunks(node_name)
                            .await
                    }))
                } else {
                    Self::fail_job_row_key(job)
                }
            }
            JobType::MultiPartitionSplit => {
                if let RowKey::Table(TableId::MultiPartitions, _) = job.row_reference() {
                    let job_to_move = job.clone();
                    let job_processor = self.job_processor.clone();
                    Ok(cube_ext::spawn(async move {
                        job_processor
                            .process_job(job_to_move)
                            .await
                            .map(|job_res| record_job_result(&job_span, &job_res))
                    }))
                } else {
                    Self::fail_job_row_key(job)
                }
            }
            JobType::FinishMultiSplit => {
                if let RowKey::Table(TableId::MultiPartitions, _) = job.row_reference() {
                    let job_to_move = job.clone();
                    let job_processor = self.job_processor.clone();
                    Ok(cube_ext::spawn(async move {
                        job_processor
                            .process_job(job_to_move)
                            .await
                            .map(|job_res| record_job_result(&job_span, &job_res))
                    }))
                } else {
                    Self::fail_job_row_key(job)
                }
            }
            JobType::TableImport => {
                if let RowKey::Table(TableId::Tables, _) = job.row_reference() {
                    let job_to_move = job.clone();
                    let job_processor = self.job_processor.clone();
                    Ok(cube_ext::spawn(async move {
                        job_processor
                            .process_job(job_to_move)
                            .await
                            .map(|job_res| record_job_result(&job_span, &job_res))
                    }))
                } else {
                    Self::fail_job_row_key(job)
                }
            }
            JobType::TableImportCSV(location) => {
                if let RowKey::Table(TableId::Tables, table_id) = job.row_reference() {
                    let table_id = *table_id;
                    let import_service = self.import_service.clone();
                    let location = location.to_string();
                    let process_rate_limiter = self.process_rate_limiter.clone();
                    let timeout = Some(Duration::from_secs(self.config_obj.import_job_timeout()));
                    let metastore = self.meta_store.clone();
                    let job_to_move = job.clone();
                    let job_processor = self.job_processor.clone();
                    Ok(cube_ext::spawn(async move {
                        let is_streaming = Table::is_stream_location(&location);
                        let data_loaded_size = if is_streaming {
                            None
                        } else {
                            Some(DataLoadedSize::new())
                        };
                        if !is_streaming {
                            let wait_ms = process_rate_limiter
                                .wait_for_allow(TaskType::Job, timeout)
                                .await?; //TODO config, may be same ad orphaned timeout
                            let trace_obj = metastore.get_trace_obj_by_table_id(table_id).await?;
                            let trace_index = TraceIndex {
                                table_id: Some(table_id),
                                trace_obj,
                            };
                            record_job_table(&job_span, &trace_index);
                            match job_processor.process_job(job_to_move).await {
                                Ok(job_res) => {
                                    record_job_result(&job_span, &job_res);
                                    process_rate_limiter
                                        .commit_task_usage(
                                            TaskType::Job,
                                            job_res.data_loaded_size() as i64,
                                            wait_ms,
                                            trace_index,
                                        )
                                        .await;
                                    Ok(())
                                }
                                Err(e) => Err(e),
                            }
                        } else {
                            import_service
                                .clone()
                                .import_table_part(table_id, &location, data_loaded_size.clone())
                                .await
                        }
                    }))
                } else {
                    Self::fail_job_row_key(job)
                }
            }
            JobType::RepartitionChunk => {
                if let RowKey::Table(TableId::Chunks, chunk_id) = job.row_reference() {
                    let chunk_store = self.chunk_store.clone();
                    let chunk_id = *chunk_id;
                    let process_rate_limiter = self.process_rate_limiter.clone();
                    let timeout = Some(Duration::from_secs(self.config_obj.import_job_timeout()));
                    let metastore = self.meta_store.clone();
                    let job_to_move = job.clone();
                    let job_processor = self.job_processor.clone();
                    Ok(cube_ext::spawn(async move {
                        let wait_ms = process_rate_limiter
                            .wait_for_allow(TaskType::Job, timeout)
                            .await?; //TODO config, may be same ad orphaned timeout
                        let chunk = metastore.get_chunk(chunk_id).await?;
                        if !chunk.get_row().in_memory() {
                            let (_, _, table, _) = metastore
                                .get_partition_for_compaction(chunk.get_row().get_partition_id())
                                .await?;
                            let table_id = table.get_id();
                            let trace_obj = metastore.get_trace_obj_by_table_id(table_id).await?;
                            let trace_index = TraceIndex {
                                table_id: Some(table_id),
                                trace_obj,
                            };
                            record_job_table(&job_span, &trace_index);
                            match job_processor.process_job(job_to_move).await {
                                Ok(job_res) => {
                                    record_job_result(&job_span, &job_res);
                                    process_rate_limiter
                                        .commit_task_usage(
                                            TaskType::Job,
                                            job_res.data_loaded_size() as i64,
                                            wait_ms,
                                            trace_index,
                                        )
                                        .await;
                                    Ok(())
                                }
                                Err(e) => Err(e),
                            }
                        } else {
                            chunk_store
                                .repartition_chunk(chunk_id, DataLoadedSize::new())
                                .await
                        }
                    }))
                } else {
                    Self::fail_job_row_key(job)
                }
            }
            JobType::IcebergWrite(_) => {
                let job_to_move = job.clone();
                let job_processor = self.job_processor.clone();
                Ok(cube_ext::spawn(async move {
                    job_processor
                        .process_job(job_to_move)
                        .await
                        .map(|job_res| record_job_result(&job_span, &job_res))
                }))
            }
            JobType::RepartitionRange(_) => {
                if let RowKey::Table(TableId::Chunks, start_chunk_id) = job.row_reference() {
                    let start_chunk_id = *start_chunk_id;
                    let process_rate_limiter = self.process_rate_limiter.clone();
                    let timeout = Some(Duration::from_secs(self.config_obj.import_job_timeout()));
                    let metastore = self.meta_store.clone();
                    let job_to_move = job.clone();
                    let job_processor = self.job_processor.clone();
                    Ok(cube_ext::spawn(async move {
                        let wait_ms = process_rate_limiter
                            .wait_for_allow(TaskType::Job, timeout)
                            .await?;
                        let chunk = metastore.get_chunk(start_chunk_id).await?;
                        let (_, _, table, _) = metastore
                            .get_partition_for_compaction(chunk.get_row().get_partition_id())
                            .await?;
                        let table_id = table.get_id();
                        let trace_obj = metastore.get_trace_obj_by_table_id(table_id).await?;
                        let trace_index = TraceIndex {
                            table_id: Some(table_id),
                            trace_obj,
                        };
                        record_job_table(&job_span, &trace_index);
                        match job_processor.process_job(job_to_move).await {
                            Ok(job_res) => {
                                record_job_result(&job_span, &job_res);
                                process_rate_limiter
                                    .commit_task_usage(
                                        TaskType::Job,
                                        job_res.data_loaded_size() as i64,
                                        wait_ms,
                                        trace_index,
                                    )
                                    .await;
                                Ok(())
                            }
                            Err(e) => Err(e),
                        }
                    }))
                } else {
                    Self::fail_job_row_key(job)
                }
            }
            // Defense-in-depth: start_processing_job never selects an Unknown job, so
            // this arm is not a live path — it just guarantees we never panic on one.
            JobType::Unknown => Err(CubeError::internal(format!(
                "Unknown job type, likely written by a newer CubeStore version: {:?}",
                job
            ))),
        }
    }

    fn fail_job_row_key(job: &Job) -> Result<JoinHandle<Result<(), CubeError>>, CubeError> {
        Err(CubeError::internal(format!(
            "Incorrect row key for {:?}: {:?}",
            job,
            job.row_reference()
        )))
    }
}

fn is_stream_import(job: &IdRow<Job>) -> bool {
    match job.get_row().job_type() {
        JobType::TableImportCSV(location) => Table::is_stream_location(location),
        _ => false,
    }
}
