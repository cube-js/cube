//! A file that several partitions write at the same time, and that can be read meanwhile.

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::ipc::writer::{IpcWriteOptions, StreamWriter};
use datafusion::arrow::ipc::CompressionType;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::{SpillFile, SpillWriter, TaskContext};
use std::fs::File;
use std::io::{Cursor, Read, Seek, SeekFrom};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use tokio::sync::watch;

const MAGIC: &[u8; 8] = b"CSSTAGE1";
/// Batches in memory for each partition once the disk is full.
const MAX_IN_MEMORY: usize = 2;

/// Place of a batch in the file: offset and length.
type Place = (u64, u64);

enum Chunk {
    File(Place),
    /// `None` after it was read.
    Memory(Option<RecordBatch>),
}

#[derive(Default)]
struct Partition {
    chunks: Vec<Chunk>,
    in_memory: usize,
    is_done: bool,
}

#[derive(Default)]
struct State {
    partitions: Vec<Partition>,
    error: Option<Arc<DataFusionError>>,
}

struct Output {
    /// `None` once the disk is full.
    writer: Option<Box<dyn SpillWriter>>,
    size: u64,
}

/// What the spools of a node may take together of the disk space for queries. The rest is for steps
/// that can't go on without it.
pub struct SpoolSpace {
    limit: u64,
    used: AtomicU64,
}

impl SpoolSpace {
    pub fn new(limit: u64) -> Arc<Self> {
        let used = AtomicU64::new(0);
        Arc::new(Self { limit, used })
    }
}

/// The space that a file takes, until it is dropped.
struct Reserved {
    space: Arc<SpoolSpace>,
    bytes: AtomicU64,
}

impl Reserved {
    fn grow(&self, bytes: u64) -> bool {
        let grow = |used: u64| Some(used + bytes).filter(|used| *used <= self.space.limit);
        let relaxed = Ordering::Relaxed;
        let grown = self.space.used.fetch_update(relaxed, relaxed, grow).is_ok();
        if grown {
            self.bytes.fetch_add(bytes, relaxed);
        }
        grown
    }
}

impl Drop for Reserved {
    fn drop(&mut self) {
        let bytes = *self.bytes.get_mut();
        self.space.used.fetch_sub(bytes, Ordering::Relaxed);
    }
}

/// A file with all rows of a spool. It is deleted when this is dropped.
pub struct CompleteFile {
    file: Arc<dyn SpillFile>,
    pub size: u64,
    _reserved: Arc<Reserved>,
}

impl CompleteFile {
    pub fn path(&self) -> Result<&Path> {
        local_path(self.file.as_ref())
    }
}

pub struct Spool {
    file: Arc<dyn SpillFile>,
    reserved: Arc<Reserved>,
    output: Mutex<Output>,
    state: watch::Sender<State>,
}

impl Spool {
    /// The file counts as one that the query spills to disk.
    pub fn new(partitions: usize, context: &TaskContext, space: &Arc<SpoolSpace>) -> Result<Self> {
        let disk = &context.runtime_env().disk_manager;
        let file = disk.create_tmp_file("storing the result of an Iceberg stage")?;
        let state = State {
            partitions: (0..partitions).map(|_| Partition::default()).collect(),
            error: None,
        };
        Ok(Self {
            output: Mutex::new(Output {
                writer: Some(file.open_writer()?),
                size: 0,
            }),
            file,
            reserved: Arc::new(Reserved {
                space: space.clone(),
                bytes: AtomicU64::new(0),
            }),
            state: watch::Sender::new(state),
        })
    }

    fn output(&self) -> MutexGuard<'_, Output> {
        // A panic while it is held leaves no writer behind that the state doesn't match.
        self.output.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Returns false if there is no space left. The query can go on without it.
    fn write_file(&self, partition: usize, batch: &RecordBatch) -> Result<bool> {
        if self.output().writer.is_none() {
            return Ok(false);
        }
        let bytes = encode(batch)?;
        let mut output = self.output();
        // Without a writer until this is done, because a part of the bytes can be in the file.
        let Some(mut writer) = output.writer.take() else {
            return Ok(false);
        };
        if !self.reserved.grow(bytes.len() as u64) {
            return Ok(false);
        }
        if let Err(e) = writer.write_all(&bytes) {
            log::warn!("Can't store all of the result of an Iceberg stage: {}", e);
            return Ok(false);
        }
        output.writer = Some(writer);
        let place = (output.size, bytes.len() as u64);
        output.size += place.1;
        drop(output);
        self.state
            .send_modify(|s| s.partitions[partition].chunks.push(Chunk::File(place)));
        Ok(true)
    }

    /// Waits for the reader if the batch has to stay in memory.
    pub async fn write(&self, partition: usize, batch: RecordBatch) -> Result<()> {
        if self.write_file(partition, &batch)? {
            return Ok(());
        }
        let mut state = self.state.subscribe();
        // Only fails if the sender is dropped, which `self` holds.
        let _ = state
            .wait_for(|s| s.partitions[partition].in_memory < MAX_IN_MEMORY)
            .await;
        self.state.send_modify(|s| {
            let partition = &mut s.partitions[partition];
            partition.in_memory += 1;
            partition.chunks.push(Chunk::Memory(Some(batch)));
        });
        Ok(())
    }

    pub fn finish(&self, partition: usize) {
        self.state
            .send_modify(|s| s.partitions[partition].is_done = true);
    }

    pub fn fail(&self, error: DataFusionError) {
        self.state.send_modify(|s| {
            s.error.get_or_insert(Arc::new(error));
        });
    }

    /// Completes the file. `None` if it lacks some of the rows.
    pub fn complete(&self) -> Result<Option<CompleteFile>> {
        let index = {
            let state = self.state.borrow();
            let partitions = state.partitions.iter().map(|p| {
                let places = p.chunks.iter().map(|chunk| match chunk {
                    Chunk::File(place) => Some(*place),
                    Chunk::Memory(_) => None,
                });
                places.collect::<Option<Vec<_>>>()
            });
            partitions.collect::<Option<Vec<_>>>()
        };
        let mut output = self.output();
        let (Some(index), Some(mut writer)) = (index, output.writer.take()) else {
            return Ok(None);
        };
        let mut end =
            serde_json::to_vec(&index).map_err(|e| DataFusionError::External(e.into()))?;
        end.extend((end.len() as u64).to_le_bytes());
        end.extend(MAGIC);
        writer.write_all(&end)?;
        writer.flush()?;
        writer.finish()?;
        output.size += end.len() as u64;
        Ok(Some(CompleteFile {
            file: self.file.clone(),
            size: output.size,
            _reserved: self.reserved.clone(),
        }))
    }

    pub fn reader(self: &Arc<Self>, partition: usize) -> Result<SpoolReader> {
        Ok(SpoolReader {
            file: File::open(local_path(self.file.as_ref())?)?,
            spool: self.clone(),
            state: self.state.subscribe(),
            partition,
            next: 0,
        })
    }
}

/// Reads a partition while it is written.
pub struct SpoolReader {
    spool: Arc<Spool>,
    state: watch::Receiver<State>,
    file: File,
    partition: usize,
    next: usize,
}

impl SpoolReader {
    pub async fn next(&mut self) -> Result<Option<RecordBatch>> {
        let (partition, next) = (self.partition, self.next);
        let place = {
            let state = self.state.wait_for(|s| {
                let partition = &s.partitions[partition];
                s.error.is_some() || partition.chunks.len() > next || partition.is_done
            });
            let state = state.await.map_err(|_| {
                DataFusionError::Internal("The result of a stage is gone".to_string())
            })?;
            if let Some(error) = &state.error {
                return Err(DataFusionError::Shared(error.clone()));
            }
            match state.partitions[partition].chunks.get(next) {
                None => return Ok(None),
                Some(Chunk::File(place)) => Some(*place),
                Some(Chunk::Memory(_)) => None,
            }
        };
        self.next += 1;
        if let Some(place) = place {
            return read_chunk(&mut self.file, place).map(Some);
        }
        let mut batch = None;
        self.spool.state.send_modify(|s| {
            let partition = &mut s.partitions[partition];
            if let Some(Chunk::Memory(chunk)) = partition.chunks.get_mut(next) {
                batch = chunk.take();
                partition.in_memory -= 1;
            }
        });
        Ok(batch)
    }
}

/// A complete file, which can be read any number of times.
pub struct StageFile {
    partitions: Vec<Vec<Place>>,
}

impl StageFile {
    pub fn open(path: &Path) -> Result<Self> {
        let mut file = File::open(path)?;
        let size = file.metadata()?.len();
        let broken = || DataFusionError::Execution("The file of a stage is broken".to_string());
        let end = size.checked_sub(16).ok_or_else(broken)?;
        file.seek(SeekFrom::Start(end))?;
        let (mut length, mut magic) = ([0; 8], [0; 8]);
        file.read_exact(&mut length)?;
        file.read_exact(&mut magic)?;
        let length = u64::from_le_bytes(length);
        let start = end.checked_sub(length).ok_or_else(broken)?;
        if &magic != MAGIC {
            return Err(broken());
        }
        let index = read_bytes(&mut file, (start, length))?;
        Ok(Self {
            partitions: serde_json::from_slice(&index).map_err(|_| broken())?,
        })
    }

    pub fn places(&self, partition: usize) -> Vec<Place> {
        self.partitions.get(partition).cloned().unwrap_or_default()
    }
}

fn local_path(file: &dyn SpillFile) -> Result<&Path> {
    file.path()
        .ok_or_else(|| DataFusionError::Internal("Spill files are not on a disk".to_string()))
}

fn encode(batch: &RecordBatch) -> Result<Vec<u8>> {
    let options =
        IpcWriteOptions::default().try_with_compression(Some(CompressionType::LZ4_FRAME))?;
    let mut writer = StreamWriter::try_new_with_options(Vec::new(), &batch.schema(), options)?;
    writer.write(batch)?;
    Ok(writer.into_inner()?)
}

fn read_bytes(file: &mut File, (offset, length): Place) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    file.seek(SeekFrom::Start(offset))?;
    file.take(length).read_to_end(&mut bytes)?;
    if bytes.len() as u64 != length {
        return Err(DataFusionError::Execution(
            "The file of a stage ends too early".to_string(),
        ));
    }
    Ok(bytes)
}

pub fn read_chunk(file: &mut File, place: Place) -> Result<RecordBatch> {
    let bytes = read_bytes(file, place)?;
    let batch = StreamReader::try_new(Cursor::new(bytes), None)?.next();
    batch
        .transpose()?
        .ok_or_else(|| DataFusionError::Execution("The file of a stage lacks a batch".to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{ArrayRef, Int64Array};
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;

    fn batch(n: i64) -> RecordBatch {
        let numbers = Arc::new(Int64Array::from_iter_values(n..n + 1000)) as ArrayRef;
        RecordBatch::try_from_iter([("n", numbers)]).unwrap()
    }

    fn spool(max_size: u64) -> Arc<Spool> {
        let runtime = RuntimeEnvBuilder::new().with_max_temp_directory_size(max_size);
        let context = TaskContext::default().with_runtime(runtime.build_arc().unwrap());
        Arc::new(Spool::new(2, &context, &SpoolSpace::new(u64::MAX)).unwrap())
    }

    #[tokio::test]
    async fn spools_share_their_space() {
        let space = SpoolSpace::new(20_000);
        let new = || Spool::new(1, &TaskContext::default(), &space).unwrap();
        let (first, second) = (new(), new());
        first.write(0, batch(0)).await.unwrap();
        let size = space.used.load(Ordering::Relaxed);
        assert!(size > 0);
        while first.write_file(0, &batch(0)).unwrap() {}
        assert!(!second.write_file(0, &batch(0)).unwrap());
        assert!(space.used.load(Ordering::Relaxed) <= space.limit);

        drop((first, second));
        assert_eq!(space.used.load(Ordering::Relaxed), 0);
        let third = new();
        third.write(0, batch(0)).await.unwrap();
        // The file takes the space until it is stored elsewhere.
        let file = third.complete().unwrap().unwrap();
        drop(third);
        assert_eq!(space.used.load(Ordering::Relaxed), size);
        drop(file);
        assert_eq!(space.used.load(Ordering::Relaxed), 0);
    }

    async fn read_all(mut reader: SpoolReader) -> Vec<RecordBatch> {
        let mut batches = Vec::new();
        while let Some(batch) = reader.next().await.unwrap() {
            batches.push(batch);
        }
        batches
    }

    #[tokio::test]
    async fn writes_ahead_of_readers() {
        let spool = spool(1 << 30);
        for n in 0..10 {
            spool.write(n as usize % 2, batch(n)).await.unwrap();
        }
        let mut early = spool.reader(0).unwrap();
        assert_eq!(early.next().await.unwrap(), Some(batch(0)));
        spool.finish(0);
        spool.finish(1);
        assert_eq!(read_all(early).await, [2, 4, 6, 8].map(batch));

        let file = spool.complete().unwrap().unwrap();
        let (path, size) = (file.path().unwrap(), file.size);
        assert_eq!(std::fs::metadata(path).unwrap().len(), size);
        let stage = StageFile::open(path).unwrap();
        let mut opened = File::open(path).unwrap();
        let read = stage.places(1).into_iter();
        let read = read.map(|place| read_chunk(&mut opened, place).unwrap());
        assert_eq!(read.collect::<Vec<_>>(), [1, 3, 5, 7, 9].map(batch));

        let broken = File::options().write(true).open(path).unwrap();
        broken.set_len(size - 1).unwrap();
        assert!(StageFile::open(path).is_err());
    }

    #[tokio::test]
    async fn a_full_disk_makes_the_writer_wait() {
        let spool = spool(20_000);
        let writer = spool.clone();
        let written = tokio::spawn(async move {
            for n in 0..10 {
                writer.write(0, batch(n)).await.unwrap();
            }
            writer.finish(0);
        });
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(!written.is_finished());
        let read = read_all(spool.reader(0).unwrap()).await;
        assert_eq!(read, (0..10).map(batch).collect::<Vec<_>>());
        written.await.unwrap();
        assert!(spool.complete().unwrap().is_none());
    }

    #[tokio::test]
    async fn readers_get_the_error() {
        let spool = spool(1 << 30);
        let mut reader = spool.reader(1).unwrap();
        spool.fail(DataFusionError::Execution("broken disk".to_string()));
        let error = reader.next().await.unwrap_err();
        assert!(error.to_string().contains("broken disk"), "{}", error);
    }
}
