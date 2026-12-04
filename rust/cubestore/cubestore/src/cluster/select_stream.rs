use crate::cluster::message::NetworkMessage;
use crate::cluster::MessageStream;
use crate::queryplanner::query_executor::{regroup_batch_onto, SerializedRecordBatchStream};
use crate::CubeError;
use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::physical_plan::SendableRecordBatchStream;
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio::sync::{mpsc, OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinHandle;

/// One message of a select result produced as a stream. A stream that does not end with
/// [SelectStreamItem::End] was cut short, whatever its producer reports.
#[derive(Serialize, Deserialize, Debug)]
pub enum SelectStreamItem {
    Schema(SchemaRef),
    Batch(SerializedRecordBatchStream),
    End,
}

impl SelectStreamItem {
    fn byte_size(&self) -> usize {
        match self {
            SelectStreamItem::Batch(b) => b.byte_size(),
            SelectStreamItem::Schema(_) | SelectStreamItem::End => 0,
        }
    }
}

/// Where a producer puts its items. `false` means the consumer is gone and the producer should
/// stop.
#[async_trait]
pub trait SelectStreamSink: Send {
    async fn send(&mut self, item: SelectStreamItem) -> bool;
}

/// Runs a worker plan's output into `sink`: the schema, the batches cut to `max_batch_rows`, and
/// [SelectStreamItem::End] unless the consumer left first.
pub async fn produce_select_stream(
    schema: SchemaRef,
    mut stream: SendableRecordBatchStream,
    max_batch_rows: usize,
    compress: bool,
    sink: &mut dyn SelectStreamSink,
) -> Result<(), CubeError> {
    if !sink.send(SelectStreamItem::Schema(schema.clone())).await {
        return Ok(());
    }
    let mut pieces = Vec::new();
    while let Some(batch) = stream.next().await {
        regroup_batch_onto(batch?, max_batch_rows, &mut pieces)?;
        let serialized = SerializedRecordBatchStream::write_with_compression(
            &schema,
            pieces.split_off(0),
            compress,
        )?;
        for b in serialized {
            if !sink.send(SelectStreamItem::Batch(b)).await {
                return Ok(());
            }
        }
    }
    sink.send(SelectStreamItem::End).await;
    Ok(())
}

type BufferedItem = (SelectStreamItem, Option<OwnedSemaphorePermit>);

/// The producer half of the buffer between a producer and the network. With a byte budget, a
/// send waits while the unread batches already hold the budget.
pub struct BufferedSender {
    tx: mpsc::UnboundedSender<BufferedItem>,
    budget: Option<Arc<Semaphore>>,
    budget_bytes: usize,
}

#[async_trait]
impl SelectStreamSink for BufferedSender {
    async fn send(&mut self, item: SelectStreamItem) -> bool {
        let permit = match &self.budget {
            None => None,
            Some(budget) => {
                // A batch larger than the whole budget still has to pass, alone.
                let bytes = item
                    .byte_size()
                    .min(self.budget_bytes)
                    .min(u32::MAX as usize) as u32;
                match budget.clone().acquire_many_owned(bytes).await {
                    Ok(p) => Some(p),
                    // Closed by the consumer on drop.
                    Err(_) => return false,
                }
            }
        };
        self.tx.send((item, permit)).is_ok()
    }
}

/// `budget_bytes == 0` means no limit.
pub fn select_stream_buffer(budget_bytes: usize) -> (BufferedSender, BufferedReceiver) {
    let budget_bytes = budget_bytes.min(Semaphore::MAX_PERMITS);
    let (tx, rx) = mpsc::unbounded_channel();
    let budget = (budget_bytes != 0).then(|| Arc::new(Semaphore::new(budget_bytes)));
    (
        BufferedSender {
            tx,
            budget: budget.clone(),
            budget_bytes,
        },
        BufferedReceiver { rx, budget },
    )
}

pub struct BufferedReceiver {
    rx: mpsc::UnboundedReceiver<BufferedItem>,
    budget: Option<Arc<Semaphore>>,
}

impl Drop for BufferedReceiver {
    fn drop(&mut self) {
        // Wakes a producer waiting for budget, so it sees the consumer is gone.
        if let Some(b) = &self.budget {
            b.close();
        }
    }
}

/// A select result read from a [BufferedReceiver] as [NetworkMessage]s. Succeeds only if the
/// producer sent [SelectStreamItem::End] and `outcome` reports success; dropping it stops the
/// producer.
pub struct SelectResultStream {
    items: BufferedReceiver,
    outcome: Option<JoinHandle<Result<(), CubeError>>>,
    schema_sent: bool,
}

impl SelectResultStream {
    pub fn new(items: BufferedReceiver, outcome: JoinHandle<Result<(), CubeError>>) -> Self {
        Self {
            items,
            outcome: Some(outcome),
            schema_sent: false,
        }
    }

    async fn outcome(&mut self) -> Result<(), CubeError> {
        match self.outcome.take() {
            None => Err(CubeError::internal(
                "select stream outcome read twice".to_string(),
            )),
            Some(h) => h.await?,
        }
    }

    fn failure(&self, e: CubeError) -> (NetworkMessage, bool) {
        if self.schema_sent {
            (NetworkMessage::SelectResultBatch(Err(e)), true)
        } else {
            (NetworkMessage::SelectResultSchema(Err(e)), true)
        }
    }
}

#[async_trait]
impl MessageStream for SelectResultStream {
    async fn next(&mut self) -> (NetworkMessage, bool) {
        match self.items.rx.recv().await.map(|(item, _permit)| item) {
            Some(SelectStreamItem::Schema(s)) if !self.schema_sent => {
                self.schema_sent = true;
                (NetworkMessage::SelectResultSchema(Ok(s)), false)
            }
            Some(SelectStreamItem::Batch(b)) if self.schema_sent => {
                (NetworkMessage::SelectResultBatch(Ok(Some(b))), false)
            }
            Some(SelectStreamItem::End) if self.schema_sent => match self.outcome().await {
                Ok(()) => (NetworkMessage::SelectResultBatch(Ok(None)), true),
                Err(e) => self.failure(e),
            },
            Some(item) => self.failure(CubeError::internal(format!(
                "unexpected select stream item: {:?}",
                item
            ))),
            None => {
                let e = match self.outcome().await {
                    Err(e) => e,
                    Ok(()) => {
                        CubeError::internal("select stream ended before its end marker".to_string())
                    }
                };
                self.failure(e)
            }
        }
    }
}

#[cfg(not(target_os = "windows"))]
pub use ipc::*;

#[cfg(not(target_os = "windows"))]
mod ipc {
    use super::*;
    use ipc_channel::ipc::{IpcReceiver, IpcSender};

    /// A sink across processes. Each send blocks until the receiving process has room for it.
    pub struct IpcSink {
        sender: Option<IpcSender<SelectStreamItem>>,
    }

    impl IpcSink {
        pub fn new(sender: IpcSender<SelectStreamItem>) -> Self {
            Self {
                sender: Some(sender),
            }
        }
    }

    #[async_trait]
    impl SelectStreamSink for IpcSink {
        async fn send(&mut self, item: SelectStreamItem) -> bool {
            let Some(sender) = self.sender.take() else {
                return false;
            };
            match tokio::task::spawn_blocking(move || sender.send(item).map(|()| sender)).await {
                Ok(Ok(sender)) => {
                    self.sender = Some(sender);
                    true
                }
                Ok(Err(_)) | Err(_) => false,
            }
        }
    }

    /// Moves items from another process into `sink` on a blocking thread, until the producer
    /// drops its end or the sink's consumer is gone. Dropping the receiver makes the producer's
    /// next send fail, which is how it learns to stop.
    pub fn pump_ipc_into(receiver: IpcReceiver<SelectStreamItem>, mut sink: BufferedSender) {
        let handle = tokio::runtime::Handle::current();
        std::thread::spawn(move || {
            while let Ok(item) = receiver.recv() {
                if !handle.block_on(sink.send(item)) {
                    break;
                }
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use std::time::Duration;

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, true)]))
    }

    fn batch(values: Vec<i64>) -> RecordBatch {
        RecordBatch::try_new(schema(), vec![Arc::new(Int64Array::from(values))]).unwrap()
    }

    fn input(batches: Vec<RecordBatch>) -> SendableRecordBatchStream {
        Box::pin(RecordBatchStreamAdapter::new(
            schema(),
            futures::stream::iter(batches.into_iter().map(Ok)),
        ))
    }

    fn spawn_producer(
        batches: Vec<RecordBatch>,
        max_batch_rows: usize,
        budget: usize,
    ) -> SelectResultStream {
        let (mut tx, rx) = select_stream_buffer(budget);
        let outcome = tokio::spawn(async move {
            produce_select_stream(schema(), input(batches), max_batch_rows, false, &mut tx).await
        });
        SelectResultStream::new(rx, outcome)
    }

    async fn read_all(s: &mut SelectResultStream) -> Result<Vec<RecordBatch>, CubeError> {
        match s.next().await {
            (NetworkMessage::SelectResultSchema(r), _) => r?,
            m => panic!("unexpected {:?}", m.0),
        };
        let mut out = Vec::new();
        loop {
            match s.next().await {
                (NetworkMessage::SelectResultBatch(Ok(Some(b))), false) => out.push(b.read()?),
                (NetworkMessage::SelectResultBatch(Ok(None)), true) => return Ok(out),
                (NetworkMessage::SelectResultBatch(Err(e)), true) => return Err(e),
                m => panic!("unexpected {:?}", m),
            }
        }
    }

    #[tokio::test]
    async fn streams_batches_in_order_cut_to_max_rows() -> Result<(), CubeError> {
        let mut s = spawn_producer(vec![batch(vec![1, 2, 3]), batch(vec![4, 5])], 2, 0);
        let got = read_all(&mut s).await?;
        assert_eq!(
            got,
            vec![batch(vec![1, 2]), batch(vec![3]), batch(vec![4, 5])]
        );
        Ok(())
    }

    #[tokio::test]
    async fn producer_error_reaches_the_consumer() {
        let (mut tx, rx) = select_stream_buffer(0);
        let outcome = tokio::spawn(async move {
            let failing = Box::pin(RecordBatchStreamAdapter::new(
                schema(),
                futures::stream::iter(vec![
                    Ok(batch(vec![1])),
                    Err(datafusion::error::DataFusionError::Execution(
                        "boom".to_string(),
                    )),
                ]),
            ));
            produce_select_stream(schema(), failing, 10, false, &mut tx).await
        });
        let mut s = SelectResultStream::new(rx, outcome);
        let e = read_all(&mut s).await.unwrap_err();
        assert!(e.message.contains("boom"), "{}", e);
    }

    #[tokio::test]
    async fn missing_end_marker_is_an_error() {
        let (mut tx, rx) = select_stream_buffer(0);
        let outcome = tokio::spawn(async move {
            tx.send(SelectStreamItem::Schema(schema())).await;
            let b = SerializedRecordBatchStream::write(&schema(), vec![batch(vec![1])])
                .unwrap()
                .remove(0);
            tx.send(SelectStreamItem::Batch(b)).await;
            // Drops `tx` without End, like a producer cut off mid-stream that reports success.
            Ok(())
        });
        let mut s = SelectResultStream::new(rx, outcome);
        let e = read_all(&mut s).await.unwrap_err();
        assert!(e.message.contains("end marker"), "{}", e);
    }

    #[tokio::test]
    async fn budget_holds_the_producer_until_the_consumer_reads() -> Result<(), CubeError> {
        let one = SerializedRecordBatchStream::write(&schema(), vec![batch(vec![1])])?
            .remove(0)
            .byte_size();
        let (mut tx, mut rx) = select_stream_buffer(one * 2);
        let sent = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let sent_in_producer = sent.clone();
        let producer = tokio::spawn(async move {
            for i in 0..10 {
                let b = SerializedRecordBatchStream::write(&schema(), vec![batch(vec![i])])
                    .unwrap()
                    .remove(0);
                if !tx.send(SelectStreamItem::Batch(b)).await {
                    return;
                }
                sent_in_producer.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(sent.load(std::sync::atomic::Ordering::SeqCst), 2);
        rx.rx.recv().await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(sent.load(std::sync::atomic::Ordering::SeqCst), 3);
        drop(rx);
        tokio::time::timeout(Duration::from_secs(5), producer)
            .await
            .expect("a producer waiting for budget must stop once the consumer is gone")
            .unwrap();
        Ok(())
    }

    #[tokio::test]
    async fn dropped_consumer_stops_the_producer() {
        let (mut tx, rx) = select_stream_buffer(0);
        drop(rx);
        let outcome = produce_select_stream(
            schema(),
            input(vec![batch(vec![1]), batch(vec![2])]),
            10,
            false,
            &mut tx,
        )
        .await;
        assert!(outcome.is_ok());
    }

    #[cfg(not(target_os = "windows"))]
    #[tokio::test]
    async fn ipc_consumer_leaving_mid_stream_stops_the_producer() -> Result<(), CubeError> {
        let (sender, receiver) = ipc_channel::ipc::channel()?;
        let (sink, mut items) = select_stream_buffer(1);
        pump_ipc_into(receiver, sink);
        let producer = tokio::spawn(async move {
            let endless = futures::stream::iter((0..).map(|i| Ok(batch(vec![i]))));
            produce_select_stream(
                schema(),
                Box::pin(RecordBatchStreamAdapter::new(schema(), endless)),
                10,
                false,
                &mut IpcSink::new(sender),
            )
            .await
        });
        for _ in 0..3 {
            items.rx.recv().await.unwrap();
        }
        drop(items);
        tokio::time::timeout(Duration::from_secs(10), producer)
            .await
            .expect("the producer must notice the consumer is gone")
            .unwrap()?;
        Ok(())
    }

    #[cfg(not(target_os = "windows"))]
    #[tokio::test]
    async fn ipc_producer_gone_without_end_is_an_error() -> Result<(), CubeError> {
        let (sender, receiver) = ipc_channel::ipc::channel()?;
        let (sink, items) = select_stream_buffer(0);
        pump_ipc_into(receiver, sink);
        let outcome = tokio::spawn(async move {
            let mut sink = IpcSink::new(sender);
            sink.send(SelectStreamItem::Schema(schema())).await;
            // The process dies here: its end of the channel closes, its status is a failure.
            drop(sink);
            Err(CubeError::internal("subprocess lost".to_string()))
        });
        let mut s = SelectResultStream::new(items, outcome);
        let e = read_all(&mut s).await.unwrap_err();
        assert!(e.message.contains("subprocess lost"), "{}", e);
        Ok(())
    }
}
