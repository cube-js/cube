//! Which node is the main one while a rollout runs the old and the new one side by side.
//!
//! A main node reads the logs of the one before it only once, when it starts. So it first writes its
//! name to a file of the remote storage. A node uploads a change and then reads that file: if its
//! own name is still there, whoever starts later will find the change.
//!
//! A new node can die before it takes over. Until its first snapshot is current, it writes to the
//! file again and again. If that stops, the old node takes the file back.

use crate::metastore::MetaStoreFs;
use crate::CubeError;
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

#[derive(Clone, Copy)]
pub(crate) struct OwnershipTiming {
    /// How often a node that has no snapshot of its own yet writes to the file.
    pub beat: Duration,
    /// A node that hasn't written for this long is dead, unless its snapshot is current.
    pub dead_after: Duration,
    /// How long a node makes no snapshots after another one took over.
    pub no_snapshots: Duration,
}

impl Default for OwnershipTiming {
    fn default() -> Self {
        Self {
            beat: Duration::from_secs(15),
            dead_after: Duration::from_secs(60),
            no_snapshots: Duration::from_secs(600),
        }
    }
}

pub(crate) struct Ownership {
    fs: Arc<dyn MetaStoreFs>,
    id: String,
    timing: OwnershipTiming,
    /// Held while the file is read, because all reads use one local copy.
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    beats: u64,
    /// Last change that is known to be uploaded while this node was the owner.
    confirmed_seq: u64,
    overtaken: Option<Overtaken>,
}

struct Overtaken {
    since: Instant,
    content: String,
    content_since: Instant,
}

impl Ownership {
    /// To be called before the snapshot and its logs are read. Problems are only logged: a node that
    /// isn't the owner works, but can't confirm changes.
    pub async fn claim(fs: Arc<dyn MetaStoreFs>, timing: OwnershipTiming) -> Arc<Self> {
        let ownership = Arc::new(Self {
            fs,
            id: uuid::Uuid::new_v4().to_string(),
            timing,
            state: Mutex::new(State::default()),
        });
        let mut state = ownership.state.lock().await;
        if let Err(e) = ownership.write(&mut state).await {
            log::error!("Unable to become the owner of the metastore: {}", e);
        }
        drop(state);
        ownership
    }

    /// Shows others that this node lives while it does `work`.
    pub async fn beat_during<T>(&self, work: impl Future<Output = T>) -> T {
        tokio::pin!(work);
        loop {
            tokio::select! {
                done = &mut work => return done,
                _ = tokio::time::sleep(self.timing.beat) => self.beat().await,
            }
        }
    }

    pub fn beat_interval(&self) -> Duration {
        self.timing.beat
    }

    pub async fn beat(&self) {
        let mut state = self.state.lock().await;
        let written = match self.fs.read_owner().await {
            Ok(Some(content)) if self.is_own(&content) => self.write(&mut state).await,
            Ok(_) => Ok(()),
            Err(e) => Err(e),
        };
        if let Err(e) = written {
            log::error!("Unable to stay the owner of the metastore: {}", e);
        }
    }

    /// Whether the changes up to `uploaded_seq`, which have to be uploaded, are safe. `snapshot` is
    /// the last one that this node made current.
    pub async fn confirm(
        &self,
        uploaded_seq: u64,
        snapshot: Option<u128>,
    ) -> Result<bool, CubeError> {
        let mut state = self.state.lock().await;
        // Another change waited for the same upload.
        if state.confirmed_seq >= uploaded_seq {
            return Ok(true);
        }
        let is_owner = self.check(&mut state, snapshot).await?;
        if is_owner {
            state.confirmed_seq = uploaded_seq;
        }
        Ok(is_owner)
    }

    /// A snapshot of an old node would replace that of the new one. It can only wait, because it
    /// may be the one that stays.
    pub async fn can_make_snapshot(&self, snapshot: Option<u128>) -> Result<bool, CubeError> {
        let mut state = self.state.lock().await;
        let is_owner = self.check(&mut state, snapshot).await?;
        let overtaken = state.overtaken.as_ref();
        Ok(is_owner || overtaken.is_some_and(|o| o.since.elapsed() >= self.timing.no_snapshots))
    }

    async fn check(&self, state: &mut State, snapshot: Option<u128>) -> Result<bool, CubeError> {
        let content = self.fs.read_owner().await?.unwrap_or_default();
        if self.is_own(&content) {
            state.overtaken = None;
            return Ok(true);
        }
        let now = Instant::now();
        let overtaken = state.overtaken.get_or_insert_with(|| {
            log::warn!(
                "Another main node has taken over the metastore: {}",
                content
            );
            Overtaken {
                since: now,
                content: content.clone(),
                content_since: now,
            }
        });
        if overtaken.content != content {
            overtaken.content = content;
            overtaken.content_since = now;
        }
        let is_dead = overtaken.content_since.elapsed() >= self.timing.dead_after;
        // Changes that the other node confirmed are in its snapshot or the logs of that.
        if !is_dead || snapshot.is_none() || self.fs.get_current_snapshot_id().await? != snapshot {
            return Ok(false);
        }
        log::warn!("The main node that took over the metastore is gone, taking it back");
        self.write(state).await?;
        state.overtaken = None;
        Ok(true)
    }

    fn is_own(&self, content: &str) -> bool {
        content.split(' ').next() == Some(self.id.as_str())
    }

    async fn write(&self, state: &mut State) -> Result<(), CubeError> {
        state.beats += 1;
        let content = format!("{} {}", self.id, state.beats);
        self.fs.write_owner(&content).await
    }
}
