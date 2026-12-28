//! Which node is the main one while a rollout runs the old and the new one side by side.
//!
//! A main node reads the snapshot and the logs of the one before it only once, when it starts. So
//! it first writes a claim, a file of its own with a higher number than all others. The highest
//! claim is that of the owner. A node uploads a change and then lists the claims: if its own is still
//! the highest, whoever starts later will find the change.
//!
//! A new node can die before it takes over. Until its first snapshot is current, it writes its
//! claim again and again. If that stops, the old node takes the metastore back with a claim that is
//! higher, but lower than that of a node that starts at the same time.

use crate::metastore::MetaStoreFs;
use crate::remotefs::RemoteFile;
use crate::CubeError;
use chrono::{DateTime, Utc};
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use uuid::Uuid;

/// Written once a change of the Iceberg catalog is confirmed. A snapshot can then hold the only
/// reference to rows, so none replaces it without having its changes.
const CONFIRMS_CHANGES: &str = "confirms-changes";
const CLAIM_ATTEMPTS: u32 = 6;

#[derive(Clone, Copy)]
pub(crate) struct OwnershipTiming {
    /// How often a node that has no snapshot of its own yet writes its claim.
    pub beat: Duration,
    /// When it stops that, because a cluster that isn't used makes no snapshot.
    pub beat_for: Duration,
    /// A node that hasn't written its claim for this long is dead, unless its snapshot is current.
    pub dead_after: Duration,
    /// How long a node makes no snapshots after another one took over.
    pub no_snapshots: Duration,
}

impl Default for OwnershipTiming {
    fn default() -> Self {
        Self {
            beat: Duration::from_secs(15),
            beat_for: Duration::from_secs(3600),
            dead_after: Duration::from_secs(60),
            no_snapshots: Duration::from_secs(600),
        }
    }
}

#[derive(Debug, PartialEq)]
pub(crate) enum Confirmation {
    Confirmed,
    /// Another node may not know the changes.
    Overtaken,
    /// Another node made its snapshot current, although this one is the owner. The next snapshot of
    /// this node has the changes.
    SnapshotReplaced,
}

/// Ordered by who wins.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Claim {
    number: u64,
    /// A node that starts reads all changes, so it wins against one that takes the metastore back.
    is_start: bool,
    id: Uuid,
}

impl Claim {
    fn file_name(&self) -> String {
        let kind = if self.is_start { "start" } else { "back" };
        format!("{}_{}_{}", self.number, kind, self.id)
    }

    fn parse(file_name: &str) -> Option<Self> {
        let mut parts = file_name.split('_');
        let number = parts.next()?.parse().ok()?;
        let is_start = match parts.next()? {
            "start" => true,
            "back" => false,
            _ => return None,
        };
        let id = parts.next()?.parse().ok()?;
        Some(Self {
            number,
            is_start,
            id,
        })
    }
}

struct Claims {
    /// With the time of the last write.
    claims: Vec<(Claim, DateTime<Utc>)>,
    has_confirmed_changes: bool,
}

impl Claims {
    async fn read(fs: &Arc<dyn MetaStoreFs>) -> Result<Self, CubeError> {
        let files = fs.list_owner_files().await?;
        let name = |f: &RemoteFile| f.remote_path().rsplit('/').next().map(str::to_string);
        let has_confirmed_changes = files
            .iter()
            .any(|f| name(f).as_deref() == Some(CONFIRMS_CHANGES));
        let claims = files
            .iter()
            .filter_map(|f| Some((Claim::parse(&name(f)?)?, *f.updated())))
            .collect();
        Ok(Self {
            claims,
            has_confirmed_changes,
        })
    }

    fn highest(&self) -> Option<&(Claim, DateTime<Utc>)> {
        self.claims.iter().max()
    }

    fn next_number(&self) -> u64 {
        self.highest().map_or(1, |(claim, _)| claim.number + 1)
    }
}

pub(crate) struct Ownership {
    fs: Arc<dyn MetaStoreFs>,
    timing: OwnershipTiming,
    /// The snapshot that was current when this node started, if that could be read. This node knows
    /// what it has.
    first_snapshot: Option<Option<u128>>,
    /// Held while the current snapshot is read, because all reads use one local copy.
    state: Mutex<State>,
}

struct State {
    claim: Claim,
    /// Last change that is known to be uploaded while this node was the owner.
    confirmed_seq: u64,
    confirms_changes: bool,
    overtaken: Option<Overtaken>,
}

struct Overtaken {
    since: Instant,
    by: (Claim, DateTime<Utc>),
    /// When its claim was seen to change.
    alive_at: Instant,
}

impl Ownership {
    /// To be called before the snapshot and its logs are read.
    pub async fn claim(
        fs: Arc<dyn MetaStoreFs>,
        timing: OwnershipTiming,
    ) -> Result<Arc<Self>, CubeError> {
        let id = Uuid::new_v4();
        let mut attempt = 0;
        let claim = loop {
            attempt += 1;
            let error = match Self::try_claim(&fs, id).await {
                Ok(Some(claim)) => break claim,
                Ok(None) => CubeError::internal("other nodes start at the same time".to_string()),
                Err(e) => e,
            };
            if attempt == CLAIM_ATTEMPTS {
                return Err(CubeError::internal(format!(
                    "Unable to become the owner of the metastore: {}",
                    error
                )));
            }
            log::warn!("Trying again to own the metastore: {}", error);
            // Differs between nodes, so that they don't collide again.
            let jitter = Duration::from_millis((id.as_u128() % 200) as u64);
            tokio::time::sleep(jitter + Duration::from_millis(100 << attempt)).await;
        };
        // Loading the metastore can do without it.
        let first_snapshot = fs.get_current_snapshot_id().await.ok();
        Ok(Arc::new(Self {
            fs,
            timing,
            first_snapshot,
            state: Mutex::new(State {
                claim,
                confirmed_seq: 0,
                confirms_changes: false,
                overtaken: None,
            }),
        }))
    }

    async fn try_claim(fs: &Arc<dyn MetaStoreFs>, id: Uuid) -> Result<Option<Claim>, CubeError> {
        let claim = Claim {
            number: Claims::read(fs).await?.next_number(),
            is_start: true,
            id,
        };
        fs.write_owner_file(&claim.file_name()).await?;
        // The number has to be higher than all others, not only the claim. An old node that listed
        // the claims before this one was written then can't take the metastore back above it.
        let claims = Claims::read(fs).await?.claims;
        let others = claims.iter().map(|(c, _)| c).filter(|c| **c != claim);
        if others.clone().any(|c| c.number >= claim.number) {
            return Ok(None);
        }
        // The highest one is never deleted, so numbers aren't used again.
        for old in others {
            if let Err(e) = fs.delete_owner_file(&old.file_name()).await {
                log::warn!("Unable to delete an old claim of the metastore: {}", e);
            }
        }
        Ok(Some(claim))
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

    pub fn timing(&self) -> OwnershipTiming {
        self.timing
    }

    pub async fn beat(&self) {
        let name = self.state.lock().await.claim.file_name();
        if let Err(e) = self.fs.write_owner_file(&name).await {
            log::error!("Unable to renew the claim of the metastore: {}", e);
        }
    }

    pub async fn is_owner(&self) -> Result<bool, CubeError> {
        let state = self.state.lock().await;
        let claims = Claims::read(&self.fs).await?;
        Ok(claims.highest().is_some_and(|(c, _)| *c == state.claim))
    }

    /// Whether the changes up to `uploaded_seq`, which have to be uploaded, are safe. `snapshot` is
    /// the last one that this node made current.
    pub async fn confirm(
        &self,
        uploaded_seq: u64,
        snapshot: Option<u128>,
    ) -> Result<Confirmation, CubeError> {
        let mut state = self.state.lock().await;
        // Another change waited for the same upload.
        if state.confirmed_seq >= uploaded_seq {
            return Ok(Confirmation::Confirmed);
        }
        if !state.confirms_changes {
            self.fs.write_owner_file(CONFIRMS_CHANGES).await?;
            state.confirms_changes = true;
        }
        if !self.check(&mut state, snapshot).await?.0 {
            return Ok(Confirmation::Overtaken);
        }
        // Versions without claims make snapshots whenever they want.
        if self.fs.get_current_snapshot_id().await? != snapshot {
            return Ok(Confirmation::SnapshotReplaced);
        }
        state.confirmed_seq = uploaded_seq;
        Ok(Confirmation::Confirmed)
    }

    /// A snapshot of an old node would replace that of the new one. It waits, and then makes one
    /// only if nothing can be lost that a client knows to be saved, as it may be the node that stays.
    pub async fn can_make_snapshot(&self, snapshot: Option<u128>) -> Result<bool, CubeError> {
        let mut state = self.state.lock().await;
        let (is_owner, claims) = self.check(&mut state, snapshot).await?;
        let overtaken = state.overtaken.as_ref();
        let has_waited = overtaken.is_some_and(|o| o.since.elapsed() >= self.timing.no_snapshots);
        Ok(is_owner || has_waited && !claims.has_confirmed_changes)
    }

    /// Whether this node is the owner, maybe because it takes the metastore back.
    async fn check(
        &self,
        state: &mut State,
        snapshot: Option<u128>,
    ) -> Result<(bool, Claims), CubeError> {
        let claims = Claims::read(&self.fs).await?;
        let highest = claims.highest().cloned().ok_or_else(|| {
            CubeError::internal("The claims of the metastore are deleted".to_string())
        })?;
        if highest.0 == state.claim {
            state.overtaken = None;
            return Ok((true, claims));
        }
        let now = Instant::now();
        let overtaken = state.overtaken.get_or_insert_with(|| {
            log::warn!("Another main node has taken over: {:?}", highest.0);
            Overtaken {
                since: now,
                by: highest.clone(),
                alive_at: now,
            }
        });
        if overtaken.by != highest {
            overtaken.by = highest;
            overtaken.alive_at = now;
        }
        if overtaken.alive_at.elapsed() < self.timing.dead_after {
            return Ok((false, claims));
        }
        // Another node confirms changes only once its own snapshot is current.
        let known_snapshot = snapshot.map(Some).or(self.first_snapshot);
        if Some(self.fs.get_current_snapshot_id().await?) != known_snapshot {
            return Ok((false, claims));
        }
        log::warn!("The main node that took over is gone, taking the metastore back");
        let claim = Claim {
            number: claims.next_number(),
            is_start: false,
            id: state.claim.id,
        };
        self.fs.write_owner_file(&claim.file_name()).await?;
        state.claim = claim;
        // A node may have started in the meantime.
        let claims = Claims::read(&self.fs).await?;
        let is_owner = claims.highest().is_some_and(|(c, _)| *c == state.claim);
        if is_owner {
            state.overtaken = None;
        }
        Ok((is_owner, claims))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn order_of_claims() {
        let claim = |number, is_start, id| Claim {
            number,
            is_start,
            id: Uuid::from_u128(id),
        };
        let claims = [
            claim(2, true, 9),
            claim(10, false, 9),
            claim(10, true, 1),
            claim(10, true, 2),
            claim(11, false, 1),
        ];
        assert!(claims.is_sorted());
        for claim in claims {
            assert_eq!(Claim::parse(&claim.file_name()), Some(claim));
        }
        assert_eq!(Claim::parse(CONFIRMS_CHANGES), None);
    }
}
