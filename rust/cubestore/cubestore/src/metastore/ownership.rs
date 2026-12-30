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
use rand::Rng;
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
    /// This node is the owner, but changes are safe only in a new snapshot.
    NeedsSnapshot,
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

    fn is_highest(&self, claim: &Option<Claim>) -> bool {
        claim.is_some() && self.highest().map(|(highest, _)| highest) == claim.as_ref()
    }

    fn next_number(&self) -> u64 {
        self.highest().map_or(1, |(claim, _)| claim.number + 1)
    }
}

/// Local file with the ids of the starts whose changes the metastore at `path` has. If one of them had
/// the highest claim, nobody else confirmed a change since.
fn owner_path(path: &str) -> String {
    format!("{}-last-owner", path)
}

async fn last_owners(path: &str) -> Vec<Uuid> {
    let content = tokio::fs::read_to_string(owner_path(path)).await;
    let content = content.unwrap_or_default();
    content.lines().filter_map(|id| id.parse().ok()).collect()
}

pub(crate) struct Ownership {
    fs: Arc<dyn MetaStoreFs>,
    id: Uuid,
    timing: OwnershipTiming,
    /// The snapshot that was current when this node started, if that could be read. This node knows
    /// what it has.
    first_snapshot: Option<Option<u128>>,
    /// The owner before this node, if changes were confirmed.
    previous: Option<Uuid>,
    /// Held while the current snapshot is read, because all reads use one local copy.
    state: Mutex<State>,
}

struct State {
    claim: Option<Claim>,
    /// Last change that is known to be uploaded while this node was the owner.
    confirmed_seq: u64,
    confirms_changes: bool,
    /// What was current when this node took the metastore back.
    back_from: Option<Option<u128>>,
    /// Changes in logs are not safe until a new snapshot is current.
    needs_snapshot: bool,
    overtaken: Option<Overtaken>,
}

struct Overtaken {
    since: Instant,
    by: (Claim, DateTime<Utc>),
    /// When its claim was seen to change.
    alive_at: Instant,
}

impl Ownership {
    /// To be called before the snapshot and its logs are read. A node without a claim works, but
    /// confirms no changes. `path` is that of the local metastore.
    pub async fn claim(fs: Arc<dyn MetaStoreFs>, timing: OwnershipTiming, path: &str) -> Arc<Self> {
        Self::claim_with_id(fs, timing, path, Uuid::new_v4()).await
    }

    pub(crate) async fn claim_with_id(
        fs: Arc<dyn MetaStoreFs>,
        timing: OwnershipTiming,
        path: &str,
        id: Uuid,
    ) -> Arc<Self> {
        let mut attempt = 0;
        let (claim, previous) = loop {
            attempt += 1;
            let error = match Self::try_claim(&fs, id, path).await {
                Ok(Some((claim, previous))) => break (Some(claim), previous),
                Ok(None) => CubeError::internal("other nodes start at the same time".to_string()),
                Err(e) => e,
            };
            if attempt == CLAIM_ATTEMPTS {
                log::error!(
                    "Unable to own the metastore. Until this node is restarted, changes of the \
                     built-in Iceberg catalog fail. If there were any before, no changes of the \
                     metastore are saved: {}",
                    error
                );
                break (None, None);
            }
            log::warn!("Trying again to own the metastore: {}", error);
            // Random on each attempt, so that nodes that collide once don't do it every time.
            let backoff = 100 << attempt;
            let delay = rand::thread_rng().gen_range(backoff / 2..backoff * 3 / 2);
            tokio::time::sleep(Duration::from_millis(delay)).await;
        };
        // Loading the metastore can do without it.
        let first_snapshot = fs.get_current_snapshot_id().await.ok();
        Arc::new(Self {
            fs,
            id,
            timing,
            first_snapshot,
            previous,
            state: Mutex::new(State {
                claim,
                confirmed_seq: 0,
                confirms_changes: false,
                back_from: None,
                needs_snapshot: false,
                overtaken: None,
            }),
        })
    }

    /// Returns the claim and the owner before, if there was one that confirmed changes. Without a
    /// result, another node has the same number.
    async fn try_claim(
        fs: &Arc<dyn MetaStoreFs>,
        id: Uuid,
        path: &str,
    ) -> Result<Option<(Claim, Option<Uuid>)>, CubeError> {
        let before = Claims::read(fs).await?;
        Self::record_start(path, id, &before).await?;
        let claim = Claim {
            number: before.next_number(),
            is_start: true,
            id,
        };
        fs.write_owner_file(&claim.file_name()).await?;
        // The number has to be higher than all others, not only the claim. An old node that listed
        // the claims before this one was written then can't take the metastore back above it.
        let Claims {
            claims,
            has_confirmed_changes,
        } = Claims::read(fs).await?;
        let others = claims.iter().map(|(c, _)| c).filter(|c| **c != claim);
        if others.clone().any(|c| c.number >= claim.number) {
            return Ok(None);
        }
        let previous = others.clone().filter(|c| c.id != id).max().map(|c| c.id);
        // The highest one is never deleted, so numbers aren't used again.
        for old in others {
            if let Err(e) = fs.delete_owner_file(&old.file_name()).await {
                log::warn!("Unable to delete an old claim of the metastore: {}", e);
            }
        }
        Ok(Some((claim, previous.filter(|_| has_confirmed_changes))))
    }

    /// The next start finds this claim even if this one dies right after it is written. It has to
    /// know then whether the local metastore was up to date.
    async fn record_start(path: &str, id: Uuid, claims: &Claims) -> Result<(), CubeError> {
        if tokio::fs::metadata(path).await.is_err() {
            return Ok(());
        }
        let mut owners = last_owners(path).await;
        // From an earlier attempt.
        owners.retain(|owner| *owner != id);
        let others = claims.claims.iter().map(|(claim, _)| claim);
        match others.filter(|claim| claim.id != id).max() {
            Some(highest) if !owners.contains(&highest.id) => {}
            Some(highest) => owners = vec![highest.id, id],
            None => owners.push(id),
        }
        let owners = owners.iter().map(Uuid::to_string).collect::<Vec<_>>();
        tokio::fs::write(owner_path(path), owners.join("\n")).await?;
        Ok(())
    }

    /// Puts the metastore on the local disk aside if another node confirmed changes since this one
    /// used it. It is loaded from the remote storage then.
    pub async fn set_aside_outdated(&self, path: &str) -> Result<(), CubeError> {
        let Some(previous) = self.previous else {
            return Ok(());
        };
        if tokio::fs::metadata(path).await.is_err() {
            return Ok(());
        }
        if last_owners(path).await.contains(&previous) {
            return Ok(());
        }
        let outdated = format!("{}-outdated", path);
        log::warn!(
            "Another main node used the metastore after this one, moving {} to {}",
            path,
            outdated
        );
        if tokio::fs::metadata(&outdated).await.is_ok() {
            tokio::fs::remove_dir_all(&outdated).await?;
        }
        tokio::fs::rename(path, &outdated).await?;
        Ok(())
    }

    /// To be called once the metastore at `path` is loaded, or an outdated one would be kept after a
    /// crash.
    pub async fn remember(&self, path: &str) -> Result<(), CubeError> {
        // The next start doesn't find this one then, but still the one before.
        if self.state.lock().await.claim.is_none() {
            return Ok(());
        }
        tokio::fs::write(owner_path(path), self.id.to_string()).await?;
        Ok(())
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
        let Some(claim) = self.state.lock().await.claim.clone() else {
            return;
        };
        if let Err(e) = self.fs.write_owner_file(&claim.file_name()).await {
            log::error!("Unable to renew the claim of the metastore: {}", e);
        }
    }

    /// Confirmed if a change that isn't uploaded yet will be there for the next node once it is.
    pub async fn confirm_later(&self) -> Result<Confirmation, CubeError> {
        let mut state = self.state.lock().await;
        let mut claims = Claims::read(&self.fs).await?;
        if claims.is_highest(&state.claim) && state.needs_snapshot {
            return Ok(Confirmation::NeedsSnapshot);
        }
        if claims.is_highest(&state.claim) && !state.confirms_changes {
            self.fs.write_owner_file(CONFIRMS_CHANGES).await?;
            state.confirms_changes = true;
            claims = Claims::read(&self.fs).await?;
        }
        Ok(if claims.is_highest(&state.claim) {
            Confirmation::Confirmed
        } else {
            Confirmation::Overtaken
        })
    }

    #[cfg(test)]
    pub async fn is_owner(&self) -> Result<bool, CubeError> {
        let state = self.state.lock().await;
        let claims = Claims::read(&self.fs).await?;
        Ok(claims.is_highest(&state.claim))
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
            // A refused change must not keep this node from making snapshots.
            if !self.check(&mut state, snapshot).await?.0 {
                return Ok(Confirmation::Overtaken);
            }
            self.fs.write_owner_file(CONFIRMS_CHANGES).await?;
            state.confirms_changes = true;
        }
        if !self.check(&mut state, snapshot).await?.0 {
            return Ok(Confirmation::Overtaken);
        }
        // Others that started from the same snapshot could also take the metastore back. They see that
        // it isn't theirs only if another snapshot is current.
        if state.back_from == Some(snapshot) {
            state.needs_snapshot = true;
            return Ok(Confirmation::NeedsSnapshot);
        }
        // Versions without claims make snapshots whenever they want. Changes that were on the local
        // disk at the start are only in a snapshot of this node.
        if snapshot.is_none() || self.fs.get_current_snapshot_id().await? != snapshot {
            state.needs_snapshot = true;
            return Ok(Confirmation::NeedsSnapshot);
        }
        state.confirmed_seq = uploaded_seq;
        state.needs_snapshot = false;
        Ok(Confirmation::Confirmed)
    }

    /// A snapshot of an old node would replace that of the new one. It waits, and then makes one
    /// only if nothing can be lost that a client knows to be saved, as it may be the node that stays.
    pub async fn can_make_snapshot(&self, snapshot: Option<u128>) -> Result<bool, CubeError> {
        let mut state = self.state.lock().await;
        let (is_owner, claims) = self.check(&mut state, snapshot).await?;
        let has_waited = match &state.overtaken {
            Some(overtaken) => overtaken.since.elapsed() >= self.timing.no_snapshots,
            None => state.claim.is_none(),
        };
        Ok(is_owner || has_waited && !claims.has_confirmed_changes)
    }

    /// Whether this node is the owner, maybe because it takes the metastore back.
    async fn check(
        &self,
        state: &mut State,
        snapshot: Option<u128>,
    ) -> Result<(bool, Claims), CubeError> {
        let claims = Claims::read(&self.fs).await?;
        if claims.is_highest(&state.claim) {
            state.overtaken = None;
            return Ok((true, claims));
        }
        let (Some(claim), Some(highest)) = (&state.claim, claims.highest().cloned()) else {
            return Ok((false, claims));
        };
        let id = claim.id;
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
        let current = Some(self.fs.get_current_snapshot_id().await?);
        if current != known_snapshot {
            return Ok((false, claims));
        }
        log::warn!("The main node that took over is gone, taking the metastore back");
        let claim = Claim {
            number: claims.next_number(),
            is_start: false,
            id,
        };
        self.fs.write_owner_file(&claim.file_name()).await?;
        // The other node may have confirmed a change right before the claim was written. From now on,
        // it can't.
        let still_current = self.fs.get_current_snapshot_id().await.map(Some);
        if still_current != Ok(current) {
            log::warn!("The main node that took over is not gone, leaving the metastore to it");
            self.fs.delete_owner_file(&claim.file_name()).await?;
            return Ok((false, claims));
        }
        state.claim = Some(claim);
        state.back_from = current;
        state.needs_snapshot = true;
        // A node may have started in the meantime.
        let claims = Claims::read(&self.fs).await?;
        let is_owner = claims.is_highest(&state.claim);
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
