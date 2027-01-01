//! Node-local branch-removal change feed shared across all partitions of one parametrizer.
//!
//! Layer: data plane.
//! - **Owns.** The bounded recent-removal ring and cancel-safe receiver that entry-point routes
//!   subscribe to across every partition and epoch of a parametrizer.
//! - **Depends on.** Branch keys and published branch decision changes.
//! - **Must not know.** Partition ownership locks, transport framing, or Plexus text.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::collections::VecDeque;

use meticulous::OptionExt as _;
use nervix_interconnect::{BranchDecisionChange, BranchDecisionKind};
use nervix_primitives::sync::watch;

use crate::runtime::BranchKey;

/// Bounds the per-parametrizer ring of recently removed branch keys before a lagging subscriber
/// falls back to one linear reconciliation pass over its retained branches.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "bounds the per-parametrizer recent-removal ring before falling back to a full \
                  reconciliation scan"
    )
)]
const PARAMETRIZER_CHANGE_RING_CAPACITY: usize = 256;

/// One incremental branch-removal event recorded in a parametrizer's bounded recent-change ring.
#[derive(Clone, Debug)]
struct ParametrizerBranchChangeEntry {
    seq: u64,
    key: BranchKey,
}

/// Bounded log of branch-removal and partition-replacement events shared across all partitions of
/// one parametrizer on this node.
#[derive(Clone, Debug, Default)]
struct ParametrizerChangeLog {
    next_seq: u64,
    rescan_seq: u64,
    recent: VecDeque<ParametrizerBranchChangeEntry>,
}

impl ParametrizerChangeLog {
    fn record_removed(&mut self, key: BranchKey) {
        self.next_seq = self
            .next_seq
            .checked_add(1)
            .assured("a parametrizer records fewer than 2^64 branch changes");
        if self.recent.len() == PARAMETRIZER_CHANGE_RING_CAPACITY {
            self.recent.pop_front();
        }
        self.recent.push_back(ParametrizerBranchChangeEntry {
            seq: self.next_seq,
            key,
        });
    }

    fn record_rescan(&mut self) {
        self.next_seq = self
            .next_seq
            .checked_add(1)
            .assured("a parametrizer records fewer than 2^64 branch changes");
        self.rescan_seq = self.next_seq;
        self.recent.clear();
    }
}

/// What a parametrizer-wide change subscription delivers to an entry-point route.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(in crate::runtime) enum ParametrizerBranchChange {
    /// One branch was removed or drained from its partition's view.
    Removed(BranchKey),
    /// A partition service was installed, replaced, or withdrawn, a whole table replaced a
    /// partition view, or more removals happened since this subscriber's last wakeup than the
    /// bounded ring holds; reconcile all retained branches against the current views.
    Rescan,
}

/// Node-local change feed shared by every partition service of one parametrizer.
///
/// Entry-point routes subscribe once to this feed rather than to a single partition service's
/// `watch::Receiver`, so removals reach the route across any number of partitions, any number of
/// ingestor instances, and any owner failover, planned move, or partition epoch replacement.
pub(in crate::runtime) struct ParametrizerBranchChanges {
    log: watch::Sender<ParametrizerChangeLog>,
}

impl Default for ParametrizerBranchChanges {
    fn default() -> Self {
        Self::new()
    }
}

impl ParametrizerBranchChanges {
    pub(in crate::runtime) fn new() -> Self {
        Self {
            log: watch::channel(ParametrizerChangeLog::default()).0,
        }
    }

    pub(in crate::runtime) fn subscribe(&self) -> ParametrizerBranchChangesReceiver {
        let rx = self.log.subscribe();
        let cursor = rx.borrow().next_seq;
        ParametrizerBranchChangesReceiver { rx, cursor }
    }

    /// Records every `Remove` or `Release` entry from `changes` into the recent-change ring, falling
    /// back to a rescan if a key fails to decode. Returns whether any removal or release was found.
    pub(in crate::runtime) fn announce_publication_removals(
        &self,
        changes: &[BranchDecisionChange],
    ) -> bool {
        let has_removal = changes.iter().any(|change| {
            matches!(
                change.kind,
                BranchDecisionKind::Remove | BranchDecisionKind::Release
            )
        });
        if !has_removal {
            return false;
        }
        self.log.send_modify(|log| {
            for change in changes {
                if !matches!(
                    change.kind,
                    BranchDecisionKind::Remove | BranchDecisionKind::Release
                ) {
                    continue;
                }
                match BranchKey::from_remote_key(change.key.clone()) {
                    Ok(Some(key)) => log.record_removed(key),
                    Ok(None) | Err(_) => log.record_rescan(),
                }
            }
        });
        true
    }

    /// Announces that a partition's service or whole table view changed, so subscribers must
    /// reconcile their retained branches against the current installed views.
    pub(in crate::runtime) fn announce_rescan(&self) {
        self.log.send_modify(ParametrizerChangeLog::record_rescan);
    }
}

/// Cancel-safe receiver for [`ParametrizerBranchChanges`].
pub(in crate::runtime) struct ParametrizerBranchChangesReceiver {
    rx: watch::Receiver<ParametrizerChangeLog>,
    cursor: u64,
}

impl ParametrizerBranchChangesReceiver {
    fn take_pending(&mut self) -> Option<ParametrizerBranchChange> {
        let log = self.rx.borrow_and_update();
        if log.next_seq <= self.cursor {
            return None;
        }
        if log.rescan_seq > self.cursor {
            self.cursor = log.next_seq;
            return Some(ParametrizerBranchChange::Rescan);
        }
        let Some(oldest_seq) = log.recent.front().map(|entry| entry.seq) else {
            self.cursor = log.next_seq;
            return Some(ParametrizerBranchChange::Rescan);
        };
        let next_expected = self
            .cursor
            .checked_add(1)
            .assured("a parametrizer records fewer than 2^64 branch changes");
        if oldest_seq > next_expected {
            self.cursor = log.next_seq;
            return Some(ParametrizerBranchChange::Rescan);
        }
        let offset = usize::try_from(next_expected - oldest_seq)
            .ok()
            .assured("ring offset fits within PARAMETRIZER_CHANGE_RING_CAPACITY");
        match log.recent.get(offset) {
            Some(entry) if entry.seq == next_expected => {
                self.cursor = entry.seq;
                Some(ParametrizerBranchChange::Removed(entry.key.clone()))
            }
            _ => {
                self.cursor = log.next_seq;
                Some(ParametrizerBranchChange::Rescan)
            }
        }
    }

    /// Marks every change recorded so far as seen so [`Self::next_change`] resolves only on
    /// changes recorded after this call.
    pub(in crate::runtime) fn mark_seen(&mut self) {
        self.cursor = self.rx.borrow_and_update().next_seq;
    }

    pub(in crate::runtime) async fn next_change(&mut self) -> ParametrizerBranchChange {
        loop {
            if let Some(change) = self.take_pending() {
                return change;
            }
            if self.rx.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
        }
    }
}
