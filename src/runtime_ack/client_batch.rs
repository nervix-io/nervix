//! A producer batch tracks one root and records the result of each of its original rows.

use std::num::NonZeroU32;

use arch_into::ArchInto as _;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{ClientProcessingFailure, ClientRowResult, ClientSubmissionOutcome};
use nervix_primitives::sync::atomic::AtomicBool;

use super::{
    ACK_SHARES_FIT_IN_MEMORY, AckHandle, AckHandoffRemoval, AckHandoffState, AckHandoffTracking,
    AckOutcome, AckRootTracker, AckSet, AckSetStorage, AckShareResolution, Arc, AtomicUsize,
    Ordering,
};

/// The state shared by the dispatched rows and the owner that answers the producer.
#[derive(Debug, Clone)]
pub(crate) struct ClientBatchAcks(BatchAcks);

#[derive(Debug, Clone)]
enum BatchAcks {
    One(AckHandle),
    Many(Arc<Batch>),
}

#[derive(Debug)]
struct Batch {
    root: AckHandle,
    rows: Box<[RowState]>,
    rejected: AtomicBool,
}

#[derive(Debug)]
struct RowState {
    // A positive value below REJECTED counts shares. The two terminal states carry the row's
    // result in the same word, so an ending producer can observe it without another publication.
    pending: AtomicUsize,
    handoff: AckHandoffTracking,
}

impl RowState {
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "each row share count reserves its maximum value for terminal rejection"
        )
    )]
    const REJECTED: usize = usize::MAX;

    fn new() -> Self {
        Self {
            pending: AtomicUsize::new(1),
            handoff: AckHandoffTracking::tracking(1),
        }
    }

    fn pending(shares: usize) -> bool {
        shares != 0 && shares != Self::REJECTED
    }
}

/// The one share of an ACK set that belongs to an original client row.
#[derive(Debug, Clone)]
pub(super) struct ClientRowAck {
    batch: Arc<Batch>,
    row: u32,
}

/// What an observer reports about rows still unresolved at the end of its wait.
#[derive(Clone, Copy)]
pub(crate) enum UnresolvedClientRow {
    Interrupted,
    TimedOut,
}

impl ClientBatchAcks {
    pub(super) fn attach(root: &AckHandle, count: NonZeroU32) -> Self {
        let len: usize = count.get().arch_into();
        let root = root.clone_attached_for_receivers(len);
        if len == 1 {
            return Self(BatchAcks::One(root));
        }
        Self(BatchAcks::Many(Arc::new(Batch {
            root,
            rows: (0..len).map(|_| RowState::new()).collect(),
            rejected: AtomicBool::new(false),
        })))
    }

    pub(crate) fn row_sets(&self) -> Vec<AckSet> {
        let batch = match &self.0 {
            BatchAcks::One(root) => {
                return vec![AckSet {
                    storage: AckSetStorage::Root(root.clone()),
                }];
            }
            BatchAcks::Many(batch) => batch,
        };
        batch
            .rows
            .iter()
            .enumerate()
            .map(|(row, _)| AckSet {
                storage: AckSetStorage::ClientRow(ClientRowAck {
                    batch: batch.clone(),
                    row: u32::try_from(row).assured("the row index fits the admitted row count"),
                }),
            })
            .collect()
    }

    /// Rejects rows a batch-level dispatch failure left without an individual answer.
    pub(crate) fn reject_pending(&self) {
        match &self.0 {
            BatchAcks::One(root) => root.no_ack("client row rejected"),
            BatchAcks::Many(batch) => {
                for state in &batch.rows {
                    batch.reject(state);
                }
            }
        }
    }

    /// Reads the final result once the shared root reports every row has resolved.
    pub(crate) fn completed(&self) -> ClientSubmissionOutcome {
        match &self.0 {
            BatchAcks::One(root) if root.0.pending.load(Ordering::Acquire) == 0 => {
                ClientSubmissionOutcome::Completed
            }
            BatchAcks::Many(batch) if !batch.rejected.load(Ordering::Acquire) => {
                ClientSubmissionOutcome::Completed
            }
            _ => self.snapshot(UnresolvedClientRow::Interrupted),
        }
    }

    /// Reads the result for each row independently at the end of a producer's wait. Unresolved
    /// work continues to hold its own shares until the graph resolves or discards them.
    pub(crate) fn snapshot(&self, unresolved: UnresolvedClientRow) -> ClientSubmissionOutcome {
        match &self.0 {
            BatchAcks::One(root) => ClientSubmissionOutcome::from_row_results(std::iter::once(
                Self::row_result(root.0.pending.load(Ordering::Acquire), unresolved),
            )),
            BatchAcks::Many(batch) => {
                ClientSubmissionOutcome::from_row_results(batch.rows.iter().map(|state| {
                    Self::row_result(state.pending.load(Ordering::Acquire), unresolved)
                }))
            }
        }
    }

    fn row_result(pending: usize, unresolved: UnresolvedClientRow) -> Option<ClientRowResult> {
        Some(match pending {
            0 => return None,
            RowState::REJECTED => ClientRowResult::failed(ClientProcessingFailure::Rejected),
            _ => match unresolved {
                UnresolvedClientRow::Interrupted => ClientRowResult::Interrupted,
                UnresolvedClientRow::TimedOut => {
                    ClientRowResult::failed(ClientProcessingFailure::AckTimedOut)
                }
            },
        })
    }
}

impl Batch {
    fn reject(&self, state: &RowState) {
        if state
            .pending
            .try_update(Ordering::AcqRel, Ordering::Acquire, |pending| {
                RowState::pending(pending).then_some(RowState::REJECTED)
            })
            .is_ok()
        {
            self.rejected.store(true, Ordering::Release);
            self.resolve_row(state);
        }
    }

    fn resolve_row(&self, state: &RowState) {
        let was_active = state.handoff.complete().holds_active_shares();
        let root = &self.root;
        match root.resolve_pending_share() {
            AckShareResolution::Complete => root.resolve_tracked(AckOutcome::Ack),
            AckShareResolution::Pending if was_active => {
                root.remove_handoff_share();
            }
            AckShareResolution::Pending | AckShareResolution::AlreadyComplete => {}
        }
    }
}

impl ClientRowAck {
    fn state(&self) -> &RowState {
        let row: usize = self.row.arch_into();
        &self.batch.rows[row]
    }

    pub(super) fn domain(&self) -> Option<&AckRootTracker> {
        self.batch.root.0.counts.domain()
    }

    pub(super) fn attach(&self, shares: usize) -> Self {
        let state = self.state();
        if state
            .pending
            .try_update(Ordering::AcqRel, Ordering::Acquire, |pending| {
                RowState::pending(pending).then(|| {
                    pending
                        .checked_add(shares)
                        .filter(|count| *count < RowState::REJECTED)
                        .assured(ACK_SHARES_FIT_IN_MEMORY)
                })
            })
            .is_ok()
        {
            self.activate(shares);
        }
        self.clone()
    }

    fn activate(&self, shares: usize) {
        let handoff = &self.state().handoff.0;
        let root = &self.batch.root;
        let mut word = handoff.load(Ordering::Acquire);
        loop {
            let AckHandoffState::Tracking { active_shares } = AckHandoffTracking::decode(word)
            else {
                return;
            };
            let next = AckHandoffTracking::total_active_shares(active_shares, shares)
                .assured(ACK_SHARES_FIT_IN_MEMORY);
            let joins_root = active_shares == 0;
            if joins_root {
                // Reserve the batch's active share before making a row visible as active.
                // Racing terminal resolution can then release it without missing live work.
                root.publish_handoff_shares(1, root.reserve_ownership_handoff_trackers());
            }
            match handoff.compare_exchange_weak(word, next, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => return,
                Err(observed) => {
                    if joins_root {
                        root.remove_handoff_share();
                    }
                    word = observed;
                }
            }
        }
    }

    pub(super) fn park(&self) -> bool {
        let state = self.state();
        if !RowState::pending(state.pending.load(Ordering::Acquire)) {
            return false;
        }
        let removal = state.handoff.remove_share();
        if removal == AckHandoffRemoval::WentIdle {
            self.batch.root.remove_handoff_share();
        }
        removal.removed_share()
    }

    pub(super) fn unpark(&self) {
        self.activate(1);
    }

    pub(super) fn ack_success(&self) {
        let state = self.state();
        match state
            .pending
            .try_update(Ordering::AcqRel, Ordering::Acquire, |pending| {
                RowState::pending(pending).then(|| pending - 1)
            }) {
            Ok(1) => self.batch.resolve_row(state),
            Ok(_) => {
                if state.handoff.remove_share() == AckHandoffRemoval::WentIdle {
                    self.batch.root.remove_handoff_share();
                }
            }
            Err(_) => {}
        }
    }

    pub(super) fn ack_alive(&self) {
        if RowState::pending(self.state().pending.load(Ordering::Acquire)) {
            self.batch.root.ack_alive();
        }
    }

    pub(super) fn no_ack(&self) {
        self.batch.reject(self.state());
    }

    pub(super) fn stopped(&self) {
        self.batch.reject(self.state());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime_ack::{AckRequiredWait, RootCounts};

    #[nervix_primitives::test]
    async fn each_parked_client_row_keeps_the_domain_waiting_until_it_resumes() {
        let domain = Arc::new(AckRootTracker::default());
        let ingestor = Arc::new(AckRootTracker::default());
        let (root, completion) = AckSet::tracked_roots(RootCounts::Ingestor {
            domain: domain.clone(),
            ingestor: ingestor.clone(),
        });
        let batch = root.attach_client_batch(NonZeroU32::new(2).assured("two rows"));
        let [first, second]: [AckSet; 2] = batch
            .row_sets()
            .try_into()
            .assured("the batch gives the graph one ACK per row");
        root.ack_success();

        let first_wait = AckRequiredWait::new([&first]);
        assert!(domain.holds_parked_share());
        assert!(!ingestor.holds_parked_share());
        let second_wait = AckRequiredWait::new([&second]);
        assert_eq!(domain.outstanding_for_ownership_handoff(), 0);

        drop(first_wait);
        first.ack_success();
        assert!(domain.holds_parked_share(), "the second row still waits");
        assert_eq!(domain.outstanding(), 1, "the batch still owns one root");
        drop(second_wait);
        assert!(!domain.holds_parked_share());
        assert_eq!(domain.outstanding_for_ownership_handoff(), 1);

        second.ack_success();
        assert_eq!(completion.wait().await, AckOutcome::Ack);
        assert_eq!(batch.completed(), ClientSubmissionOutcome::Completed);
        assert_eq!(domain.outstanding(), 0);
    }

    #[nervix_primitives::test]
    async fn a_rejected_row_keeps_other_rows_and_their_parked_shares_alive() {
        let tracker = Arc::new(AckRootTracker::default());
        let (root, completion) = AckSet::tracked_root(tracker.clone());
        let batch = root.attach_client_batch(NonZeroU32::new(3).assured("three rows"));
        let [first, second, last]: [AckSet; 3] = batch
            .row_sets()
            .try_into()
            .assured("the batch gives the graph one ACK per row");
        let first_branch = first.attached();
        let second_branch = second.attached();
        root.ack_success();
        first.ack_success();
        second.no_ack("a downstream route rejected this row");
        first_branch.ack_success();
        second_branch.ack_success();

        let rejected = ClientRowResult::failed(ClientProcessingFailure::Rejected);
        let expected = |last| {
            ClientSubmissionOutcome::from_row_results(
                [None, Some(rejected.clone()), last].into_iter(),
            )
        };
        assert_eq!(
            batch.snapshot(UnresolvedClientRow::Interrupted),
            expected(Some(ClientRowResult::Interrupted))
        );
        assert_eq!(
            batch.snapshot(UnresolvedClientRow::TimedOut),
            expected(Some(ClientRowResult::failed(
                ClientProcessingFailure::AckTimedOut
            )))
        );
        assert_eq!(
            tracker.outstanding(),
            1,
            "the last row still holds the batch"
        );

        let waiting = last.park_guard();
        assert_eq!(tracker.outstanding_for_ownership_handoff(), 0);
        assert_eq!(tracker.outstanding(), 1);
        drop(waiting);
        assert_eq!(tracker.outstanding_for_ownership_handoff(), 1);
        last.ack_success();

        assert_eq!(completion.wait().await, AckOutcome::Ack);
        assert_eq!(batch.completed(), expected(None));
        assert_eq!(tracker.outstanding(), 0);
        assert_eq!(tracker.outstanding_for_ownership_handoff(), 0);
    }

    #[nervix_primitives::test]
    async fn a_stopped_domain_outcome_rejects_single_and_multi_row_client_batches() {
        let rejected = ClientRowResult::failed(ClientProcessingFailure::Rejected);

        // Single-row batch (`BatchAcks::One`).
        let tracker = Arc::new(AckRootTracker::default());
        let (root, completion) = AckSet::tracked_root(tracker.clone());
        let batch = root.attach_client_batch(NonZeroU32::new(1).assured("one row"));
        let [only]: [AckSet; 1] = batch
            .row_sets()
            .try_into()
            .assured("one ACK set for one row");
        root.ack_success();
        only.stopped();
        assert_eq!(completion.wait().await, AckOutcome::Stopped);
        assert_eq!(
            batch.completed(),
            ClientSubmissionOutcome::from_row_results(std::iter::once(Some(rejected.clone())))
        );
        assert_eq!(tracker.outstanding(), 0);

        // Multi-row batch (`BatchAcks::Many`).
        let tracker = Arc::new(AckRootTracker::default());
        let (root, completion) = AckSet::tracked_root(tracker.clone());
        let batch = root.attach_client_batch(NonZeroU32::new(2).assured("two rows"));
        let [first, second]: [AckSet; 2] =
            batch.row_sets().try_into().assured("one ACK set per row");
        root.ack_success();
        first.ack_success();
        second.stopped();
        assert_eq!(completion.wait().await, AckOutcome::Ack);
        assert_eq!(
            batch.completed(),
            ClientSubmissionOutcome::from_row_results([None, Some(rejected)].into_iter())
        );
        assert_eq!(tracker.outstanding(), 0);
    }
}
