//! One change of a branch's state, from the statement that asks for it to the task that applies it.
//!
//! Layer: data plane.
//! - **Owns.** What a statement can ask the task of a processor branch to do to the branch's state
//!   between two batches, and the exchange that settles whether the owner of the state began a
//!   change or the statement withdrew it first.
//! - **Depends on.** A deduplicator branch's keys and their publications, and the unit's work
//!   accounting.
//! - **Must not know.** Which branches or rows a statement selects, how a branch task orders its
//!   events, or what the statement answers.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::time::Duration;

use arrow_buffer::BooleanBuffer;
use nervix_execution::HeldBytes;
use nervix_models::{FieldName, SchemaField, StateChangeFailure, Timestamp};
use nervix_primitives::sync::{Arc, CancellationToken, StdArc, oneshot};
use nervix_recovery::NoReceiver as _;

use super::{RecordChange, UnitCondition};
use crate::runtime::{
    deduplicator::{DeduplicatorKeyspace, PublishedKeys},
    entity_gate::NodeQuiesceWorkGuard,
    inferencer::{CarriedState, NativeGeneration},
    published_generation::Generation,
};

/// The keys of one deduplicator branch as its task published them between two batches.
pub(in crate::runtime) type CapturedKeys = StdArc<Generation<PublishedKeys>>;

/// What a statement asks the task of one processor branch to do with the branch's state between two
/// of its batches.
///
/// Each change carries the admission of the page it belongs to, so the unit counts it as its work
/// until the branch is done with it, whatever became of the statement. A planned move therefore
/// finds every change either applied or withdrawn.
pub(in crate::runtime) enum BranchStateChange {
    /// Publish a deduplicator's keys as the branch holds them, and answer with that publication.
    CaptureKeys {
        work: Arc<NodeQuiesceWorkGuard>,
        response: oneshot::Sender<CapturedKeys>,
    },
    /// Forget keys of a deduplicator, publish what is left, and answer how many went.
    ForgetKeys {
        work: Arc<NodeQuiesceWorkGuard>,
        keys: ForgottenKeys,
        ticket: ChangeTicket<u64>,
    },
    /// Read the carried generation an inferencer branch currently holds, or `None` when none is
    /// populated.
    CaptureInferencer {
        work: Arc<NodeQuiesceWorkGuard>,
        response: oneshot::Sender<Option<Arc<NativeGeneration>>>,
    },
    /// Clear an inferencer branch's carried record (optionally only if it still holds `expected`),
    /// publish `None`, and answer how many rows were removed (0 or 1).
    ClearInferencer {
        work: Arc<NodeQuiesceWorkGuard>,
        expected: Option<Arc<NativeGeneration>>,
        ticket: ChangeTicket<u64>,
    },
    /// Replace an inferencer branch's carried record with `replacement` if it still holds
    /// `expected`, publish the new generation, and answer how many rows changed (0 or 1).
    ReplaceInferencer {
        work: Arc<NodeQuiesceWorkGuard>,
        expected: Arc<NativeGeneration>,
        replacement: Arc<NativeGeneration>,
        ticket: ChangeTicket<u64>,
    },
    /// Scan, filter, optionally evaluate `SET`, invoke the guest's delete/update export, and save
    /// the live WASM branch instance between two callbacks in one uninterrupted sequence.
    ChangeWasmTable {
        work: Arc<NodeQuiesceWorkGuard>,
        request: WasmBranchStateChange,
        ticket: ChangeTicket<Result<u64, StateChangeFailure>>,
    },
}

/// Parameters for changing rows of one guest-declared state table on a live WASM branch instance.
pub(in crate::runtime) struct WasmBranchStateChange {
    pub(in crate::runtime) table: FieldName,
    pub(in crate::runtime) columns: Arc<Vec<SchemaField>>,
    pub(in crate::runtime) condition: Option<UnitCondition>,
    pub(in crate::runtime) change: RecordChange,
}

/// The keys a deduplicator branch forgets.
pub(in crate::runtime) enum ForgottenKeys {
    /// Every key the branch holds when it applies the change.
    Every,
    /// Some keys of a publication the statement judged.
    Selected(SelectedKeys),
}

/// The keys of one publication that a statement's condition selected.
pub(in crate::runtime) struct SelectedKeys {
    captured: CapturedKeys,
    /// One bit for each key of the publication, in its order.
    selected: BooleanBuffer,
    /// The bytes of the page's bitmap in the node's total, which the page's branches share.
    _held: Arc<HeldBytes>,
}

impl SelectedKeys {
    /// The keys of `captured` whose bits are set in `selected`, or nothing when none is.
    pub(in crate::runtime) fn of(
        captured: CapturedKeys,
        selected: BooleanBuffer,
        held: Arc<HeldBytes>,
    ) -> Option<Self> {
        debug_assert_eq!(selected.len(), captured.value.keys.len());
        if selected.count_set_bits() == 0 {
            return None;
        }
        Some(Self {
            captured,
            selected,
            _held: held,
        })
    }
}

impl BranchStateChange {
    /// Applies the change to a deduplicator branch's keys at the branch's time `now`, between two
    /// of its batches. A change its statement no longer waits for is dropped.
    pub(in crate::runtime) async fn apply_to_keys(
        self,
        keyspace: &mut DeduplicatorKeyspace,
        now: Timestamp,
        max_time: Duration,
    ) {
        match self {
            Self::CaptureKeys { work, response } => {
                if response.is_closed() {
                    return;
                }
                response
                    .send(keyspace.capture(now, max_time))
                    .means_peer_left("state change that judges a branch's keys");
                drop(work);
            }
            Self::ForgetKeys { work, keys, ticket } => {
                let Some(begun) = ticket.begin() else {
                    return;
                };
                let forgotten = match keys {
                    ForgottenKeys::Every => keyspace.forget_all(now, max_time).await,
                    ForgottenKeys::Selected(SelectedKeys {
                        captured,
                        selected,
                        _held,
                    }) => keyspace.forget(&captured, &selected).await,
                };
                begun.finish(forgotten);
                drop(work);
            }
            Self::CaptureInferencer { .. }
            | Self::ClearInferencer { .. }
            | Self::ReplaceInferencer { .. }
            | Self::ChangeWasmTable { .. } => {}
        }
    }

    /// Applies the change to an inferencer branch's carried state between two of its batches.
    /// A change its statement no longer waits for is dropped.
    pub(in crate::runtime) fn apply_to_inferencer(self, carried: &mut CarriedState) {
        match self {
            Self::CaptureInferencer { work, response } => {
                if response.is_closed() {
                    return;
                }
                response
                    .send(carried.carried_record())
                    .means_peer_left("state change that judges an inferencer branch's state");
                drop(work);
            }
            Self::ClearInferencer {
                work,
                expected,
                ticket,
            } => {
                let Some(begun) = ticket.begin() else {
                    return;
                };
                let cleared = carried.clear(expected.as_ref());
                begun.finish(cleared);
                drop(work);
            }
            Self::ReplaceInferencer {
                work,
                expected,
                replacement,
                ticket,
            } => {
                let Some(begun) = ticket.begin() else {
                    return;
                };
                let replaced = carried.replace(&expected, replacement);
                begun.finish(replaced);
                drop(work);
            }
            Self::CaptureKeys { .. }
            | Self::ForgetKeys { .. }
            | Self::ChangeWasmTable { .. } => {}
        }
    }
}

/// The owner's side of a change its statement can withdraw until the owner begins it.
///
/// Exactly one of the two decides: the owner claims the change with [`Self::begin`], or the
/// statement withdraws it, and whichever comes second finds the other's decision. A change that is
/// dropped without being begun changed nothing.
pub(in crate::runtime) struct ChangeTicket<T> {
    begun: oneshot::Sender<()>,
    outcome: oneshot::Sender<T>,
}

/// A change its owner began, which the statement waits for to its end.
pub(in crate::runtime) struct BegunChange<T> {
    outcome: oneshot::Sender<T>,
}

/// The statement's side of a change it handed to the owner of the state.
pub(in crate::runtime) struct AwaitedChange<T> {
    begun: oneshot::Receiver<()>,
    outcome: oneshot::Receiver<T>,
}

/// How a change a statement handed over ended.
#[derive(Debug, PartialEq, Eq)]
pub(in crate::runtime) enum ChangeEnd<T> {
    /// The owner applied the change.
    Applied(T),
    /// The statement withdrew the change before the owner began it, so it changed nothing.
    Withdrawn,
    /// The owner ended before it began the change, so the change changed nothing.
    NotBegun,
    /// The owner ended while it applied the change, so what it changed is not known.
    Interrupted,
}

/// The two sides of one change.
pub(in crate::runtime) fn change_ticket<T>() -> (ChangeTicket<T>, AwaitedChange<T>) {
    let (begun, begins) = oneshot::channel();
    let (outcome, ends) = oneshot::channel();
    (
        ChangeTicket { begun, outcome },
        AwaitedChange {
            begun: begins,
            outcome: ends,
        },
    )
}

impl<T> ChangeTicket<T> {
    /// Claims the change for its owner, or nothing once the statement withdrew it.
    pub(in crate::runtime) fn begin(self) -> Option<BegunChange<T>> {
        let Self { begun, outcome } = self;
        match begun.send(()) {
            Ok(()) => Some(BegunChange { outcome }),
            Err(()) => None,
        }
    }
}

impl<T> BegunChange<T> {
    /// Tells the statement what the change came to.
    pub(in crate::runtime) fn finish(self, outcome: T) {
        self.outcome
            .send(outcome)
            .means_peer_left("statement that changes the state");
    }
}

impl<T> AwaitedChange<T> {
    /// Waits for the change to end. Once `stop` is cancelled the change is withdrawn, unless its
    /// owner began it: a change that began is waited for to its end.
    pub(in crate::runtime) async fn end(self, stop: &CancellationToken) -> ChangeEnd<T> {
        let Self {
            mut begun,
            mut outcome,
        } = self;
        nervix_primitives::select! {
            biased;
            ended = &mut outcome => {
                return match ended {
                    Ok(outcome) => ChangeEnd::Applied(outcome),
                    // The owner let go of the change. Whether it had begun it by then decides
                    // whether anything can have changed.
                    Err(_) => match begun.try_recv() {
                        Ok(()) => ChangeEnd::Interrupted,
                        Err(_) => ChangeEnd::NotBegun,
                    },
                };
            }
            () = stop.cancelled() => {}
        }
        // Closing first makes the reading below final: the owner can no longer begin the change.
        begun.close();
        if begun.try_recv().is_err() {
            return ChangeEnd::Withdrawn;
        }
        match outcome.await {
            Ok(outcome) => ChangeEnd::Applied(outcome),
            Err(_) => ChangeEnd::Interrupted,
        }
    }
}
