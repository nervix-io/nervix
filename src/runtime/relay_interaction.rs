//! Shared relay-consumer scheduling.
//!
//! Layer: data plane.
//!
//! - **Owns.** Fair relay fan-in, branch-local input collection and control-event arbitration.
//! - **Depends on.** Bound domain clocks, relay batches and node quiescence accounting.
//! - **Must not know.** Node processing logic, connector I/O or domain-clock installation.
//!
//! This module owns the mechanics that are independent of a concrete runtime node: named relay
//! fan-in, source-local and branch-local collection, wake/force-flush arbitration, receiver-local
//! input draining, and quiesce work accounting. Nodes retain their processing and output behavior.
//!
//! A consumer supplies the deadlines it wants to wake for as a [`RuntimeWake`], each in the clock
//! coordinate that owns it. Relay-state tasks and processor supervisors wake on monotonic
//! maintenance deadlines; emitters add the logical deadline of their paced flush cadence beside
//! their monotonic retry and acknowledgement keepalive. Branch-local collection deadlines are
//! owned by the interaction itself and resolved against the bound domain clock of their input.
//! Connector ingestors consume external transports rather than relays and remain outside this
//! boundary.
//!
//! Force flush and watch-triggered shutdown capture a finite count from every receiver. The
//! interaction drains exactly that cut, releases every collection, and only then emits the control
//! event. This keeps a hot source from extending a flush forever. A drain-first command is the
//! graceful topology path: callers fence relay dispatch gates before sending it. Dropping the mode
//! terminally resolves any input left outside a finite cut instead of stranding attached ACKs.
//! Watch-triggered shutdown is therefore a terminal cut for one receiver, not a graph-wide drain:
//! an upstream node can still publish after a downstream receiver captured its cut. Domain
//! lifecycle code must stop graph sources and prove relay buffers, node work, and force-flush
//! obligations are quiescent before broadcasting the terminal watch value.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::{future::pending, task::Poll};

use ahash::{HashSet, HashSetExt};
use error_stack::Report;
use futures_util::{StreamExt as _, stream::FuturesUnordered};
use indexmap::IndexMap;
use meticulous::OptionExt as _;
use nervix_models::{AckMode, DiscardedWorkKind, RelayName, Unit};
use nervix_primitives::sync::{Arc, CancellationToken, mpsc, watch};
use thiserror::Error;

use super::{
    BranchBufferTimingResult, BranchKey, DomainClock, DomainForceFlushCompletion,
    DomainForceFlushParticipant, NodeQuiesceCounters, NodeQuiesceInputs, NodeQuiesceWorkGuard,
    RelayRecordBatch, RelayRuntimeFanIn, RelayTryRecv, RuntimeInputCollectPolicy,
    RuntimeInputCollector,
    branch_buffering::{BranchBufferDeadline, RuntimeWake, wait_for_branch_buffer_deadline},
    entity_drop,
};
use crate::runtime_ack::AckSet;

mod intake;
use intake::RelayIntake;

/// Why a relay interaction could not be built from its declared inputs, or could not go on
/// delivering the input it already accepted. The consumer that owns the interaction names itself
/// when it reports the failure.
#[derive(Debug, Error)]
pub(super) enum RelayInteractionError {
    #[error("relay interaction requires at least one input")]
    NoInputs,
    #[error("relay interaction input relay '{relay}' is declared more than once")]
    DuplicateInput { relay: RelayName },
    #[error("failed to collect input from relay '{relay}'")]
    CollectInput { relay: RelayName },
    #[error("failed to wait for collected relay input")]
    CollectionTiming,
    #[error("failed to resolve the relay consumer's own wake deadline")]
    WakeTiming,
}

impl RelayInteractionError {
    /// Whether the consumer could not resolve a deadline of its own, rather than one the
    /// interaction collects input for.
    pub(super) const fn is_wake_timing(&self) -> bool {
        match self {
            Self::WakeTiming => true,
            Self::NoInputs
            | Self::DuplicateInput { .. }
            | Self::CollectInput { .. }
            | Self::CollectionTiming => false,
        }
    }
}

/// How a command handles the input already held by its consumer's relays.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RelayCommandDrain {
    Skip,
    Ready,
    /// Capture the cut now and wait until the consumer can handle it. An empty cut can finish
    /// immediately.
    Deferred,
}

/// A relay interaction that failed after it accepted input, together with the acknowledgements of
/// every batch it still held. Its consumer resolves them under its own error policy.
#[derive(Debug)]
pub(super) struct RelayInteractionFailure {
    pub(super) error: Report<RelayInteractionError>,
    pub(super) acks: AckSet,
}

/// Commands classify whether already accepted relay input must be handled before the command.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the installed relay loop handles each admitted command and drain transition"
    )
)]
pub(super) trait RelayInteractionCommand: Send {
    fn drain_inputs_before_handling(&self) -> bool {
        false
    }

    /// Whether an input accepted by the command's finite drain may still wait for external state.
    ///
    /// Terminal commands use this to prevent a ready batch from turning graceful shutdown into an
    /// unbounded wait. Non-terminal drain commands can retain their ordinary backpressure
    /// contract.
    fn cancels_external_waits_while_draining(&self) -> bool {
        false
    }
}

/// How many commands an owner task's command channel queues. A sender waits for room, and every
/// command either awaits its answer, reports work its sender already finished or asks for the claim
/// of a key whose arrival its sender awaits, so one queued command keeps the task busy without
/// letting senders run ahead of it.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a single queued command is the owner task's backpressure contract: it keeps the \
                  task busy without letting senders run ahead, and every command awaits its \
                  answer or its effect or reports work already finished"
    )
)]
pub(super) const RELAY_INTERACTION_COMMAND_CAPACITY: usize = 1;

#[derive(Debug)]
pub(super) enum NoRelayInteractionCommand {}

impl RelayInteractionCommand for NoRelayInteractionCommand {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RelayInteractionStop {
    Shutdown,
    InputsClosed,
    CommandsClosed,
    ForceFlushClosed,
    /// The task's own stop was requested, while its domain keeps running.
    TaskStopped,
}

/// One force-flush obligation delivered by [`RelayInteraction`], paired with the quiesce work
/// guard that keeps the task counted as at work while it handles the flush.
///
/// The guard drops before the obligation completes, so a drain waiting on
/// `force_flush_obligations == 0` never observes stale `NodeWork` from the flush that just woke
/// it.
pub(super) struct RelayForceFlush {
    // Declared before `completion` so dropping an uncompleted flush also releases the work guard
    // before releasing the force-flush claim.
    work: Option<NodeQuiesceWorkGuard>,
    completion: DomainForceFlushCompletion,
}

impl RelayForceFlush {
    /// Releases this flush's quiesce work guard and then marks its force-flush obligation
    /// complete.
    pub(super) fn complete(self) -> bool {
        drop(self.work);
        self.completion.complete()
    }
}

impl std::fmt::Debug for RelayForceFlush {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RelayForceFlush")
            .field("completion", &self.completion)
            .field("holds_work", &self.work.is_some())
            .finish()
    }
}

#[derive(Debug)]
pub(super) enum RelayInteractionEvent<C> {
    Batch {
        relay: RelayName,
        batch: RelayRecordBatch,
    },
    Wake,
    ForceFlush(RelayForceFlush),
    Command(C),
    Stopped(RelayInteractionStop),
}

pub(super) struct RelayInteractionWork<C> {
    event: RelayInteractionEvent<C>,
    work: Option<NodeQuiesceWorkGuard>,
}

impl<C> RelayInteractionWork<C> {
    pub(super) fn into_parts(self) -> (RelayInteractionEvent<C>, Option<NodeQuiesceWorkGuard>) {
        (self.event, self.work)
    }
}

pub(super) struct RelayInteractionInput {
    relay: RelayName,
    /// The relay unit whose audience this input reads, where one interaction reads several units
    /// of one relay, as an emitter instance serving several partitions does. Absent where this is
    /// the interaction's only input from its relay.
    relay_unit: Option<Unit>,
    receiver: RelayRuntimeFanIn,
    collection_mode: RelayInputCollectionMode,
    /// Whether the branch of a batch is done with it once the interaction has it.
    leaves_branch: bool,
}

impl RelayInteractionInput {
    pub(super) fn immediate(relay: RelayName, receiver: RelayRuntimeFanIn) -> Self {
        Self {
            relay,
            relay_unit: None,
            receiver,
            collection_mode: RelayInputCollectionMode::Immediate,
            leaves_branch: false,
        }
    }

    /// This input reads the audience of `unit` of its relay, beside the interaction's inputs from
    /// that relay's other units.
    pub(super) fn of_relay_unit(mut self, unit: Unit) -> Self {
        self.relay_unit = Some(unit);
        self
    }

    /// The reader stands outside the branches it reads, as an emitter and a reingestor do, and
    /// answers its input as `mode` says. A branch waits for the answer of an attached reader. A
    /// detached one gives none, so the branch is done with a batch once this reader has it.
    pub(super) fn outside_branches(mut self, mode: AckMode) -> Self {
        self.leaves_branch = mode == AckMode::Detached;
        self
    }

    /// An input whose batches collect until `policy` flushes them, counting in `held`, the node's
    /// line for route and collect buffers, while they wait.
    pub(super) fn collecting(
        relay: RelayName,
        receiver: RelayRuntimeFanIn,
        policy: RuntimeInputCollectPolicy,
        domain_clock: DomainClock,
        held: nervix_execution::HeldLine,
    ) -> Self {
        Self {
            relay,
            relay_unit: None,
            receiver,
            collection_mode: RelayInputCollectionMode::Collect {
                policy,
                domain_clock,
                held,
            },
            leaves_branch: false,
        }
    }
}

#[derive(Debug)]
enum RelayInputCollectionMode {
    Immediate,
    Collect {
        policy: RuntimeInputCollectPolicy,
        domain_clock: DomainClock,
        /// The node's line for route and collect buffers, resolved when the input was bound.
        held: nervix_execution::HeldLine,
    },
}

/// Why collecting the input of one relay failed. The interaction names the relay above it.
#[derive(Debug, Error)]
enum RelayInputCollectionError {
    #[error("could not read the domain clock while collecting input")]
    CollectClock,
    #[error("could not read the domain clock while releasing input")]
    ReleaseClock,
    #[error("could not inspect a collected-input deadline")]
    InspectDeadline,
    #[error("failed to concatenate collected input")]
    Concatenate,
}

/// A collection failure, together with the acknowledgements of the input the collection held.
#[derive(Debug)]
struct RelayInputCollectionFailure {
    error: Report<RelayInputCollectionError>,
    acks: AckSet,
}

impl RelayInputCollectionFailure {
    /// The same failure as one of the interaction, beneath the relay whose input it collected.
    fn into_interaction_failure(self, relay: &RelayName) -> RelayInteractionFailure {
        RelayInteractionFailure {
            error: self
                .error
                .change_context(RelayInteractionError::CollectInput {
                    relay: relay.clone(),
                }),
            acks: self.acks,
        }
    }
}

#[derive(Debug)]
struct RelayInputCollection {
    mode: RelayInputCollectionMode,
    /// Collected batches keyed by branch, in the order the branches first collected. Arrival order
    /// decides which branch flushes next, and the key resolves the branch a batch belongs to, so
    /// this is one ordered map instead of a map plus a separate order sequence to scan.
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "processor or generator bookkeeping independently tracks branches; use branch-owned parts or the partition table in https://app.clickup.com/t/86bd1z1bj"
        )
    )]
    pending: IndexMap<Option<BranchKey>, RuntimeInputCollector>,
    quiesce_counters: Option<Arc<NodeQuiesceCounters>>,
    pending_batches: usize,
}

/// One batch released from a source's input collection together with the quiesce guard acquired
/// before the collection withdrew its own admitted count.
struct TakenCollection {
    batch: RelayRecordBatch,
    work: Option<NodeQuiesceWorkGuard>,
}

/// One collected batch released by [`RelayInteractionInputs`] for a named relay.
struct ReleasedCollection {
    relay: RelayName,
    batch: RelayRecordBatch,
    work: Option<NodeQuiesceWorkGuard>,
}

impl RelayInputCollection {
    fn new(
        mode: RelayInputCollectionMode,
        quiesce_counters: Option<Arc<NodeQuiesceCounters>>,
    ) -> Self {
        Self {
            mode,
            pending: IndexMap::new(),
            quiesce_counters,
            pending_batches: 0,
        }
    }

    fn push(
        &mut self,
        batch: RelayRecordBatch,
    ) -> Result<Option<RelayRecordBatch>, RelayInputCollectionFailure> {
        let (policy, domain_clock, held) = match &self.mode {
            RelayInputCollectionMode::Immediate => return Ok(Some(batch)),
            RelayInputCollectionMode::Collect {
                policy,
                domain_clock,
                held,
            } => (*policy, domain_clock, held),
        };
        let snapshot = match domain_clock.snapshot() {
            Ok(snapshot) => snapshot,
            Err(error) => {
                return Err(RelayInputCollectionFailure {
                    error: error.change_context(RelayInputCollectionError::CollectClock),
                    acks: batch.merged_acks(),
                });
            }
        };
        let key = batch.key.clone();
        let collection = self
            .pending
            .entry(key.clone())
            .or_insert_with(|| RuntimeInputCollector::new(policy, held));
        let size_boundary_reached = collection.push(batch, domain_clock, &snapshot);
        self.pending_batches = self
            .pending_batches
            .checked_add(1)
            .assured("the pending batches counted here are already held in memory");
        if let Some(counters) = &self.quiesce_counters {
            counters.admit(1);
        }
        if size_boundary_reached {
            return self.take(&key).map(Some);
        }
        Ok(None)
    }

    fn deadlines(&self) -> Vec<(DomainClock, BranchBufferDeadline)> {
        let domain_clock = match &self.mode {
            RelayInputCollectionMode::Immediate => return Vec::new(),
            RelayInputCollectionMode::Collect { domain_clock, .. } => domain_clock,
        };
        self.pending
            .values()
            .filter_map(RuntimeInputCollector::deadline)
            .map(|deadline| (domain_clock.clone(), deadline))
            .collect()
    }

    fn take_due(&mut self) -> Result<Option<TakenCollection>, RelayInputCollectionFailure> {
        let domain_clock = match &self.mode {
            RelayInputCollectionMode::Immediate => return Ok(None),
            RelayInputCollectionMode::Collect { domain_clock, .. } => domain_clock.clone(),
        };
        let snapshot = match domain_clock.snapshot() {
            Ok(snapshot) => snapshot,
            Err(error) => {
                return Err(RelayInputCollectionFailure {
                    error: error.change_context(RelayInputCollectionError::ReleaseClock),
                    acks: self.pending_acks(),
                });
            }
        };
        let mut due_key = None;
        for (key, collection) in &self.pending {
            let is_due = match collection.is_due(&domain_clock, &snapshot) {
                Ok(is_due) => is_due,
                Err(error) => {
                    return Err(RelayInputCollectionFailure {
                        error: error.change_context(RelayInputCollectionError::InspectDeadline),
                        acks: self.pending_acks(),
                    });
                }
            };
            if is_due {
                due_key = Some(key.clone());
                break;
            }
        }
        let key = due_key;
        let Some(key) = key else {
            return Ok(None);
        };
        self.take_with_work(&key).map(Some)
    }

    fn take_any(&mut self) -> Result<Option<TakenCollection>, RelayInputCollectionFailure> {
        let Some((key, _)) = self.pending.first() else {
            return Ok(None);
        };
        let key = key.clone();
        self.take_with_work(&key).map(Some)
    }

    /// Releases `key` while overlapping quiesce work accounting across withdrawal, without
    /// pulsing admitted work when no batch is due.
    fn take_with_work(
        &mut self,
        key: &Option<BranchKey>,
    ) -> Result<TakenCollection, RelayInputCollectionFailure> {
        let work = self
            .quiesce_counters
            .as_ref()
            .map(|counters| NodeQuiesceWorkGuard::begin(counters.clone()));
        let batch = self.take(key)?;
        Ok(TakenCollection { batch, work })
    }

    fn take(
        &mut self,
        key: &Option<BranchKey>,
    ) -> Result<RelayRecordBatch, RelayInputCollectionFailure> {
        let mut collection = self
            .pending
            .shift_remove(key)
            .verified("take is only called with a key the pending map still holds");
        self.pending_batches = self
            .pending_batches
            .checked_sub(collection.pending_len())
            .verified("every batch in this collection raised the pending count when it arrived");
        if let Some(counters) = &self.quiesce_counters {
            counters.withdraw_admitted(collection.pending_len());
        }
        match RelayRecordBatch::concat_preserving(collection.take_pending()) {
            Ok(batch) => Ok(batch),
            Err(failure) => {
                let failure = *failure;
                let acks =
                    AckSet::merged(failure.preserved.iter().map(RelayRecordBatch::merged_acks));
                Err(RelayInputCollectionFailure {
                    error: failure
                        .error
                        .change_context(RelayInputCollectionError::Concatenate),
                    acks,
                })
            }
        }
    }

    fn pending_acks(&self) -> AckSet {
        AckSet::merged(
            self.pending
                .values()
                .map(RuntimeInputCollector::merged_acks),
        )
    }
}

impl RelayInputCollection {
    /// Releases as done every batch this collection holds, as the drop that destroys its
    /// consumer does, and counts their rows as `kind`.
    fn release_as_done(
        &mut self,
        kind: DiscardedWorkKind,
        released: &mut entity_drop::DiscardedWorkCounts,
    ) {
        if let Some(counters) = &self.quiesce_counters {
            counters.withdraw_admitted(self.pending_batches);
        }
        self.pending_batches = 0;
        for (_, mut collection) in std::mem::take(&mut self.pending) {
            for batch in collection.take_pending() {
                released.release_batch(kind, batch);
            }
        }
    }
}

impl RelayInteractionSource {
    /// Leaves the relay's fan-out as the drop that destroys its consumer does, and releases as
    /// done every batch this source collected or the relay delivered to it, counting their rows
    /// as `kind`. The consumer's registration was removed before, so no publication counts it.
    fn release_as_done(
        &mut self,
        kind: DiscardedWorkKind,
        released: &mut entity_drop::DiscardedWorkCounts,
    ) {
        self.collection.release_as_done(kind, released);
        for batch in self.receiver.depart_releasing() {
            released.release_batch(kind, batch);
        }
        self.closed = true;
    }
}

impl<C: RelayInteractionCommand> RelayInteraction<C> {
    /// How many batches this interaction took from its relays and still collects.
    pub(super) fn collected_batches(&self) -> usize {
        let mut batches = 0_usize;
        for source in &self.inputs.sources {
            batches = batches
                .checked_add(source.collection.pending_batches)
                .assured("the pending batches counted here are already held in memory");
        }
        batches
    }

    /// Leaves every relay this interaction reads and releases as done every batch it took from
    /// them and has not handed on, as the drop that destroys its owner does, counting their rows
    /// as `kind`.
    pub(super) fn release_held_input_as_done(
        &mut self,
        kind: DiscardedWorkKind,
        released: &mut entity_drop::DiscardedWorkCounts,
    ) {
        for source in &mut self.inputs.sources {
            source.release_as_done(kind, released);
        }
    }
}

impl Drop for RelayInputCollection {
    fn drop(&mut self) {
        if let Some(counters) = &self.quiesce_counters {
            counters.withdraw_admitted(self.pending_batches);
        }
        for collection in self.pending.values() {
            collection.no_ack_pending("relay interaction dropped collected input");
        }
    }
}

struct RelayInteractionSource {
    relay: RelayName,
    receiver: RelayRuntimeFanIn,
    collection: RelayInputCollection,
    leaves_branch: bool,
    closed: bool,
}

impl Drop for RelayInteractionSource {
    fn drop(&mut self) {
        while let RelayTryRecv::Batch(batch) = self.receiver.try_recv() {
            batch
                .merged_acks()
                .no_ack("relay interaction dropped queued input");
        }
    }
}

struct RelayInteractionInputs {
    /// Shows the backlog of every source to the drain of the graph node that reads them. It keeps
    /// their queues, so it is declared, and dropped, before they are.
    _queued: Option<NodeQuiesceInputs>,
    sources: Vec<RelayInteractionSource>,
    receive_cursor: usize,
    collection_cursor: usize,
    quiesce_counters: Option<Arc<NodeQuiesceCounters>>,
}

enum ReadyInput {
    Batch(usize, RelayRecordBatch, Option<NodeQuiesceWorkGuard>),
    Exhausted,
}

impl RelayInteractionInputs {
    fn new(
        inputs: Vec<RelayInteractionInput>,
        quiesce_counters: Option<Arc<NodeQuiesceCounters>>,
    ) -> error_stack::Result<Self, RelayInteractionError> {
        if inputs.is_empty() {
            return Err(Report::new(RelayInteractionError::NoInputs));
        }
        let mut declared = HashSet::new();
        let mut sources = Vec::with_capacity(inputs.len());
        for input in inputs {
            if !declared.insert((input.relay.clone(), input.relay_unit)) {
                return Err(Report::new(RelayInteractionError::DuplicateInput {
                    relay: input.relay,
                }));
            }
            sources.push(RelayInteractionSource {
                relay: input.relay,
                receiver: input.receiver,
                collection: RelayInputCollection::new(
                    input.collection_mode,
                    quiesce_counters.clone(),
                ),
                leaves_branch: input.leaves_branch,
                closed: false,
            });
        }
        let queued = match quiesce_counters.as_ref() {
            Some(counters) => {
                let mut queues = Vec::with_capacity(sources.len());
                for source in &sources {
                    queues.push((source.relay.clone(), source.receiver.backlog()));
                }
                Some(nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "a relay interaction registers the queues of its inputs once, as its task is \
                     built and before it reads any of them",
                    NodeQuiesceInputs::register(counters.clone(), queues)
                ))
            }
            None => None,
        };
        Ok(Self {
            _queued: queued,
            sources,
            receive_cursor: 0,
            collection_cursor: 0,
            quiesce_counters,
        })
    }

    fn pending_snapshot(&self) -> Vec<usize> {
        self.sources
            .iter()
            .map(|source| {
                if source.closed {
                    0
                } else {
                    source.receiver.pending_len()
                }
            })
            .collect()
    }

    fn poll_recv(&mut self, cx: &mut std::task::Context<'_>) -> Poll<Option<ReceivedBatch>> {
        let source_count = self.sources.len();
        let mut open = false;
        let quiesce_counters = self.quiesce_counters.clone();
        for offset in 0..source_count {
            let index = (self.receive_cursor + offset) % source_count;
            let source = &mut self.sources[index];
            if source.closed {
                continue;
            }
            open = true;
            match source
                .receiver
                .poll_recv_with_quiesce(cx, quiesce_counters.as_ref())
            {
                Poll::Ready(Some((batch, work))) => {
                    self.receive_cursor = (index + 1) % source_count;
                    return Poll::Ready(Some(ReceivedBatch {
                        source: index,
                        batch,
                        work,
                    }));
                }
                Poll::Ready(None) => source.closed = true,
                Poll::Pending => {}
            }
        }
        if open && self.sources.iter().any(|source| !source.closed) {
            Poll::Pending
        } else {
            Poll::Ready(None)
        }
    }

    fn try_recv_snapshot(&mut self, remaining: &mut [usize]) -> ReadyInput {
        let source_count = self.sources.len();
        let quiesce_counters = self.quiesce_counters.clone();
        for offset in 0..source_count {
            let index = (self.receive_cursor + offset) % source_count;
            if remaining[index] == 0 || self.sources[index].closed {
                continue;
            }
            match self.sources[index]
                .receiver
                .try_recv_with_quiesce(quiesce_counters.as_ref())
            {
                RelayTryRecv::Batch((batch, work)) => {
                    remaining[index] = remaining[index]
                        .checked_sub(1)
                        .verified("this loop skips a source whose remaining cut is already empty");
                    self.receive_cursor = (index + 1) % source_count;
                    return ReadyInput::Batch(index, batch, work);
                }
                RelayTryRecv::Empty => {
                    // The finite cut only includes batches ready when it was captured. `len()` and
                    // `try_recv()` are observed by this interaction's sole receiver, so this is a
                    // defensive race fallback rather than a reason to extend the drain.
                    remaining[index] = 0;
                }
                RelayTryRecv::Closed => {
                    self.sources[index].closed = true;
                    remaining[index] = 0;
                }
            }
        }
        ReadyInput::Exhausted
    }

    fn accept(
        &mut self,
        source: usize,
        mut batch: RelayRecordBatch,
    ) -> Result<Option<(RelayName, RelayRecordBatch)>, RelayInteractionFailure> {
        let source = &mut self.sources[source];
        let relay = source.relay.clone();
        if source.leaves_branch {
            batch.acks.leave_branch();
        }
        let collected = match source.collection.push(batch) {
            Ok(collected) => collected,
            Err(failure) => return Err(failure.into_interaction_failure(&relay)),
        };
        let Some(batch) = collected else {
            return Ok(None);
        };
        Ok(Some((relay, batch)))
    }

    fn collection_deadlines(&self) -> Vec<(DomainClock, BranchBufferDeadline)> {
        self.sources
            .iter()
            .flat_map(|source| source.collection.deadlines())
            .collect()
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the retained relay collection invokes its provided take \
                                   callback; local callback bodies remain checked")
    )]
    fn take_collection(
        &mut self,
        mut take: impl FnMut(
            &mut RelayInputCollection,
        ) -> Result<Option<TakenCollection>, RelayInputCollectionFailure>,
    ) -> Result<Option<ReleasedCollection>, RelayInteractionFailure> {
        let source_count = self.sources.len();
        for offset in 0..source_count {
            let index = (self.collection_cursor + offset) % source_count;
            let relay = self.sources[index].relay.clone();
            let taken = match take(&mut self.sources[index].collection) {
                Ok(taken) => taken,
                Err(failure) => return Err(failure.into_interaction_failure(&relay)),
            };
            if let Some(TakenCollection { batch, work }) = taken {
                self.collection_cursor = (index + 1) % source_count;
                return Ok(Some(ReleasedCollection { relay, batch, work }));
            }
        }
        Ok(None)
    }

    fn pending_acks(&self) -> AckSet {
        AckSet::merged(
            self.sources
                .iter()
                .map(|source| source.collection.pending_acks()),
        )
    }
}

enum DrainFinish<C> {
    ForceFlush(DomainForceFlushCompletion),
    Command(C),
    Stop(RelayInteractionStop),
}

struct RelayInteractionDrain<C> {
    remaining: Vec<usize>,
    finish: DrainFinish<C>,
}

enum ReadyCommand<C> {
    None,
    Command(C),
    Closed,
}

pub(super) struct RelayInteraction<C> {
    inputs: RelayInteractionInputs,
    shutdown_rx: watch::Receiver<bool>,
    force_flush: Option<DomainForceFlushParticipant>,
    commands: Option<mpsc::Receiver<C>>,
    /// The task's own stop, apart from its domain's shutdown, when the task has one.
    stop: Option<CancellationToken>,
    quiesce_counters: Option<Arc<NodeQuiesceCounters>>,
    drain: Option<RelayInteractionDrain<C>>,
    terminal_drain: bool,
}

impl RelayInteraction<NoRelayInteractionCommand> {
    /// An interaction that ends only with its domain, which only the tests of the interaction
    /// itself need: every task the node runs can also be stopped on its own.
    #[cfg(test)]
    pub(super) fn new(
        inputs: Vec<RelayInteractionInput>,
        shutdown_rx: watch::Receiver<bool>,
        force_flush: Option<DomainForceFlushParticipant>,
        quiesce_counters: Option<Arc<NodeQuiesceCounters>>,
    ) -> error_stack::Result<Self, RelayInteractionError> {
        Self::build(
            inputs,
            shutdown_rx,
            force_flush,
            quiesce_counters,
            None,
            None,
        )
    }

    /// An interaction of a task that takes no commands and can be stopped on its own: once `stop`
    /// is cancelled it drains the input cut it holds, as its domain's shutdown does, and then
    /// reports the task stopped.
    pub(super) fn with_stop(
        inputs: Vec<RelayInteractionInput>,
        shutdown_rx: watch::Receiver<bool>,
        force_flush: Option<DomainForceFlushParticipant>,
        quiesce_counters: Option<Arc<NodeQuiesceCounters>>,
        stop: CancellationToken,
    ) -> error_stack::Result<Self, RelayInteractionError> {
        Self::build(
            inputs,
            shutdown_rx,
            force_flush,
            quiesce_counters,
            None,
            Some(stop),
        )
    }
}

impl<C: RelayInteractionCommand> RelayInteraction<C> {
    pub(super) fn with_commands(
        inputs: Vec<RelayInteractionInput>,
        shutdown_rx: watch::Receiver<bool>,
        force_flush: Option<DomainForceFlushParticipant>,
        quiesce_counters: Option<Arc<NodeQuiesceCounters>>,
        commands: mpsc::Receiver<C>,
    ) -> error_stack::Result<Self, RelayInteractionError> {
        Self::build(
            inputs,
            shutdown_rx,
            force_flush,
            quiesce_counters,
            Some(commands),
            None,
        )
    }

    fn build(
        inputs: Vec<RelayInteractionInput>,
        shutdown_rx: watch::Receiver<bool>,
        force_flush: Option<DomainForceFlushParticipant>,
        quiesce_counters: Option<Arc<NodeQuiesceCounters>>,
        commands: Option<mpsc::Receiver<C>>,
        stop: Option<CancellationToken>,
    ) -> error_stack::Result<Self, RelayInteractionError> {
        Ok(Self {
            inputs: RelayInteractionInputs::new(inputs, quiesce_counters.clone())?,
            shutdown_rx,
            force_flush,
            commands,
            stop,
            quiesce_counters,
            drain: None,
            terminal_drain: false,
        })
    }

    /// Returns whether the current event belongs to a finite input cut.
    pub(super) fn is_draining(&self) -> bool {
        self.drain.is_some()
    }

    /// Returns whether external waits must be canceled while handling the current finite cut.
    pub(super) fn is_terminal_drain(&self) -> bool {
        self.terminal_drain
    }

    #[cfg(any(test, feature = "benchmarks"))]
    pub(super) async fn next(
        &mut self,
        wake: RuntimeWake,
    ) -> Result<RelayInteractionWork<C>, RelayInteractionFailure> {
        self.next_with_input(wake, true).await
    }

    /// Returns the next control, wake, collection, or relay event while optionally pausing new
    /// relay dequeues. Already-collected input and terminal drains remain deliverable, while a
    /// force flush respects the pause and operates only on work the node already owns. This lets a
    /// node preserve relay backpressure while an external dependency is unavailable without hiding
    /// force-flush or shutdown behind the dependency wait.
    pub(super) async fn next_with_input(
        &mut self,
        wake: RuntimeWake,
        receive_input: bool,
    ) -> Result<RelayInteractionWork<C>, RelayInteractionFailure> {
        self.next_with_command_drain(wake, receive_input, |command| {
            if command.drain_inputs_before_handling() {
                RelayCommandDrain::Ready
            } else {
                RelayCommandDrain::Skip
            }
        })
        .await
    }

    /// Lets a consumer keep a command's finite cut queued while it cannot handle that input.
    /// The consumer can resume it on a later call. Dropping this wait keeps the original cut.
    pub(super) async fn next_with_command_drain(
        &mut self,
        wake: RuntimeWake,
        receive_input: bool,
        command_drain: impl Fn(&C) -> RelayCommandDrain,
    ) -> Result<RelayInteractionWork<C>, RelayInteractionFailure> {
        self.next_with_intake(wake, RelayIntake::of(receive_input), command_drain)
            .await
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the relay interaction calls its consumer's policy for the \
                                   ready command; local callback bodies remain checked")
    )]
    async fn next_with_intake(
        &mut self,
        wake: RuntimeWake,
        intake: RelayIntake,
        command_drain: impl Fn(&C) -> RelayCommandDrain,
    ) -> Result<RelayInteractionWork<C>, RelayInteractionFailure> {
        if self.drain.is_none() {
            self.terminal_drain = false;
        }
        loop {
            nervix_primitives::task::consume_budget().await;

            if self.drain.is_some() {
                if self.drain_waits_for_input(&command_drain) {
                    return self.wait_for_deferred_drain(&wake).await;
                }
                return self.next_drain_work().await;
            }

            match self.ready_command() {
                ReadyCommand::Command(command) => {
                    if command_drain(&command) != RelayCommandDrain::Skip {
                        self.begin_drain(DrainFinish::Command(command), true);
                        continue;
                    }
                    return Ok(self.work(RelayInteractionEvent::Command(command)));
                }
                ReadyCommand::Closed => {
                    self.begin_drain(
                        DrainFinish::Stop(RelayInteractionStop::CommandsClosed),
                        true,
                    );
                    continue;
                }
                ReadyCommand::None => {}
            }

            if *self.shutdown_rx.borrow() {
                self.begin_drain(DrainFinish::Stop(RelayInteractionStop::Shutdown), true);
                continue;
            }
            if let Some(stop) = &self.stop
                && stop.is_cancelled()
            {
                self.begin_drain(DrainFinish::Stop(RelayInteractionStop::TaskStopped), true);
                continue;
            }

            if let Some(completion) = self.force_flush_changed() {
                self.begin_drain(DrainFinish::ForceFlush(completion), intake.receives());
                continue;
            }
            if self.drain.is_some() {
                continue;
            }

            // A due wake precedes ready input, so a paced flush or a due retry is never starved
            // by a hot source. Input the wake did not take stays collected for the next call.
            match wake.is_reached() {
                Ok(true) => return Ok(self.work(RelayInteractionEvent::Wake)),
                Ok(false) => {}
                Err(error) => return self.wake_work(Err(error)),
            }
            if intake.releases_collections()
                && let Some(ReleasedCollection { relay, batch, work }) = self
                    .inputs
                    .take_collection(RelayInputCollection::take_due)?
            {
                return Ok(self.work_with(RelayInteractionEvent::Batch { relay, batch }, work));
            }

            let collection_deadlines = if intake.releases_collections() {
                self.inputs.collection_deadlines()
            } else {
                Vec::new()
            };
            let selected = nervix_primitives::select! {
                biased;
                command = recv_optional_command(&mut self.commands) => Selected::Command(command),
                changed = self.shutdown_rx.changed() => {
                    Selected::Shutdown(changed.map_err(|_| ()))
                }
                () = cancelled_optional_stop(&self.stop) => Selected::TaskStopped,
                changed = changed_optional_force_flush(&mut self.force_flush) => {
                    Selected::ForceFlush(changed)
                }
                result = wake.wait() => Selected::Wake(result),
                result = wait_for_collection_deadlines(collection_deadlines) => {
                    Selected::CollectionDue(result)
                }
                input = std::future::poll_fn(|cx| self.inputs.poll_recv(cx)), if intake.receives() => {
                    Selected::Input(input)
                }
            };
            match selected {
                Selected::Command(Some(command)) => {
                    if command_drain(&command) != RelayCommandDrain::Skip {
                        self.begin_drain(DrainFinish::Command(command), true);
                    } else {
                        return Ok(self.work(RelayInteractionEvent::Command(command)));
                    }
                }
                Selected::Command(None) => self.begin_drain(
                    DrainFinish::Stop(RelayInteractionStop::CommandsClosed),
                    true,
                ),
                Selected::Shutdown(changed) => {
                    if changed.is_err() || *self.shutdown_rx.borrow() {
                        self.begin_drain(DrainFinish::Stop(RelayInteractionStop::Shutdown), true);
                    }
                }
                Selected::TaskStopped => {
                    self.begin_drain(DrainFinish::Stop(RelayInteractionStop::TaskStopped), true);
                }
                Selected::ForceFlush(Ok(completion)) => {
                    self.begin_drain(DrainFinish::ForceFlush(completion), intake.receives());
                }
                Selected::ForceFlush(Err(())) => self.begin_drain(
                    DrainFinish::Stop(RelayInteractionStop::ForceFlushClosed),
                    true,
                ),
                Selected::Wake(result) => return self.wake_work(result),
                Selected::CollectionDue(Ok(())) => {}
                Selected::CollectionDue(Err(error)) => {
                    return Err(RelayInteractionFailure {
                        error: error.change_context(RelayInteractionError::CollectionTiming),
                        acks: self.inputs.pending_acks(),
                    });
                }
                Selected::Input(Some(received)) => {
                    if let Some((relay, batch)) =
                        self.inputs.accept(received.source, received.batch)?
                    {
                        return Ok(self.work_with(
                            RelayInteractionEvent::Batch { relay, batch },
                            received.work,
                        ));
                    }
                }
                Selected::Input(None) => {
                    self.begin_drain(DrainFinish::Stop(RelayInteractionStop::InputsClosed), true)
                }
            }
        }
    }

    fn work(&self, event: RelayInteractionEvent<C>) -> RelayInteractionWork<C> {
        self.work_with(event, self.begin_work())
    }

    fn wake_work(
        &self,
        result: BranchBufferTimingResult<()>,
    ) -> Result<RelayInteractionWork<C>, RelayInteractionFailure> {
        match result {
            Ok(()) => Ok(self.work(RelayInteractionEvent::Wake)),
            Err(error) => Err(RelayInteractionFailure {
                error: error.change_context(RelayInteractionError::WakeTiming),
                acks: self.inputs.pending_acks(),
            }),
        }
    }

    fn begin_work(&self) -> Option<NodeQuiesceWorkGuard> {
        self.quiesce_counters
            .as_ref()
            .map(|counters| NodeQuiesceWorkGuard::begin(counters.clone()))
    }

    fn work_with(
        &self,
        event: RelayInteractionEvent<C>,
        work: Option<NodeQuiesceWorkGuard>,
    ) -> RelayInteractionWork<C> {
        RelayInteractionWork { event, work }
    }

    fn ready_command(&mut self) -> ReadyCommand<C> {
        let Some(commands) = &mut self.commands else {
            return ReadyCommand::None;
        };
        match commands.try_recv() {
            Ok(command) => ReadyCommand::Command(command),
            Err(mpsc::error::TryRecvError::Empty) => ReadyCommand::None,
            Err(mpsc::error::TryRecvError::Disconnected) => ReadyCommand::Closed,
        }
    }

    fn force_flush_changed(&mut self) -> Option<DomainForceFlushCompletion> {
        let Some(force_flush) = &mut self.force_flush else {
            return None;
        };
        match force_flush.pending_completion() {
            Ok(completion) => completion,
            Err(()) => {
                self.begin_drain(
                    DrainFinish::Stop(RelayInteractionStop::ForceFlushClosed),
                    true,
                );
                None
            }
        }
    }

    fn begin_drain(&mut self, finish: DrainFinish<C>, drain_ready_inputs: bool) {
        if self.drain.is_none() {
            self.terminal_drain = match &finish {
                DrainFinish::ForceFlush(_) => false,
                DrainFinish::Command(command) => command.cancels_external_waits_while_draining(),
                DrainFinish::Stop(_) => true,
            };
            self.drain = Some(RelayInteractionDrain {
                remaining: if drain_ready_inputs {
                    self.inputs.pending_snapshot()
                } else {
                    vec![0; self.inputs.sources.len()]
                },
                finish,
            });
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the consumer's policy decides whether its cut can run now; \
                                   local callback bodies remain checked")
    )]
    fn drain_waits_for_input(&self, command_drain: &impl Fn(&C) -> RelayCommandDrain) -> bool {
        self.drain.as_ref().is_some_and(|drain| {
            matches!(&drain.finish, DrainFinish::Command(command)
                if command_drain(command) == RelayCommandDrain::Deferred)
                && (drain.remaining.iter().any(|&remaining| remaining > 0)
                    || self
                        .inputs
                        .sources
                        .iter()
                        .any(|source| source.collection.pending_batches > 0))
        })
    }

    async fn wait_for_deferred_drain(
        &mut self,
        wake: &RuntimeWake,
    ) -> Result<RelayInteractionWork<C>, RelayInteractionFailure> {
        let stop = nervix_primitives::select! {
            biased;
            () = wait_for_shutdown(&mut self.shutdown_rx) => RelayInteractionStop::Shutdown,
            () = cancelled_optional_stop(&self.stop) => RelayInteractionStop::TaskStopped,
            result = wake.wait() => return self.wake_work(result),
        };
        // A terminal stop takes its own cut at shutdown, including input admitted since the
        // deferred command captured its cut.
        self.drain = None;
        self.begin_drain(DrainFinish::Stop(stop), true);
        self.next_drain_work().await
    }

    async fn next_drain_work(
        &mut self,
    ) -> Result<RelayInteractionWork<C>, RelayInteractionFailure> {
        loop {
            nervix_primitives::task::consume_budget().await;
            let ready = {
                let drain = self
                    .drain
                    .as_mut()
                    .verified("this path only runs while the interaction is draining");
                self.inputs.try_recv_snapshot(&mut drain.remaining)
            };
            let input = match ready {
                ReadyInput::Batch(source, batch, work) => Some((source, batch, work)),
                ReadyInput::Exhausted => None,
            };
            if let Some((source, batch, work)) = input {
                if let Some((relay, batch)) = self.inputs.accept(source, batch)? {
                    return Ok(self.work_with(RelayInteractionEvent::Batch { relay, batch }, work));
                }
                continue;
            }
            if let Some(ReleasedCollection { relay, batch, work }) = self
                .inputs
                .take_collection(RelayInputCollection::take_any)?
            {
                return Ok(self.work_with(RelayInteractionEvent::Batch { relay, batch }, work));
            }
            let drain = self
                .drain
                .take()
                .verified("this path only runs while the interaction is draining");
            return match drain.finish {
                DrainFinish::ForceFlush(completion) => Ok(self.work_with(
                    RelayInteractionEvent::ForceFlush(RelayForceFlush {
                        work: self.begin_work(),
                        completion,
                    }),
                    None,
                )),
                DrainFinish::Command(command) => {
                    Ok(self.work(RelayInteractionEvent::Command(command)))
                }
                DrainFinish::Stop(reason) => Ok(self.work(RelayInteractionEvent::Stopped(reason))),
            };
        }
    }
}

enum Selected<C> {
    Command(Option<C>),
    Shutdown(Result<(), ()>),
    TaskStopped,
    ForceFlush(Result<DomainForceFlushCompletion, ()>),
    Wake(BranchBufferTimingResult<()>),
    CollectionDue(BranchBufferTimingResult<()>),
    Input(Option<ReceivedBatch>),
}

/// A batch dequeued from one of a node's inputs, with the quiesce work it already owns. The work
/// guard travels with the batch so quiesce accounting never has a gap between dequeue and handling.
struct ReceivedBatch {
    source: usize,
    batch: RelayRecordBatch,
    work: Option<NodeQuiesceWorkGuard>,
}

async fn recv_optional_command<C>(commands: &mut Option<mpsc::Receiver<C>>) -> Option<C> {
    match commands {
        Some(commands) => commands.recv().await,
        None => pending().await,
    }
}

/// Waits until `shutdown` tells its receiver to stop, or nobody is left to tell it.
pub(super) async fn wait_for_shutdown(shutdown: &mut watch::Receiver<bool>) {
    // A closed watch also calls for the terminal drain and holds no guard.
    if let Ok(stopped) = shutdown.wait_for(|stopped| *stopped).await {
        drop(stopped);
    }
}

async fn cancelled_optional_stop(stop: &Option<CancellationToken>) {
    match stop {
        Some(stop) => stop.cancelled().await,
        None => pending().await,
    }
}

async fn changed_optional_force_flush(
    participant: &mut Option<DomainForceFlushParticipant>,
) -> Result<DomainForceFlushCompletion, ()> {
    match participant {
        Some(participant) => participant.changed().await,
        None => pending().await,
    }
}

async fn wait_for_collection_deadlines(
    deadlines: Vec<(DomainClock, BranchBufferDeadline)>,
) -> BranchBufferTimingResult<()> {
    if deadlines.is_empty() {
        pending::<()>().await;
        return Ok(());
    }
    let mut waits = FuturesUnordered::new();
    for (clock, deadline) in deadlines {
        waits.push(async move { wait_for_branch_buffer_deadline(&clock, deadline).await });
    }
    waits
        .next()
        .await
        .verified("a non-empty collection deadline set always contains one wait future")
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;
