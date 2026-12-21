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

use std::{collections::VecDeque, future::pending, task::Poll};

use ahash::{HashSet, HashSetExt};
use error_stack::{Report, ResultExt as _};
use futures_util::{StreamExt as _, stream::FuturesUnordered};
use meticulous::OptionExt as _;
use nervix_models::{DiscardedWorkKind, RelayName, Unit};
use nervix_primitives::sync::{Arc, CancellationToken, mpsc, watch};
use thiserror::Error;

use super::{
    BranchBufferTimingResult, DomainClock, DomainForceFlushCompletion, DomainForceFlushParticipant,
    NodeQuiesceCounters, NodeQuiesceWorkGuard, RelayRecordBatch, RelayRuntimeFanIn, RelayTryRecv,
    RuntimeInputCollectPolicy, RuntimeInputCollector,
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
/// command either awaits its answer or reports work its sender already finished, so one queued
/// command keeps the task busy without letting senders run ahead of it.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a single queued command is the owner task's backpressure contract: it keeps the \
                  task busy without letting senders run ahead, and every command awaits its \
                  answer or reports work already finished"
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

#[derive(Debug)]
pub(super) enum RelayInteractionEvent<C> {
    Batch {
        relay: RelayName,
        batch: RelayRecordBatch,
    },
    Wake,
    ForceFlush(DomainForceFlushCompletion),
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
}

impl RelayInteractionInput {
    pub(super) fn immediate(relay: RelayName, receiver: RelayRuntimeFanIn) -> Self {
        Self {
            relay,
            relay_unit: None,
            receiver,
            collection_mode: RelayInputCollectionMode::Immediate,
        }
    }

    /// This input reads the audience of `unit` of its relay, beside the interaction's inputs from
    /// that relay's other units.
    pub(super) fn of_relay_unit(mut self, unit: Unit) -> Self {
        self.relay_unit = Some(unit);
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

/// The input one relay's consumer collected and has not yet handed on.
#[derive(Debug)]
struct RelayInputCollection {
    gathering: RelayInputGathering,
    quiesce_counters: Option<Arc<NodeQuiesceCounters>>,
    /// The relay batches this collection holds, released or not, each admitted to the node's
    /// quiesce count when it arrived and withdrawn when it leaves.
    pending_batches: usize,
}

#[derive(Debug)]
enum RelayInputGathering {
    /// Each relay batch runs as it arrives.
    Immediate,
    /// Boxed once when the input is bound, so an immediate input does not carry the collection's
    /// size.
    Collect(Box<RelayCollect>),
}

/// The collection of one relay's input at a reingestor or emitter. These edges of a branch's
/// subgraph keep nothing per branch: every branch of the relay collects together, under one timer
/// started by the first batch an empty collection receives and one size boundary over everything
/// it holds, and each branch's batches leave as a batch of their own when the collection releases.
#[derive(Debug)]
struct RelayCollect {
    domain_clock: DomainClock,
    /// The relay's collected batches in arrival order.
    collector: RuntimeInputCollector,
    /// Batches the collection released and the consumer has not yet taken, each branch's batches
    /// next to each other in arrival order, the branches in the order they first collected. Every
    /// batch here arrived before any batch the collector holds.
    released: VecDeque<RelayRecordBatch>,
    /// What the released batches carry, in the node's line for route and collect buffers, until
    /// each leaves.
    released_held: nervix_execution::HeldBytes,
}

impl RelayCollect {
    /// Whether the collection's timer has expired.
    fn is_due(&self) -> error_stack::Result<bool, RelayInputCollectionError> {
        let snapshot = self
            .domain_clock
            .snapshot()
            .change_context(RelayInputCollectionError::ReleaseClock)?;
        self.collector
            .is_due(&self.domain_clock, &snapshot)
            .change_context(RelayInputCollectionError::InspectDeadline)
    }

    /// Releases everything the collector holds, behind whatever was released before.
    fn release(&mut self) {
        if self.collector.is_empty() {
            return;
        }
        let batches = self.collector.take_pending();
        let mut carried = 0_u64;
        for batch in &batches {
            carried = carried
                .checked_add(batch.held_bytes())
                .assured("the batches one collection holds in memory fit in u64");
        }
        self.released_held.resize(
            self.released_held
                .bytes()
                .checked_add(carried)
                .assured("the batches one collection holds in memory fit in u64"),
        );
        // Positions sorted by key bring each branch's batches together, in their arrival order,
        // without a list of branches. The branches then leave in the order they first collected.
        let mut positions = (0..batches.len()).collect::<Vec<_>>();
        positions.sort_by(
            |left, right| match (&batches[*left].key, &batches[*right].key) {
                (Some(left), Some(right)) => left.identity_order(right),
                (left, right) => left.is_some().cmp(&right.is_some()),
            },
        );
        let mut groups = positions
            .chunk_by(|left, right| batches[*left].key == batches[*right].key)
            .collect::<Vec<_>>();
        groups.sort_unstable_by_key(|group| group[0]);
        let mut slots = batches.into_iter().map(Some).collect::<Vec<_>>();
        for group in groups {
            for position in group {
                let batch = slots[*position]
                    .take()
                    .verified("each position belongs to exactly one branch's group");
                self.released.push_back(batch);
            }
        }
    }

    /// The batches of the next released branch, in arrival order.
    fn next_released(&mut self) -> Option<Vec<RelayRecordBatch>> {
        let first = self.released.pop_front()?;
        let mut group = vec![first];
        while self
            .released
            .front()
            .is_some_and(|next| next.key == group[0].key)
        {
            let next = self
                .released
                .pop_front()
                .verified("the loop condition saw this front batch");
            group.push(next);
        }
        let mut leaving = 0_u64;
        for batch in &group {
            leaving = leaving
                .checked_add(batch.held_bytes())
                .assured("the batches one collection holds in memory fit in u64");
        }
        self.released_held.resize(
            self.released_held
                .bytes()
                .checked_sub(leaving)
                .verified("every released batch counted its bytes when the collection released it"),
        );
        Some(group)
    }

    fn merged_acks(&self) -> AckSet {
        AckSet::merged(
            self.released
                .iter()
                .map(RelayRecordBatch::merged_acks)
                .chain([self.collector.merged_acks()]),
        )
    }

    /// Every batch the collection holds, released ones first, in the order they would leave.
    fn take_every_batch(&mut self) -> Vec<RelayRecordBatch> {
        self.released_held.resize(0);
        let mut batches = std::mem::take(&mut self.released)
            .into_iter()
            .collect::<Vec<_>>();
        batches.extend(self.collector.take_pending());
        batches
    }

    fn no_ack_held(&self, reason: &str) {
        for batch in &self.released {
            batch.merged_acks().no_ack(reason.to_string());
        }
        self.collector.no_ack_pending(reason);
    }
}

impl RelayInputCollection {
    fn new(
        mode: RelayInputCollectionMode,
        quiesce_counters: Option<Arc<NodeQuiesceCounters>>,
    ) -> Self {
        let gathering = match mode {
            RelayInputCollectionMode::Immediate => RelayInputGathering::Immediate,
            RelayInputCollectionMode::Collect {
                policy,
                domain_clock,
                held,
            } => RelayInputGathering::Collect(Box::new(RelayCollect {
                domain_clock,
                collector: RuntimeInputCollector::new(policy, &held),
                released: VecDeque::new(),
                released_held: held.hold_shared(0),
            })),
        };
        Self {
            gathering,
            quiesce_counters,
            pending_batches: 0,
        }
    }

    fn push(
        &mut self,
        batch: RelayRecordBatch,
    ) -> Result<Option<RelayRecordBatch>, RelayInputCollectionFailure> {
        let collect = match &mut self.gathering {
            RelayInputGathering::Immediate => return Ok(Some(batch)),
            RelayInputGathering::Collect(collect) => collect,
        };
        let snapshot = match collect.domain_clock.snapshot() {
            Ok(snapshot) => snapshot,
            Err(error) => {
                return Err(RelayInputCollectionFailure {
                    error: error.change_context(RelayInputCollectionError::CollectClock),
                    acks: batch.merged_acks(),
                });
            }
        };
        let size_boundary_reached = collect
            .collector
            .push(batch, &collect.domain_clock, &snapshot);
        let released = if size_boundary_reached {
            collect.release();
            collect.next_released()
        } else {
            None
        };
        self.pending_batches = self
            .pending_batches
            .checked_add(1)
            .assured("the pending batches counted here are already held in memory");
        if let Some(counters) = &self.quiesce_counters {
            counters.admit(1);
        }
        let Some(group) = released else {
            return Ok(None);
        };
        self.hand_on(group).map(Some)
    }

    fn deadline(&self) -> Option<(DomainClock, BranchBufferDeadline)> {
        let RelayInputGathering::Collect(collect) = &self.gathering else {
            return None;
        };
        let deadline = collect.collector.deadline()?;
        Some((collect.domain_clock.clone(), deadline))
    }

    fn take_due(&mut self) -> Result<Option<RelayRecordBatch>, RelayInputCollectionFailure> {
        let RelayInputGathering::Collect(collect) = &mut self.gathering else {
            return Ok(None);
        };
        if collect.released.is_empty() {
            match collect.is_due() {
                Ok(true) => collect.release(),
                Ok(false) => return Ok(None),
                Err(error) => {
                    return Err(RelayInputCollectionFailure {
                        error,
                        acks: collect.merged_acks(),
                    });
                }
            }
        }
        let Some(group) = collect.next_released() else {
            return Ok(None);
        };
        self.hand_on(group).map(Some)
    }

    fn take_any(&mut self) -> Result<Option<RelayRecordBatch>, RelayInputCollectionFailure> {
        let RelayInputGathering::Collect(collect) = &mut self.gathering else {
            return Ok(None);
        };
        collect.release();
        let Some(group) = collect.next_released() else {
            return Ok(None);
        };
        self.hand_on(group).map(Some)
    }

    /// Hands on one released branch's batches as one batch.
    fn hand_on(
        &mut self,
        group: Vec<RelayRecordBatch>,
    ) -> Result<RelayRecordBatch, RelayInputCollectionFailure> {
        self.pending_batches = self
            .pending_batches
            .checked_sub(group.len())
            .verified("every batch in this collection raised the pending count when it arrived");
        if let Some(counters) = &self.quiesce_counters {
            counters.withdraw_admitted(group.len());
        }
        match RelayRecordBatch::concat_preserving(group) {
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
        match &self.gathering {
            RelayInputGathering::Immediate => AckSet::empty(),
            RelayInputGathering::Collect(collect) => collect.merged_acks(),
        }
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
        let RelayInputGathering::Collect(collect) = &mut self.gathering else {
            return;
        };
        for batch in collect.take_every_batch() {
            released.release_batch(kind, batch);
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
        if let RelayInputGathering::Collect(collect) = &self.gathering {
            collect.no_ack_held("relay interaction dropped collected input");
        }
    }
}

struct RelayInteractionSource {
    relay: RelayName,
    receiver: RelayRuntimeFanIn,
    collection: RelayInputCollection,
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
                closed: false,
            });
        }
        Ok(Self {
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
        batch: RelayRecordBatch,
    ) -> Result<Option<(RelayName, RelayRecordBatch)>, RelayInteractionFailure> {
        let relay = self.sources[source].relay.clone();
        let collected = match self.sources[source].collection.push(batch) {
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
            .filter_map(|source| source.collection.deadline())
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
        ) -> Result<Option<RelayRecordBatch>, RelayInputCollectionFailure>,
    ) -> Result<Option<(RelayName, RelayRecordBatch)>, RelayInteractionFailure> {
        let source_count = self.sources.len();
        for offset in 0..source_count {
            let index = (self.collection_cursor + offset) % source_count;
            let relay = self.sources[index].relay.clone();
            let batch = match take(&mut self.sources[index].collection) {
                Ok(batch) => batch,
                Err(failure) => return Err(failure.into_interaction_failure(&relay)),
            };
            if let Some(batch) = batch {
                self.collection_cursor = (index + 1) % source_count;
                return Ok(Some((relay, batch)));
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
    _drain_shutdown_tx: watch::Sender<bool>,
    drain_shutdown_rx: watch::Receiver<bool>,
    force_flush: Option<DomainForceFlushParticipant>,
    commands: Option<mpsc::Receiver<C>>,
    /// The task's own stop, apart from its domain's shutdown, when the task has one.
    stop: Option<CancellationToken>,
    quiesce_counters: Option<Arc<NodeQuiesceCounters>>,
    drain: Option<RelayInteractionDrain<C>>,
    suppress_shutdown: bool,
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
        let (drain_shutdown_tx, drain_shutdown_rx) = watch::channel(false);
        Ok(Self {
            inputs: RelayInteractionInputs::new(inputs, quiesce_counters.clone())?,
            shutdown_rx,
            _drain_shutdown_tx: drain_shutdown_tx,
            drain_shutdown_rx,
            force_flush,
            commands,
            stop,
            quiesce_counters,
            drain: None,
            suppress_shutdown: false,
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

    pub(super) fn shutdown_receiver(&mut self) -> &mut watch::Receiver<bool> {
        if self.suppress_shutdown {
            &mut self.drain_shutdown_rx
        } else {
            &mut self.shutdown_rx
        }
    }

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
            self.suppress_shutdown = false;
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
            if intake.releases_collections() {
                let work = self.begin_work();
                if let Some((relay, batch)) = self
                    .inputs
                    .take_collection(RelayInputCollection::take_due)?
                {
                    return Ok(self.work_with(RelayInteractionEvent::Batch { relay, batch }, work));
                }
                drop(work);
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
            self.suppress_shutdown = !matches!(&finish, DrainFinish::ForceFlush(_));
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
            let work = self.begin_work();
            if let Some((relay, batch)) = self
                .inputs
                .take_collection(RelayInputCollection::take_any)?
            {
                return Ok(self.work_with(RelayInteractionEvent::Batch { relay, batch }, work));
            }
            drop(work);
            let drain = self
                .drain
                .take()
                .verified("this path only runs while the interaction is draining");
            let event = match drain.finish {
                DrainFinish::ForceFlush(completion) => {
                    RelayInteractionEvent::ForceFlush(completion)
                }
                DrainFinish::Command(command) => RelayInteractionEvent::Command(command),
                DrainFinish::Stop(reason) => RelayInteractionEvent::Stopped(reason),
            };
            return Ok(self.work(event));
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

async fn wait_for_shutdown(shutdown: &mut watch::Receiver<bool>) {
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
mod tests {
    use std::num::NonZeroUsize;

    use arch_into::ArchInto as _;
    use meticulous::ResultExt as _;
    use nervix_connector::physical_time::PhysicalDeadlineCapability;
    use nervix_models::{
        CreateSchema, FieldName, ModelName, ParseAsType, RelayName, SchemaName, Timestamp,
    };
    use nervix_primitives::unmodeled::sync::OnceLock;

    use super::*;
    use crate::{
        runtime::{
            BranchKey, DomainClockAccessError, DomainClockLifecycle, NodeQuiesceCounters,
            RelayBroadcast, RelayRecordBatch, RelayRuntimeFanIn, RuntimeInputCollectPolicy, domain,
            force_flush::DomainForceFlush, test_domain_clock, test_domain_clock_authority,
            unpaced_domain_state,
        },
        runtime_ack::{AckOutcome, AckSet},
        runtime_schema::{CompiledSchema, RuntimeValue, compile_schema, test_runtime_row},
    };

    fn schema() -> nervix_primitives::sync::Arc<CompiledSchema> {
        static SCHEMA: OnceLock<nervix_primitives::sync::Arc<CompiledSchema>> = OnceLock::new();
        SCHEMA
            .get_or_init(|| {
                nervix_primitives::sync::Arc::new(compile_schema(&CreateSchema {
                    labels: Default::default(),
                    name: SchemaName::from(
                        &ModelName::parse("relay_interaction_test").expect("valid schema"),
                    ),
                    fields: vec![nervix_models::SchemaField {
                        name: FieldName::parse("value").expect("valid field"),
                        ty: ParseAsType::I64,
                        optional: false,
                        sensitive: false,
                    }],
                }))
            })
            .clone()
    }

    fn batch(value: i64) -> RelayRecordBatch {
        batch_with(value, None, AckSet::empty())
    }

    fn batch_with(value: i64, key: Option<BranchKey>, acks: AckSet) -> RelayRecordBatch {
        RelayRecordBatch::single(
            schema(),
            key,
            test_runtime_row([("value".to_string(), RuntimeValue::I64(value))])
                .with_ingested_at_watermarks(Timestamp::from_unix_nanos(value)),
            acks,
        )
        .expect("test batch must build")
    }

    fn alternate_batch(acks: AckSet) -> RelayRecordBatch {
        let alternate_schema = nervix_primitives::sync::Arc::new(compile_schema(&CreateSchema {
            labels: Default::default(),
            name: SchemaName::from(
                &ModelName::parse("relay_interaction_alternate").expect("valid alternate schema"),
            ),
            fields: vec![nervix_models::SchemaField {
                name: FieldName::parse("value").expect("valid field"),
                ty: ParseAsType::String,
                optional: false,
                sensitive: false,
            }],
        }));
        RelayRecordBatch::single(
            alternate_schema,
            None,
            test_runtime_row([("value".to_string(), RuntimeValue::String("two".to_string()))])
                .with_ingested_at_watermarks(Timestamp::from_unix_nanos(2)),
            acks,
        )
        .expect("alternate test batch must build")
    }

    fn branch(value: &str) -> Option<BranchKey> {
        Some(
            BranchKey::from_fields([(
                FieldName::parse("tenant").expect("valid branch field"),
                RuntimeValue::String(value.to_string()),
            )])
            .expect("branch key must build"),
        )
    }

    fn value(batch: &RelayRecordBatch) -> i64 {
        let record = batch.runtime_row(0).expect("one row");
        let Ok(Some(RuntimeValue::I64(value))) = record.value("value") else {
            panic!("test value must be I64")
        };
        value
    }

    fn source(
        name: &str,
        capacity: usize,
        policy: Option<RuntimeInputCollectPolicy>,
    ) -> (RelayInteractionInput, RelayBroadcast<RelayRecordBatch>) {
        let relay = RelayName::parse(name).expect("valid relay");
        let broadcast = RelayBroadcast::with_capacity(
            NonZeroUsize::new(capacity).expect("nonzero test capacity"),
        );
        let receiver = RelayRuntimeFanIn::new(broadcast.new_receiver());
        let input = match policy {
            Some(policy) => RelayInteractionInput::collecting(
                relay,
                receiver,
                policy,
                test_domain_clock(&domain("relay_interaction")),
                nervix_execution::HeldMemory::new().line(nervix_models::HeldMemoryHolder::Buffers),
            ),
            None => RelayInteractionInput::immediate(relay, receiver),
        };
        (input, broadcast)
    }

    fn force_flush_participant(
        counters: Option<nervix_primitives::sync::Arc<NodeQuiesceCounters>>,
    ) -> (
        nervix_primitives::sync::Arc<DomainForceFlush>,
        DomainForceFlushParticipant,
    ) {
        let coordinator = DomainForceFlush::new();
        let participant = DomainForceFlush::subscribe(&coordinator, counters);
        (coordinator, participant)
    }

    fn complete_force_flush<C>(event: RelayInteractionEvent<C>) {
        let RelayInteractionEvent::ForceFlush(completion) = event else {
            panic!("expected force-flush event")
        };
        assert!(completion.complete());
    }

    async fn event<C: RelayInteractionCommand>(
        interaction: &mut RelayInteraction<C>,
        wake: RuntimeWake,
    ) -> RelayInteractionEvent<C> {
        let (event, _work) = interaction
            .next(wake)
            .await
            .expect("interaction must advance")
            .into_parts();
        event
    }

    fn wake_in(timeout: std::time::Duration) -> RuntimeWake {
        RuntimeWake::never().with_physical(
            PhysicalDeadlineCapability::operational()
                .after(timeout)
                .assured("a fixture timeout fits the monotonic clock range"),
        )
    }

    fn wake_now() -> RuntimeWake {
        wake_in(std::time::Duration::ZERO)
    }

    #[nervix_primitives::test]
    async fn consumes_every_batch_that_is_already_ready() {
        let (input, broadcast) = source("events", 3, None);
        for value in 1..=3 {
            nervix_primitives::task::consume_budget().await;
            broadcast
                .broadcast(batch(value))
                .await
                .expect("batch must queue");
        }
        let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
        let mut interaction = RelayInteraction::new(vec![input], shutdown_rx, None, None)
            .expect("interaction must build");

        for expected in 1..=3 {
            nervix_primitives::task::consume_budget().await;
            let RelayInteractionEvent::Batch { batch, .. } =
                event(&mut interaction, RuntimeWake::never()).await
            else {
                panic!("ready batch {expected} was not consumed")
            };
            assert_eq!(value(&batch), expected);
        }
    }

    #[nervix_primitives::test]
    async fn multiple_sources_remain_independent_and_make_progress() {
        let (left, left_broadcast) = source("left", 2, None);
        let (right, right_broadcast) = source("right", 2, None);
        left_broadcast
            .broadcast(batch(1))
            .await
            .expect("left must queue");
        right_broadcast
            .broadcast(batch(2))
            .await
            .expect("right must queue");
        let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
        let mut interaction = RelayInteraction::new(vec![left, right], shutdown_rx, None, None)
            .expect("interaction must build");

        let mut observed = Vec::new();
        for _ in 0..2 {
            nervix_primitives::task::consume_budget().await;
            let RelayInteractionEvent::Batch { relay, batch } =
                event(&mut interaction, RuntimeWake::never()).await
            else {
                panic!("both sources must produce")
            };
            observed.push((relay.as_str().to_string(), value(&batch)));
        }
        observed.sort();
        assert_eq!(
            observed,
            [("left".to_string(), 1), ("right".to_string(), 2)]
        );
    }

    #[nervix_primitives::test]
    async fn wake_precedes_ready_input_and_the_next_call_consumes_it() {
        let (input, broadcast) = source("events", 2, None);
        broadcast
            .broadcast(batch(1))
            .await
            .expect("first batch must queue");
        broadcast
            .broadcast(batch(2))
            .await
            .expect("second batch must queue");
        let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
        let mut interaction = RelayInteraction::new(vec![input], shutdown_rx, None, None)
            .expect("interaction must build");

        assert!(matches!(
            event(&mut interaction, wake_now()).await,
            RelayInteractionEvent::Wake
        ));
        for expected in [1, 2] {
            nervix_primitives::task::consume_budget().await;
            let RelayInteractionEvent::Batch { batch, .. } =
                event(&mut interaction, RuntimeWake::never()).await
            else {
                panic!("ready batch {expected} must follow the serviced wake")
            };
            assert_eq!(value(&batch), expected);
        }
    }

    #[nervix_primitives::test]
    async fn round_robin_mux_services_eight_ready_sources() {
        let mut inputs = Vec::new();
        let mut broadcasts = Vec::new();
        for index in 0..8 {
            nervix_primitives::task::consume_budget().await;
            let (input, broadcast) = source(&format!("source_{index}"), 1, None);
            broadcast
                .broadcast(batch(index))
                .await
                .expect("source batch must queue");
            inputs.push(input);
            broadcasts.push(broadcast);
        }
        let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
        let mut interaction =
            RelayInteraction::new(inputs, shutdown_rx, None, None).expect("interaction must build");

        let mut observed = Vec::new();
        for _ in 0..8 {
            nervix_primitives::task::consume_budget().await;
            let RelayInteractionEvent::Batch { relay, batch } =
                event(&mut interaction, RuntimeWake::never()).await
            else {
                panic!("every ready source must make progress")
            };
            observed.push((relay.as_str().to_string(), value(&batch)));
        }
        assert_eq!(
            observed,
            (0..8)
                .map(|index| (format!("source_{index}"), index))
                .collect::<Vec<_>>()
        );
        drop(broadcasts);
    }

    #[nervix_primitives::test]
    async fn independent_sources_preserve_each_queue_without_a_global_order() {
        let (source_a, sender_a) = source("source_a", 2, None);
        let (source_b, sender_b) = source("source_b", 2, None);
        let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
        let mut interaction =
            RelayInteraction::new(vec![source_a, source_b], shutdown_rx, None, None)
                .assured("both source queues are distinct and the input list is non-empty");

        // The emitter has consumed A3 before the next source's requests are admitted.
        sender_a
            .broadcast(batch(3))
            .await
            .assured("the interaction retains A's receiver and its queue has room");
        let RelayInteractionEvent::Batch {
            relay,
            batch: first,
        } = event(&mut interaction, RuntimeWake::never()).await
        else {
            panic!("A3 is the only ready carrier");
        };
        assert_eq!(relay.as_str(), "source_a");
        assert_eq!(value(&first), 3);

        // Admission completes B5, B6, A4, A7 in that order while the emitter is not polled.
        // Each queue preserves its own order; receiving still services both ready sources.
        for next in [5, 6] {
            nervix_primitives::task::consume_budget().await;
            sender_b
                .broadcast(batch(next))
                .await
                .assured("the interaction retains B's receiver and both carriers fit its queue");
        }
        for next in [4, 7] {
            nervix_primitives::task::consume_budget().await;
            sender_a
                .broadcast(batch(next))
                .await
                .assured("the interaction retains A's receiver and both carriers fit its queue");
        }
        let mut received = Vec::new();
        for _ in 0..4 {
            nervix_primitives::task::consume_budget().await;
            let RelayInteractionEvent::Batch { relay, batch } =
                event(&mut interaction, RuntimeWake::never()).await
            else {
                panic!("all four admitted carriers must arrive");
            };
            received.push((relay.as_str().to_string(), value(&batch)));
        }
        assert_eq!(
            received,
            [
                ("source_b".to_string(), 5),
                ("source_a".to_string(), 4),
                ("source_b".to_string(), 6),
                ("source_a".to_string(), 7),
            ]
        );
    }

    #[nervix_primitives::test]
    async fn ready_hot_source_cannot_starve_another_source() {
        let (hot, hot_broadcast) = source("hot", 3, None);
        let (other, other_broadcast) = source("other", 1, None);
        for value in 1..=3 {
            nervix_primitives::task::consume_budget().await;
            hot_broadcast
                .broadcast(batch(value))
                .await
                .expect("hot-source batch must queue");
        }
        other_broadcast
            .broadcast(batch(10))
            .await
            .expect("other-source batch must queue");
        let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
        let mut interaction = RelayInteraction::new(vec![hot, other], shutdown_rx, None, None)
            .expect("interaction must build");

        let mut observed = Vec::new();
        for _ in 0..4 {
            nervix_primitives::task::consume_budget().await;
            let RelayInteractionEvent::Batch { relay, batch } =
                event(&mut interaction, RuntimeWake::never()).await
            else {
                panic!("all ready batches must make progress")
            };
            observed.push((relay.as_str().to_string(), value(&batch)));
        }
        assert_eq!(
            observed,
            [
                ("hot".to_string(), 1),
                ("other".to_string(), 10),
                ("hot".to_string(), 2),
                ("hot".to_string(), 3),
            ]
        );
    }

    #[nervix_primitives::test]
    async fn output_wake_wins_without_discarding_a_due_collection() {
        let policy = RuntimeInputCollectPolicy {
            interval: std::time::Duration::from_millis(1),
            max_batch_size: None,
        };
        let (input, _broadcast) = source("events", 1, Some(policy));
        let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
        let mut interaction = RelayInteraction::new(vec![input], shutdown_rx, None, None)
            .expect("interaction must build");

        {
            let receive = interaction.next(RuntimeWake::never());
            tokio::pin!(receive);
            assert!(futures_util::poll!(&mut receive).is_pending());
        }
        // Observe the empty input before arming a collection. Stage the accepted batch through
        // its production owner, then establish that its domain-owned deadline is ready.
        let accepted = interaction
            .inputs
            .accept(0, batch(1))
            .assured("the fixture owns a live unpaced clock and a valid batch");
        assert!(accepted.is_none(), "the batch must remain collected");
        let deadlines = interaction.inputs.collection_deadlines();
        let [(clock, deadline)] = deadlines.as_slice() else {
            panic!("one collected unparametrized batch must have one collection deadline");
        };
        wait_for_branch_buffer_deadline(clock, deadline.clone())
            .await
            .assured("the fixture keeps its domain clock installed throughout the wait");

        assert!(matches!(
            event(&mut interaction, wake_now()).await,
            RelayInteractionEvent::Wake
        ));
        let RelayInteractionEvent::Batch { batch, .. } =
            event(&mut interaction, RuntimeWake::never()).await
        else {
            panic!("due collection must remain available after the wake")
        };
        assert_eq!(value(&batch), 1);
    }

    #[nervix_primitives::test]
    async fn paused_input_preserves_ready_relay_backpressure_until_resumed() {
        let (input, sender) = source("orders", 2, None);
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let mut interaction = RelayInteraction::new(vec![input], shutdown_rx, None, None)
            .expect("interaction must build");
        sender
            .broadcast(batch(1))
            .await
            .expect("batch must become ready");

        let (wake, _work) = interaction
            .next_with_input(wake_now(), false)
            .await
            .expect("wake must remain observable while input is paused")
            .into_parts();
        assert!(matches!(wake, RelayInteractionEvent::Wake));
        assert_eq!(interaction.inputs.sources[0].receiver.pending_len(), 1);

        let RelayInteractionEvent::Batch { batch, .. } =
            event(&mut interaction, RuntimeWake::never()).await
        else {
            panic!("resuming input must deliver the ready batch")
        };
        assert_eq!(value(&batch), 1);
    }

    #[nervix_primitives::test]
    async fn force_flush_respects_a_normal_input_pause() {
        let (input, sender) = source("orders", 2, None);
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let (coordinator, participant) = force_flush_participant(None);
        let mut interaction =
            RelayInteraction::new(vec![input], shutdown_rx, Some(participant), None)
                .expect("interaction must build");
        sender
            .broadcast(batch(1))
            .await
            .expect("batch must become ready");
        coordinator.request();

        let (work, _guard) = interaction
            .next_with_input(RuntimeWake::never(), false)
            .await
            .expect("force flush must remain observable")
            .into_parts();
        complete_force_flush(work);
        assert_eq!(interaction.inputs.sources[0].receiver.pending_len(), 1);

        let RelayInteractionEvent::Batch { batch, .. } =
            event(&mut interaction, RuntimeWake::never()).await
        else {
            panic!("resuming input must deliver the batch retained across force flush")
        };
        assert_eq!(value(&batch), 1);
    }

    #[nervix_primitives::test]
    async fn collection_deadline_releases_every_row_for_its_branch() {
        let policy = RuntimeInputCollectPolicy {
            interval: std::time::Duration::from_millis(50),
            max_batch_size: None,
        };
        let (input, broadcast) = source("events", 2, Some(policy));
        broadcast
            .broadcast(batch(1))
            .await
            .expect("first batch must queue");
        broadcast
            .broadcast(batch(2))
            .await
            .expect("second batch must queue");
        let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
        let counters = nervix_primitives::sync::Arc::new(NodeQuiesceCounters::default());
        let mut interaction =
            RelayInteraction::new(vec![input], shutdown_rx, None, Some(counters.clone()))
                .expect("interaction must build");

        let mut ready = interaction.inputs.pending_snapshot();
        for expected in [1, 2] {
            let ReadyInput::Batch(source, batch, work) =
                interaction.inputs.try_recv_snapshot(&mut ready)
            else {
                panic!("queued batch {expected} must be ready")
            };
            assert!(
                interaction
                    .inputs
                    .accept(source, batch)
                    .expect("queued batch must enter its collection")
                    .is_none(),
                "neither queued batch reaches a size boundary"
            );
            drop(work);
        }
        assert!(matches!(
            interaction.inputs.try_recv_snapshot(&mut ready),
            ReadyInput::Exhausted
        ));
        assert_eq!(counters.outstanding_work(), 2);

        let RelayInteractionEvent::Batch { batch, .. } =
            event(&mut interaction, RuntimeWake::never()).await
        else {
            panic!("collection timer must release input")
        };
        assert_eq!(batch.message_count(), 2);
    }

    #[nervix_primitives::test]
    async fn collection_size_boundary_releases_without_waiting_for_timer() {
        let policy = RuntimeInputCollectPolicy {
            interval: std::time::Duration::from_secs(60),
            max_batch_size: Some(0),
        };
        let (input, broadcast) = source("events", 2, Some(policy));
        broadcast
            .broadcast(batch(1))
            .await
            .expect("first batch must queue");
        broadcast
            .broadcast(batch(2))
            .await
            .expect("second batch must queue");
        let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
        let mut interaction = RelayInteraction::new(vec![input], shutdown_rx, None, None)
            .expect("interaction must build");

        for expected in [1, 2] {
            nervix_primitives::task::consume_budget().await;
            let RelayInteractionEvent::Batch { batch, .. } =
                event(&mut interaction, RuntimeWake::never()).await
            else {
                panic!("size boundary must release batch {expected}")
            };
            assert_eq!(value(&batch), expected);
        }
    }

    #[nervix_primitives::test]
    async fn force_flush_latches_and_drains_every_source_before_firing() {
        let policy = RuntimeInputCollectPolicy {
            interval: std::time::Duration::from_secs(60),
            max_batch_size: None,
        };
        let (left, left_broadcast) = source("left", 2, Some(policy));
        let (right, right_broadcast) = source("right", 2, Some(policy));
        for value in [1, 2] {
            nervix_primitives::task::consume_budget().await;
            left_broadcast
                .broadcast(batch(value))
                .await
                .expect("left must queue");
        }
        right_broadcast
            .broadcast(batch(3))
            .await
            .expect("right must queue");
        let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
        let (force_flush, force_participant) = force_flush_participant(None);
        let mut interaction = RelayInteraction::new(
            vec![left, right],
            shutdown_rx,
            Some(force_participant),
            None,
        )
        .expect("interaction must build");
        force_flush.request();

        let mut rows = Vec::new();
        loop {
            nervix_primitives::task::consume_budget().await;
            match event(&mut interaction, RuntimeWake::never()).await {
                RelayInteractionEvent::Batch { batch, .. } => {
                    for row in 0..batch.message_count().arch_into() {
                        let record = batch.runtime_row(row).expect("row must exist");
                        let Ok(Some(RuntimeValue::I64(value))) = record.value("value") else {
                            panic!("row value must be I64")
                        };
                        rows.push(value);
                    }
                }
                RelayInteractionEvent::ForceFlush(completion) => {
                    assert!(completion.complete());
                    break;
                }
                other => panic!("unexpected event while force flushing: {other:?}"),
            }
        }
        rows.sort_unstable();
        assert_eq!(rows, [1, 2, 3]);
    }

    #[nervix_primitives::test]
    async fn force_flush_preserves_source_and_branch_collection_boundaries() {
        let policy = RuntimeInputCollectPolicy {
            interval: std::time::Duration::from_secs(60),
            max_batch_size: None,
        };
        let (input, broadcast) = source("events", 4, Some(policy));
        for (value, tenant) in [(1, "alpha"), (2, "beta"), (3, "alpha"), (4, "beta")] {
            nervix_primitives::task::consume_budget().await;
            broadcast
                .broadcast(batch_with(value, branch(tenant), AckSet::empty()))
                .await
                .expect("parametrized batch must queue");
        }
        let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
        let (force_flush, force_participant) = force_flush_participant(None);
        let mut interaction =
            RelayInteraction::new(vec![input], shutdown_rx, Some(force_participant), None)
                .expect("interaction must build");
        force_flush.request();

        let mut groups = Vec::new();
        loop {
            nervix_primitives::task::consume_budget().await;
            match event(&mut interaction, RuntimeWake::never()).await {
                RelayInteractionEvent::Batch { relay, batch } => {
                    let Some(key) = batch.key.as_ref() else {
                        panic!("collected branch must be retained");
                    };
                    let Some(value) = key.field_value("tenant") else {
                        panic!("collected branch must retain its tenant");
                    };
                    let RuntimeValue::String(tenant) = value else {
                        panic!("collected tenant branch value must be STRING");
                    };
                    let tenant = tenant.clone();
                    groups.push((relay.as_str().to_string(), tenant, batch.message_count()));
                }
                RelayInteractionEvent::ForceFlush(completion) => {
                    assert!(completion.complete());
                    break;
                }
                other => panic!("unexpected event while draining branches: {other:?}"),
            }
        }
        groups.sort();
        assert_eq!(
            groups,
            [
                ("events".to_string(), "alpha".to_string(), 2),
                ("events".to_string(), "beta".to_string(), 2),
            ]
        );
    }

    #[nervix_primitives::test]
    async fn force_flush_uses_a_finite_ready_snapshot() {
        let (input, broadcast) = source("events", 2, None);
        broadcast
            .broadcast(batch(1))
            .await
            .expect("pre-cut batch must queue");
        let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
        let (force_flush, force_participant) = force_flush_participant(None);
        let mut interaction =
            RelayInteraction::new(vec![input], shutdown_rx, Some(force_participant), None)
                .expect("interaction must build");
        force_flush.request();

        let RelayInteractionEvent::Batch {
            batch: pre_cut_batch,
            ..
        } = event(&mut interaction, RuntimeWake::never()).await
        else {
            panic!("pre-cut batch must drain")
        };
        assert_eq!(value(&pre_cut_batch), 1);
        broadcast
            .broadcast(batch(2))
            .await
            .expect("post-cut batch must queue");
        complete_force_flush(event(&mut interaction, RuntimeWake::never()).await);
        let RelayInteractionEvent::Batch { batch, .. } =
            event(&mut interaction, RuntimeWake::never()).await
        else {
            panic!("post-cut batch must remain for normal processing")
        };
        assert_eq!(value(&batch), 2);
    }

    #[nervix_primitives::test]
    async fn force_flush_drain_remains_interruptible_by_later_shutdown() {
        let (input, broadcast) = source("events", 1, None);
        broadcast
            .broadcast(batch(1))
            .await
            .expect("pre-cut batch must queue");
        let (shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
        let (force_flush, force_participant) = force_flush_participant(None);
        let mut interaction =
            RelayInteraction::new(vec![input], shutdown_rx, Some(force_participant), None)
                .expect("interaction must build");
        force_flush.request();

        assert!(matches!(
            event(&mut interaction, RuntimeWake::never()).await,
            RelayInteractionEvent::Batch { .. }
        ));
        assert!(interaction.is_draining());
        assert!(!interaction.is_terminal_drain());
        shutdown_tx.send(true).expect("shutdown must send");
        nervix_primitives::time::timeout(
            std::time::Duration::from_millis(100),
            interaction.shutdown_receiver().changed(),
        )
        .await
        .expect("shutdown must interrupt work inside a force-flush drain")
        .expect("shutdown sender must remain open");

        complete_force_flush(event(&mut interaction, RuntimeWake::never()).await);
        assert!(matches!(
            event(&mut interaction, RuntimeWake::never()).await,
            RelayInteractionEvent::Stopped(RelayInteractionStop::Shutdown)
        ));
    }

    #[nervix_primitives::test]
    async fn shutdown_drains_queued_and_collected_batches_before_stopping() {
        let policy = RuntimeInputCollectPolicy {
            interval: std::time::Duration::from_secs(60),
            max_batch_size: None,
        };
        let (input, broadcast) = source("events", 3, Some(policy));
        for value in 1..=3 {
            nervix_primitives::task::consume_budget().await;
            broadcast
                .broadcast(batch(value))
                .await
                .expect("batch must queue");
        }
        let (shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
        let mut interaction = RelayInteraction::new(vec![input], shutdown_rx, None, None)
            .expect("interaction must build");
        shutdown_tx.send(true).expect("shutdown must send");

        let RelayInteractionEvent::Batch { batch, .. } =
            event(&mut interaction, RuntimeWake::never()).await
        else {
            panic!("shutdown must drain accepted input")
        };
        assert_eq!(batch.message_count(), 3);
        assert!(matches!(
            event(&mut interaction, RuntimeWake::never()).await,
            RelayInteractionEvent::Stopped(RelayInteractionStop::Shutdown)
        ));
    }

    #[nervix_primitives::test]
    async fn closed_shutdown_channel_drains_then_stops() {
        let (input, broadcast) = source("events", 1, None);
        broadcast
            .broadcast(batch(1))
            .await
            .expect("batch must queue");
        let (shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
        drop(shutdown_tx);
        let mut interaction = RelayInteraction::new(vec![input], shutdown_rx, None, None)
            .expect("interaction must build");

        let first = nervix_primitives::time::timeout(
            std::time::Duration::from_millis(100),
            interaction.next(RuntimeWake::never()),
        )
        .await
        .expect("closed shutdown channel must not spin")
        .expect("queued batch must drain")
        .into_parts()
        .0;
        assert!(matches!(first, RelayInteractionEvent::Batch { .. }));
        assert!(
            !*interaction.shutdown_receiver().borrow(),
            "work accepted by the finite drain must not inherit cancellation"
        );
        assert!(matches!(
            event(&mut interaction, RuntimeWake::never()).await,
            RelayInteractionEvent::Stopped(RelayInteractionStop::Shutdown)
        ));
        assert!(
            !*interaction.shutdown_receiver().borrow(),
            "the node's final flush is part of the graceful drain"
        );
    }

    #[nervix_primitives::test]
    async fn one_closed_source_does_not_stop_other_sources() {
        let (left, left_broadcast) = source("left", 1, None);
        let (right, right_broadcast) = source("right", 1, None);
        drop(left_broadcast);
        right_broadcast
            .broadcast(batch(9))
            .await
            .expect("open source must queue");
        let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
        let mut interaction = RelayInteraction::new(vec![left, right], shutdown_rx, None, None)
            .expect("interaction must build");

        let RelayInteractionEvent::Batch { relay, batch } =
            event(&mut interaction, RuntimeWake::never()).await
        else {
            panic!("open source must continue after its sibling closes")
        };
        assert_eq!(relay.as_str(), "right");
        assert_eq!(value(&batch), 9);
        drop(right_broadcast);
        assert!(matches!(
            event(&mut interaction, RuntimeWake::never()).await,
            RelayInteractionEvent::Stopped(RelayInteractionStop::InputsClosed)
        ));
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum TestCommand {
        Inspect,
        Stop,
    }

    impl RelayInteractionCommand for TestCommand {
        fn drain_inputs_before_handling(&self) -> bool {
            matches!(self, Self::Stop)
        }

        fn cancels_external_waits_while_draining(&self) -> bool {
            matches!(self, Self::Stop)
        }
    }

    #[derive(Debug)]
    struct DefaultCommand;

    impl RelayInteractionCommand for DefaultCommand {}

    #[test]
    fn commands_are_immediate_by_default() {
        assert!(!DefaultCommand.drain_inputs_before_handling());
        assert!(!DefaultCommand.cancels_external_waits_while_draining());
    }

    #[test]
    fn finite_snapshot_handles_empty_and_closed_receivers() {
        let (input, broadcast) = source("events", 1, None);
        let mut inputs =
            RelayInteractionInputs::new(vec![input], None).expect("interaction inputs must build");

        let mut remaining = vec![1];
        assert!(matches!(
            inputs.try_recv_snapshot(&mut remaining),
            ReadyInput::Exhausted
        ));
        assert_eq!(remaining, vec![0]);
        assert!(!inputs.sources[0].closed);

        drop(broadcast);
        let mut remaining = vec![1];
        assert!(matches!(
            inputs.try_recv_snapshot(&mut remaining),
            ReadyInput::Exhausted
        ));
        assert_eq!(remaining, vec![0]);
        assert!(inputs.sources[0].closed);
    }

    #[nervix_primitives::test]
    async fn first_terminal_drain_reason_is_latched() {
        let (input, _broadcast) = source("events", 1, None);
        let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
        let mut interaction = RelayInteraction::new(vec![input], shutdown_rx, None, None)
            .expect("interaction must build");

        interaction.begin_drain(DrainFinish::Stop(RelayInteractionStop::Shutdown), true);
        interaction.begin_drain(DrainFinish::Stop(RelayInteractionStop::InputsClosed), true);

        assert!(matches!(
            event(&mut interaction, RuntimeWake::never()).await,
            RelayInteractionEvent::Stopped(RelayInteractionStop::Shutdown)
        ));
    }

    #[nervix_primitives::test]
    async fn graceful_command_drains_but_regular_command_is_immediate() {
        let (input, broadcast) = source("events", 1, None);
        broadcast
            .broadcast(batch(1))
            .await
            .expect("batch must queue");
        let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
        let (command_tx, command_rx) = nervix_primitives::sync::mpsc::channel(2);
        let mut interaction =
            RelayInteraction::with_commands(vec![input], shutdown_rx, None, None, command_rx)
                .expect("interaction must build");
        command_tx
            .send(TestCommand::Inspect)
            .await
            .expect("inspect must send");

        assert!(matches!(
            event(&mut interaction, RuntimeWake::never()).await,
            RelayInteractionEvent::Command(TestCommand::Inspect)
        ));
        command_tx
            .send(TestCommand::Stop)
            .await
            .expect("stop must send");
        assert!(matches!(
            event(&mut interaction, RuntimeWake::never()).await,
            RelayInteractionEvent::Batch { .. }
        ));
        assert!(interaction.is_draining());
        assert!(interaction.is_terminal_drain());
        assert!(matches!(
            event(&mut interaction, RuntimeWake::never()).await,
            RelayInteractionEvent::Command(TestCommand::Stop)
        ));
        assert!(!interaction.is_draining());
        assert!(interaction.is_terminal_drain());
    }

    #[nervix_primitives::test]
    async fn command_arriving_while_waiting_uses_the_same_drain_contract() {
        let (input, broadcast) = source("events", 1, None);
        let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
        let (command_tx, command_rx) = nervix_primitives::sync::mpsc::channel(2);
        let mut interaction =
            RelayInteraction::with_commands(vec![input], shutdown_rx, None, None, command_rx)
                .expect("interaction must build");

        {
            let waiting = interaction.next(RuntimeWake::never());
            tokio::pin!(waiting);
            assert!(futures_util::poll!(&mut waiting).is_pending());
            command_tx
                .send(TestCommand::Inspect)
                .await
                .expect("inspect must send");
            let (event, _work) = waiting
                .await
                .expect("command must wake interaction")
                .into_parts();
            assert!(matches!(
                event,
                RelayInteractionEvent::Command(TestCommand::Inspect)
            ));
        }

        let (received, _work) = {
            let waiting = interaction.next(RuntimeWake::never());
            tokio::pin!(waiting);
            assert!(futures_util::poll!(&mut waiting).is_pending());
            broadcast
                .broadcast(batch(1))
                .await
                .expect("pre-command batch must queue");
            command_tx
                .send(TestCommand::Stop)
                .await
                .expect("stop must send");
            waiting
                .await
                .expect("stop must wake interaction")
                .into_parts()
        };
        assert!(matches!(received, RelayInteractionEvent::Batch { .. }));
        assert!(matches!(
            event(&mut interaction, RuntimeWake::never()).await,
            RelayInteractionEvent::Command(TestCommand::Stop)
        ));
    }

    #[nervix_primitives::test]
    async fn a_deferred_command_keeps_its_cut_across_a_maintenance_wake() {
        let (input, broadcast) = source("events", 2, None);
        let (_shutdown, shutdown_rx) = watch::channel(false);
        let (commands, command_rx) = mpsc::channel(1);
        let mut interaction =
            RelayInteraction::with_commands(vec![input], shutdown_rx, None, None, command_rx)
                .expect("interaction must build");
        broadcast
            .broadcast(batch(1))
            .await
            .expect("first batch queues");
        commands
            .send(TestCommand::Stop)
            .await
            .expect("the command queues");

        let (woke, _) = interaction
            .next_with_command_drain(wake_now(), false, |_| RelayCommandDrain::Deferred)
            .await
            .expect("maintenance can wake while the input waits")
            .into_parts();
        assert!(matches!(woke, RelayInteractionEvent::Wake));
        broadcast
            .broadcast(batch(2))
            .await
            .expect("second batch queues");

        let RelayInteractionEvent::Batch { batch, .. } =
            event(&mut interaction, RuntimeWake::never()).await
        else {
            panic!("the original cut can now deliver its batch");
        };
        assert_eq!(value(&batch), 1);
        assert!(matches!(
            event(&mut interaction, RuntimeWake::never()).await,
            RelayInteractionEvent::Command(TestCommand::Stop)
        ));
        let RelayInteractionEvent::Batch { batch, .. } =
            event(&mut interaction, RuntimeWake::never()).await
        else {
            panic!("the later input stayed in its relay outside the command's cut");
        };
        assert_eq!(value(&batch), 2);
    }

    #[nervix_primitives::test]
    async fn shutdown_interrupts_a_deferred_command_and_drains_input() {
        let (input, broadcast) = source("events", 1, None);
        let (shutdown, shutdown_rx) = watch::channel(false);
        let (commands, command_rx) = mpsc::channel(1);
        let mut interaction =
            RelayInteraction::with_commands(vec![input], shutdown_rx, None, None, command_rx)
                .expect("interaction must build");
        broadcast
            .broadcast(batch(1))
            .await
            .expect("the batch queues");
        commands
            .send(TestCommand::Stop)
            .await
            .expect("the command queues");

        let (received, _) = {
            let waiting = interaction.next_with_command_drain(RuntimeWake::never(), false, |_| {
                RelayCommandDrain::Deferred
            });
            tokio::pin!(waiting);
            assert!(futures_util::poll!(&mut waiting).is_pending());
            shutdown
                .send(true)
                .expect("shutdown changes while the cut waits");
            waiting
                .await
                .expect("shutdown wakes the drain")
                .into_parts()
        };
        assert!(matches!(received, RelayInteractionEvent::Batch { .. }));
        assert!(matches!(
            event(&mut interaction, RuntimeWake::never()).await,
            RelayInteractionEvent::Stopped(RelayInteractionStop::Shutdown)
        ));
    }

    #[nervix_primitives::test]
    async fn shutdown_arriving_while_waiting_drains_ready_input() {
        let (input, broadcast) = source("events", 1, None);
        let (shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
        let mut interaction = RelayInteraction::new(vec![input], shutdown_rx, None, None)
            .expect("interaction must build");
        assert!(!*interaction.shutdown_receiver().borrow());
        let (received, _work) = {
            let waiting = interaction.next(RuntimeWake::never());
            tokio::pin!(waiting);
            assert!(futures_util::poll!(&mut waiting).is_pending());
            broadcast
                .broadcast(batch(1))
                .await
                .expect("pre-shutdown batch must queue");
            shutdown_tx.send(true).expect("shutdown must send");
            waiting
                .await
                .expect("shutdown must wake interaction")
                .into_parts()
        };
        assert!(matches!(received, RelayInteractionEvent::Batch { .. }));
        assert!(matches!(
            event(&mut interaction, RuntimeWake::never()).await,
            RelayInteractionEvent::Stopped(RelayInteractionStop::Shutdown)
        ));
    }

    #[nervix_primitives::test]
    async fn force_flush_arriving_while_waiting_drains_ready_input() {
        let (input, broadcast) = source("events", 1, None);
        let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
        let (force_flush, force_participant) = force_flush_participant(None);
        let mut interaction =
            RelayInteraction::new(vec![input], shutdown_rx, Some(force_participant), None)
                .expect("interaction must build");
        let (received, _work) = {
            let waiting = interaction.next(RuntimeWake::never());
            tokio::pin!(waiting);
            assert!(futures_util::poll!(&mut waiting).is_pending());
            broadcast
                .broadcast(batch(1))
                .await
                .expect("pre-flush batch must queue");
            force_flush.request();
            waiting
                .await
                .expect("force flush must wake interaction")
                .into_parts()
        };
        assert!(matches!(received, RelayInteractionEvent::Batch { .. }));
        complete_force_flush(event(&mut interaction, RuntimeWake::never()).await);
    }

    #[nervix_primitives::test]
    async fn future_wake_deadline_interrupts_an_idle_input_wait() {
        let (input, _broadcast) = source("events", 1, None);
        let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
        let mut interaction = RelayInteraction::new(vec![input], shutdown_rx, None, None)
            .expect("interaction must build");

        assert!(matches!(
            event(
                &mut interaction,
                wake_in(std::time::Duration::from_millis(1))
            )
            .await,
            RelayInteractionEvent::Wake
        ));
    }

    #[nervix_primitives::test]
    async fn closed_command_channel_drains_then_stops() {
        let (input, broadcast) = source("events", 1, None);
        let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
        let (command_tx, command_rx) = nervix_primitives::sync::mpsc::channel::<TestCommand>(1);
        let mut interaction =
            RelayInteraction::with_commands(vec![input], shutdown_rx, None, None, command_rx)
                .expect("interaction must build");

        let (received, _work) = {
            let waiting = interaction.next(RuntimeWake::never());
            tokio::pin!(waiting);
            assert!(futures_util::poll!(&mut waiting).is_pending());
            broadcast
                .broadcast(batch(1))
                .await
                .expect("batch must queue");
            drop(command_tx);
            waiting
                .await
                .expect("command closure must wake interaction")
                .into_parts()
        };
        assert!(matches!(received, RelayInteractionEvent::Batch { .. }));
        assert!(matches!(
            event(&mut interaction, RuntimeWake::never()).await,
            RelayInteractionEvent::Stopped(RelayInteractionStop::CommandsClosed)
        ));
    }

    #[nervix_primitives::test]
    async fn command_channel_closed_before_poll_stops_after_the_ready_cut() {
        let (input, broadcast) = source("events", 1, None);
        broadcast
            .broadcast(batch(1))
            .await
            .expect("batch must queue");
        let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
        let (command_tx, command_rx) = nervix_primitives::sync::mpsc::channel::<TestCommand>(1);
        drop(command_tx);
        let mut interaction =
            RelayInteraction::with_commands(vec![input], shutdown_rx, None, None, command_rx)
                .expect("interaction must build");

        assert!(matches!(
            event(&mut interaction, RuntimeWake::never()).await,
            RelayInteractionEvent::Batch { .. }
        ));
        assert!(matches!(
            event(&mut interaction, RuntimeWake::never()).await,
            RelayInteractionEvent::Stopped(RelayInteractionStop::CommandsClosed)
        ));
    }

    #[nervix_primitives::test]
    async fn closed_force_flush_channel_stops_after_draining() {
        let (input, broadcast) = source("events", 1, None);
        let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
        let (force_flush, force_participant) = force_flush_participant(None);
        let mut interaction =
            RelayInteraction::new(vec![input], shutdown_rx, Some(force_participant), None)
                .expect("interaction must build");

        let (received, _work) = {
            let waiting = interaction.next(RuntimeWake::never());
            tokio::pin!(waiting);
            assert!(futures_util::poll!(&mut waiting).is_pending());
            broadcast
                .broadcast(batch(1))
                .await
                .expect("batch must queue");
            force_flush.close();
            waiting
                .await
                .expect("force channel closure must wake interaction")
                .into_parts()
        };
        assert!(matches!(received, RelayInteractionEvent::Batch { .. }));
        assert!(matches!(
            event(&mut interaction, RuntimeWake::never()).await,
            RelayInteractionEvent::Stopped(RelayInteractionStop::ForceFlushClosed)
        ));
    }

    #[nervix_primitives::test]
    async fn force_flush_closed_before_poll_stops_after_the_ready_cut() {
        let (input, broadcast) = source("events", 1, None);
        broadcast
            .broadcast(batch(1))
            .await
            .expect("batch must queue");
        let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
        let (force_flush, force_participant) = force_flush_participant(None);
        force_flush.close();
        let mut interaction =
            RelayInteraction::new(vec![input], shutdown_rx, Some(force_participant), None)
                .expect("interaction must build");

        assert!(matches!(
            event(&mut interaction, RuntimeWake::never()).await,
            RelayInteractionEvent::Batch { .. }
        ));
        assert!(matches!(
            event(&mut interaction, RuntimeWake::never()).await,
            RelayInteractionEvent::Stopped(RelayInteractionStop::ForceFlushClosed)
        ));
    }

    #[nervix_primitives::test]
    async fn quiesce_counts_collected_and_in_flight_work() {
        let policy = RuntimeInputCollectPolicy {
            interval: std::time::Duration::from_secs(60),
            max_batch_size: None,
        };
        let (input, broadcast) = source("events", 1, Some(policy));
        broadcast
            .broadcast(batch(1))
            .await
            .expect("batch must queue");
        let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
        let counters = nervix_primitives::sync::Arc::new(NodeQuiesceCounters::default());
        let (force_flush, force_participant) = force_flush_participant(Some(counters.clone()));
        let mut interaction = RelayInteraction::new(
            vec![input],
            shutdown_rx,
            Some(force_participant),
            Some(counters.clone()),
        )
        .expect("interaction must build");

        {
            let pending = interaction.next(RuntimeWake::never());
            tokio::pin!(pending);
            assert!(futures_util::poll!(&mut pending).is_pending());
        }
        assert_eq!(counters.outstanding_work(), 1);
        force_flush.request();
        let work = interaction
            .next(RuntimeWake::never())
            .await
            .expect("batch must release");
        assert_eq!(counters.outstanding_work(), 2);
        drop(work);
        assert_eq!(counters.outstanding_work(), 1);
        complete_force_flush(event(&mut interaction, RuntimeWake::never()).await);
        assert_eq!(counters.outstanding_work(), 0);
    }

    #[nervix_primitives::test]
    async fn ready_dequeue_owns_work_before_receiver_becomes_empty() {
        let (input, broadcast) = source("events", 1, None);
        broadcast
            .broadcast(batch(1))
            .await
            .expect("batch must queue");
        let counters = nervix_primitives::sync::Arc::new(NodeQuiesceCounters::default());
        let mut inputs = RelayInteractionInputs::new(vec![input], Some(counters.clone()))
            .expect("inputs must build");

        let received = std::future::poll_fn(|cx| inputs.poll_recv(cx))
            .await
            .expect("ready input must dequeue");
        assert_eq!(inputs.pending_snapshot(), [0]);
        assert_eq!(counters.outstanding_work(), 1);
        drop(received.work);
        assert_eq!(counters.outstanding_work(), 0);
    }

    #[nervix_primitives::test]
    async fn dequeue_to_collection_has_overlapping_quiesce_accounting() {
        let policy = RuntimeInputCollectPolicy {
            interval: std::time::Duration::from_secs(60),
            max_batch_size: None,
        };
        let (input, broadcast) = source("events", 1, Some(policy));
        broadcast
            .broadcast(batch(1))
            .await
            .expect("batch must queue");
        let counters = nervix_primitives::sync::Arc::new(NodeQuiesceCounters::default());
        let mut inputs = RelayInteractionInputs::new(vec![input], Some(counters.clone()))
            .expect("inputs must build");

        let received = std::future::poll_fn(|cx| inputs.poll_recv(cx))
            .await
            .expect("ready input must dequeue");
        assert!(
            inputs
                .accept(received.source, received.batch)
                .expect("collection must accept batch")
                .is_none()
        );
        assert_eq!(counters.outstanding_work(), 2);
        drop(received.work);
        assert_eq!(counters.outstanding_work(), 1);
    }

    #[nervix_primitives::test]
    async fn dropping_interaction_releases_collected_quiesce_work() {
        let policy = RuntimeInputCollectPolicy {
            interval: std::time::Duration::from_secs(60),
            max_batch_size: None,
        };
        let (input, broadcast) = source("events", 1, Some(policy));
        let (acks, completion) = AckSet::root();
        broadcast
            .broadcast(batch_with(1, None, acks))
            .await
            .expect("batch must queue");
        let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
        let counters = nervix_primitives::sync::Arc::new(NodeQuiesceCounters::default());
        let mut interaction =
            RelayInteraction::new(vec![input], shutdown_rx, None, Some(counters.clone()))
                .expect("interaction must build");
        {
            let pending = interaction.next(RuntimeWake::never());
            tokio::pin!(pending);
            assert!(futures_util::poll!(&mut pending).is_pending());
        }
        assert_eq!(counters.outstanding_work(), 1);
        drop(interaction);
        assert_eq!(counters.outstanding_work(), 0);
        assert_eq!(
            completion.wait().await,
            AckOutcome::NoAck("relay interaction dropped collected input".to_string())
        );
    }

    #[nervix_primitives::test]
    async fn dropping_interaction_terminally_resolves_queued_input() {
        let (input, broadcast) = source("events", 1, None);
        let (acks, completion) = AckSet::root();
        broadcast
            .broadcast(batch_with(1, None, acks))
            .await
            .expect("batch must queue");
        let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
        let interaction = RelayInteraction::new(vec![input], shutdown_rx, None, None)
            .expect("interaction must build");

        drop(interaction);

        assert_eq!(
            completion.wait().await,
            AckOutcome::NoAck("relay interaction dropped queued input".to_string())
        );
    }

    #[nervix_primitives::test]
    async fn concatenated_batches_preserve_and_complete_every_ack_root() {
        let policy = RuntimeInputCollectPolicy {
            interval: std::time::Duration::from_secs(60),
            max_batch_size: None,
        };
        let (input, broadcast) = source("events", 2, Some(policy));
        let (first_acks, first_completion) = AckSet::root();
        let (second_acks, second_completion) = AckSet::root();
        broadcast
            .broadcast(batch_with(1, None, first_acks))
            .await
            .expect("first batch must queue");
        broadcast
            .broadcast(batch_with(2, None, second_acks))
            .await
            .expect("second batch must queue");
        let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
        let (force_flush, force_participant) = force_flush_participant(None);
        let mut interaction =
            RelayInteraction::new(vec![input], shutdown_rx, Some(force_participant), None)
                .expect("interaction must build");
        force_flush.request();

        let RelayInteractionEvent::Batch { batch, .. } =
            event(&mut interaction, RuntimeWake::never()).await
        else {
            panic!("collected batch must be released")
        };
        assert_eq!(batch.message_count(), 2);
        batch.ack_success();
        assert_eq!(first_completion.wait().await, AckOutcome::Ack);
        assert_eq!(second_completion.wait().await, AckOutcome::Ack);
    }

    #[nervix_primitives::test]
    async fn concatenation_failure_preserves_every_ack_root_for_error_handling() {
        let policy = RuntimeInputCollectPolicy {
            interval: std::time::Duration::from_secs(60),
            max_batch_size: None,
        };
        let (input, broadcast) = source("events", 2, Some(policy));
        let (first_acks, first_completion) = AckSet::root();
        let (second_acks, second_completion) = AckSet::root();
        broadcast
            .broadcast(batch_with(1, None, first_acks))
            .await
            .expect("first batch must queue");
        let alternate = alternate_batch(second_acks);
        broadcast
            .broadcast(alternate)
            .await
            .expect("second batch must queue");
        let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
        let (force_flush, force_participant) = force_flush_participant(None);
        let mut interaction =
            RelayInteraction::new(vec![input], shutdown_rx, Some(force_participant), None)
                .expect("interaction must build");
        force_flush.request();

        let failure = match interaction.next(RuntimeWake::never()).await {
            Ok(_) => panic!("incompatible collected schemas must fail concatenation"),
            Err(failure) => failure,
        };
        let RelayInteractionError::CollectInput { relay } = failure.error.current_context() else {
            panic!(
                "a failed collection must name its relay, got {:?}",
                failure.error.current_context()
            );
        };
        assert_eq!(relay.as_str(), "events");
        assert!(matches!(
            failure.error.downcast_ref::<RelayInputCollectionError>(),
            Some(RelayInputCollectionError::Concatenate)
        ));
        assert!(
            failure
                .error
                .downcast_ref::<crate::runtime::relay_batch::RelayRecordBatchError>()
                .is_some(),
            "the relay batch failure must stay beneath the collection"
        );
        let reason = format!("{:#}", failure.error);
        assert!(
            reason.starts_with(
                "failed to collect input from relay 'events': failed to concatenate collected \
                 input: "
            ),
            "unexpected relay interaction failure: {reason}"
        );
        failure.acks.no_ack(reason.clone());
        assert_eq!(
            first_completion.wait().await,
            AckOutcome::NoAck(reason.clone())
        );
        assert_eq!(second_completion.wait().await, AckOutcome::NoAck(reason));
    }

    #[nervix_primitives::test]
    async fn size_triggered_concatenation_failure_preserves_ack_roots() {
        let (first_acks, first_completion) = AckSet::root();
        let (second_acks, second_completion) = AckSet::root();
        let first = batch_with(1, None, first_acks);
        let max_batch_size = first
            .estimated_bytes()
            .checked_add(1)
            .assured("a test batch is far smaller than the u64 byte range");
        let mut collection = RelayInputCollection::new(
            RelayInputCollectionMode::Collect {
                policy: RuntimeInputCollectPolicy {
                    interval: std::time::Duration::from_secs(60),
                    max_batch_size: Some(max_batch_size),
                },
                domain_clock: test_domain_clock(&domain("relay_interaction")),
                held: nervix_execution::HeldMemory::new()
                    .line(nervix_models::HeldMemoryHolder::Buffers),
            },
            None,
        );
        assert!(
            collection
                .push(first)
                .expect("first schema must collect")
                .is_none()
        );

        let failure = match collection.push(alternate_batch(second_acks)) {
            Ok(_) => panic!("size-triggered incompatible schemas must fail concatenation"),
            Err(failure) => failure,
        };
        assert!(matches!(
            failure.error.current_context(),
            RelayInputCollectionError::Concatenate
        ));
        let reason = format!("{:#}", failure.error);
        failure.acks.no_ack(reason.clone());
        assert_eq!(
            first_completion.wait().await,
            AckOutcome::NoAck(reason.clone())
        );
        assert_eq!(second_completion.wait().await, AckOutcome::NoAck(reason));
    }

    #[test]
    fn rejects_empty_and_duplicate_input_sets() {
        let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
        let no_inputs = match RelayInteraction::new(Vec::new(), shutdown_rx, None, None) {
            Ok(_) => panic!("empty interaction must fail"),
            Err(error) => error,
        };
        assert!(matches!(
            no_inputs.current_context(),
            RelayInteractionError::NoInputs
        ));

        let (first, _first_broadcast) = source("same", 1, None);
        let (second, _second_broadcast) = source("same", 1, None);
        let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
        let duplicate = match RelayInteraction::new(vec![first, second], shutdown_rx, None, None) {
            Ok(_) => panic!("an interaction must refuse a relay declared twice"),
            Err(error) => error,
        };
        assert_eq!(
            duplicate.to_string(),
            "relay interaction input relay 'same' is declared more than once"
        );
    }

    /// A clock lifecycle whose installation a test stops, so every clock bound from it fails to
    /// read the domain time from then on.
    fn stoppable_clock() -> DomainClockLifecycle {
        let domain = domain("relay_interaction");
        let lifecycle = DomainClockLifecycle::new(domain.clone());
        lifecycle.synchronize(
            &unpaced_domain_state(domain.as_str()),
            &test_domain_clock_authority(),
        );
        lifecycle
    }

    /// The generation the unpaced fixture installs.
    const STOPPED_GENERATION: u64 = 0;

    #[nervix_primitives::test]
    async fn an_interaction_whose_collection_clock_stopped_fails_naming_its_relay() {
        let lifecycle = stoppable_clock();
        let relay = RelayName::parse("events").expect("valid relay");
        let broadcast =
            RelayBroadcast::with_capacity(NonZeroUsize::new(1).expect("nonzero test capacity"));
        let input = RelayInteractionInput::collecting(
            relay,
            RelayRuntimeFanIn::new(broadcast.new_receiver()),
            RuntimeInputCollectPolicy {
                interval: std::time::Duration::from_secs(60),
                max_batch_size: None,
            },
            lifecycle
                .bind()
                .expect("the fixture installs an unpaced domain clock"),
            nervix_execution::HeldMemory::new().line(nervix_models::HeldMemoryHolder::Buffers),
        );
        let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
        let mut interaction = RelayInteraction::<NoRelayInteractionCommand>::new(
            vec![input],
            shutdown_rx,
            None,
            None,
        )
        .expect("interaction must build");
        lifecycle.stop(STOPPED_GENERATION);

        let failure = match interaction.next(RuntimeWake::never()).await {
            Ok(_) => panic!("a collection whose clock stopped cannot release its input"),
            Err(failure) => failure,
        };
        let reason = format!("{:#}", failure.error);
        assert_eq!(
            reason,
            "failed to collect input from relay 'events': could not read the domain clock while \
             releasing input: domain 'relay_interaction' clock generation 0 is stopped"
        );
        assert!(!failure.error.current_context().is_wake_timing());
    }

    #[nervix_primitives::test]
    async fn collected_input_whose_clock_stopped_fails_with_every_held_ack() {
        let lifecycle = stoppable_clock();
        let mut collection = RelayInputCollection::new(
            RelayInputCollectionMode::Collect {
                policy: RuntimeInputCollectPolicy {
                    interval: std::time::Duration::from_secs(60),
                    max_batch_size: None,
                },
                domain_clock: lifecycle
                    .bind()
                    .expect("the fixture installs an unpaced domain clock"),
                held: nervix_execution::HeldMemory::new()
                    .line(nervix_models::HeldMemoryHolder::Buffers),
            },
            None,
        );
        let (acks, completion) = AckSet::root();
        let collected = collection
            .push(batch_with(1, None, acks))
            .expect("a running clock collects the batch");
        assert!(collected.is_none(), "the batch waits for its interval");
        lifecycle.stop(STOPPED_GENERATION);

        let (refused_acks, refused_completion) = AckSet::root();
        let refused = match collection.push(batch_with(2, None, refused_acks)) {
            Ok(_) => panic!("a collection whose clock stopped cannot hold another batch"),
            Err(failure) => failure,
        };
        assert!(matches!(
            refused.error.current_context(),
            RelayInputCollectionError::CollectClock
        ));
        let refused_reason = format!("{:#}", refused.error);
        refused.acks.no_ack(refused_reason.clone());
        assert_eq!(
            refused_completion.wait().await,
            AckOutcome::NoAck(refused_reason)
        );

        let failure = match collection.take_due() {
            Ok(_) => panic!("a collection whose clock stopped cannot release its input"),
            Err(failure) => failure,
        };
        assert!(matches!(
            failure.error.current_context(),
            RelayInputCollectionError::ReleaseClock
        ));
        assert!(failure.error.contains::<DomainClockAccessError>());
        let reason = format!("{:#}", failure.error);
        failure.acks.no_ack(reason.clone());
        assert_eq!(completion.wait().await, AckOutcome::NoAck(reason));
    }

    #[nervix_primitives::test]
    async fn a_wake_its_clock_cannot_resolve_fails_as_wake_timing() {
        let lifecycle = stoppable_clock();
        let clock = lifecycle
            .bind()
            .expect("the fixture installs an unpaced domain clock");
        let now = clock
            .snapshot()
            .expect("a running clock reads the domain time")
            .now();
        let due_at = now
            .checked_add(std::time::Duration::from_secs(60))
            .expect("one minute after now is a timestamp");
        let wake = RuntimeWake::never().with_buffer(
            &clock,
            BranchBufferDeadline::Logical(clock.deadline_at(due_at)),
        );
        let (input, _broadcast) = source("events", 1, None);
        let (_shutdown_tx, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
        let mut interaction = RelayInteraction::<NoRelayInteractionCommand>::new(
            vec![input],
            shutdown_rx,
            None,
            None,
        )
        .expect("interaction must build");
        lifecycle.stop(STOPPED_GENERATION);

        let failure = match interaction.next(wake).await {
            Ok(_) => panic!("a wake whose clock stopped cannot be resolved"),
            Err(failure) => failure,
        };
        assert!(failure.error.current_context().is_wake_timing());
        assert!(failure.error.contains::<DomainClockAccessError>());
    }

    /// A relay's collection over its own line of held memory, without quiesce counters.
    fn collection(
        policy: RuntimeInputCollectPolicy,
        held: nervix_execution::HeldLine,
    ) -> RelayInputCollection {
        RelayInputCollection::new(
            RelayInputCollectionMode::Collect {
                policy,
                domain_clock: test_domain_clock(&domain("relay_interaction")),
                held,
            },
            None,
        )
    }

    /// The tenant a released batch belongs to and the values of its rows, in their order.
    fn released(batch: &RelayRecordBatch) -> (String, Vec<i64>) {
        let Some(key) = batch.key.as_ref() else {
            panic!("a collected parametrized batch keeps its branch");
        };
        let Some(RuntimeValue::String(tenant)) = key.field_value("tenant") else {
            panic!("the test branch key holds a STRING tenant");
        };
        let rows = usize::try_from(batch.message_count()).expect("a test batch count fits usize");
        let values = (0..rows)
            .map(|row| {
                let record = batch.runtime_row(row).expect("the counted row exists");
                let Ok(Some(RuntimeValue::I64(value))) = record.value("value") else {
                    panic!("test value must be I64")
                };
                value
            })
            .collect();
        (tenant.clone(), values)
    }

    fn tenant_batch(value: i64, tenant: &str) -> RelayRecordBatch {
        batch_with(value, branch(tenant), AckSet::empty())
    }

    #[test]
    fn one_deadline_times_every_branch_of_a_relay() {
        let memory = nervix_execution::HeldMemory::new();
        let mut collection = collection(
            RuntimeInputCollectPolicy {
                interval: std::time::Duration::from_secs(60),
                max_batch_size: None,
            },
            memory.line(nervix_models::HeldMemoryHolder::Buffers),
        );
        for (value, tenant) in [(1, "alpha"), (2, "beta"), (3, "gamma")] {
            let collected = collection
                .push(tenant_batch(value, tenant))
                .expect("the running clock collects the batch");
            assert!(collected.is_none(), "no size boundary is declared");
        }

        assert!(
            collection.deadline().is_some(),
            "the relay's input waits on one timer, started by its first batch"
        );
    }

    #[test]
    fn a_size_boundary_reached_across_branches_releases_every_branch() {
        let memory = nervix_execution::HeldMemory::new();
        let one_batch = tenant_batch(1, "alpha").estimated_bytes();
        let mut collection = collection(
            RuntimeInputCollectPolicy {
                interval: std::time::Duration::from_secs(60),
                max_batch_size: Some(
                    one_batch
                        .checked_add(1)
                        .expect("a one-row batch is far below u64"),
                ),
            },
            memory.line(nervix_models::HeldMemoryHolder::Buffers),
        );
        assert!(
            collection
                .push(tenant_batch(1, "alpha"))
                .expect("the running clock collects the batch")
                .is_none(),
            "one branch's batch stays below the relay's boundary"
        );
        let first = collection
            .push(tenant_batch(2, "beta"))
            .expect("the running clock collects the batch")
            .expect("two branches together reach the relay's boundary");
        assert_eq!(released(&first), ("alpha".to_string(), vec![1]));

        let second = collection
            .take_due()
            .expect("the running clock reads the release")
            .expect("the other branch left with the same boundary, before its timer");
        assert_eq!(released(&second), ("beta".to_string(), vec![2]));
        assert!(
            collection
                .take_due()
                .expect("the running clock reads the release")
                .is_none()
        );
        assert!(collection.deadline().is_none());
    }

    #[test]
    fn released_branches_leave_in_first_appearance_with_their_rows_in_order() {
        let memory = nervix_execution::HeldMemory::new();
        let mut collection = collection(
            RuntimeInputCollectPolicy {
                interval: std::time::Duration::from_secs(60),
                max_batch_size: None,
            },
            memory.line(nervix_models::HeldMemoryHolder::Buffers),
        );
        for (value, tenant) in [
            (1, "gamma"),
            (2, "alpha"),
            (3, "gamma"),
            (4, "beta"),
            (5, "alpha"),
        ] {
            collection
                .push(tenant_batch(value, tenant))
                .expect("the running clock collects the batch");
        }
        let take = |collection: &mut RelayInputCollection| {
            collection
                .take_any()
                .expect("collected batches of one schema concatenate")
                .map(|batch| released(&batch))
        };

        assert_eq!(
            take(&mut collection),
            Some(("gamma".to_string(), vec![1, 3]))
        );
        // A batch arriving while the release goes out follows every batch released before it.
        collection
            .push(tenant_batch(6, "gamma"))
            .expect("the running clock collects the batch");
        assert_eq!(
            take(&mut collection),
            Some(("alpha".to_string(), vec![2, 5]))
        );
        assert_eq!(take(&mut collection), Some(("beta".to_string(), vec![4])));
        assert_eq!(take(&mut collection), Some(("gamma".to_string(), vec![6])));
        assert_eq!(take(&mut collection), None);
    }

    #[test]
    fn released_branches_count_as_held_until_each_leaves() {
        let memory = nervix_execution::HeldMemory::new();
        let holder = nervix_models::HeldMemoryHolder::Buffers;
        let counters = nervix_primitives::sync::Arc::new(NodeQuiesceCounters::default());
        let mut collection = RelayInputCollection::new(
            RelayInputCollectionMode::Collect {
                policy: RuntimeInputCollectPolicy {
                    interval: std::time::Duration::from_secs(60),
                    max_batch_size: None,
                },
                domain_clock: test_domain_clock(&domain("relay_interaction")),
                held: memory.line(holder),
            },
            Some(counters.clone()),
        );
        let alpha = tenant_batch(1, "alpha");
        let beta = tenant_batch(2, "beta");
        let beta_bytes = beta.held_bytes();
        let carried = alpha
            .held_bytes()
            .checked_add(beta_bytes)
            .expect("two one-row batches fit u64");
        for batch in [alpha, beta] {
            collection
                .push(batch)
                .expect("the running clock collects the batch");
        }
        let held = |memory: &nervix_execution::HeldMemory| {
            memory
                .report()
                .bytes_of(holder)
                .expect("a report lists every kind of holder")
        };
        assert_eq!(held(&memory), carried);
        assert_eq!(counters.outstanding_work(), 2);

        let first = collection
            .take_any()
            .expect("collected batches of one schema concatenate")
            .expect("the collection holds two branches");
        assert_eq!(released(&first).0, "alpha");
        assert_eq!(
            held(&memory),
            beta_bytes,
            "the branch still waiting to leave stays on the collection's line"
        );
        assert_eq!(counters.outstanding_work(), 1);

        drop(first);
        let second = collection
            .take_any()
            .expect("collected batches of one schema concatenate")
            .expect("the second branch is still released");
        assert_eq!(released(&second).0, "beta");
        assert_eq!(held(&memory), 0);
        assert_eq!(counters.outstanding_work(), 0);
    }
}
