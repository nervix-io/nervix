//! Going through a failed partition topology publication again while every ingestor keeps running,
//! until it would fit its deadline.
//!
//! Layer: control plane.
//! - **Owns.** The rounds of a rehearsal, how long each part of a round took against the deadline
//!   that part has in a publication, and what this node does for a step the leader asks it for.
//! - **Depends on.** The registry's account of what the publication waits for, the drain exchange
//!   that carries the steps, the runtime owners that carry them out, and this leader's readiness to
//!   write.
//! - **Must not know.** The topics and their brokers, why the publication failed, or what follows
//!   from a round that fits.
//!
//! A publication closes its gates and then waits twice, each time for at most the entity gate
//! deadline: until the held graph nodes finished their work, and until the state of the moved units
//! is copied and every node that takes one over recorded it. A rehearsal waits for the same things
//! in the same order and closes nothing. The leader measures the whole of each part, because the
//! copies follow each other across nodes: every node could fit the deadline alone while their sum
//! does not.
//!
//! A round that fits permits a single try, so a round should not be shorter than the same work is in
//! the publication. What follows each other there therefore follows each other here:
//!
//! - A handoff asks another node for each capture with a request of its own, and only so many
//!   requests to one node are under way at the same time. So here, too, only so many copies are.
//! - A node prepares one unit at a time in a handoff. So it takes the units over one after another
//!   here as well, with as many reads and as many waits for stable storage for each.
//!
//! A node takes over no unit that another planned move still holds, so a publication fails when it
//! meets one. The first part therefore also waits until each such move let go.
//!
//! A round ends when the nodes answered, however long that takes, so what ends a round that is too
//! slow is the slow part itself. The next round then starts at once. It cannot turn into a busy
//! loop, because a round that did not fit lasted longer than the deadline.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "rehearses what a topology publication waits for across the cluster"
    )
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    convert::Infallible,
    future::pending,
    time::Duration,
};

use futures_util::{StreamExt as _, stream::FuturesUnordered};
use meticulous::ResultExt as _;
use nervix_interconnect::{
    CHECKPOINT_FETCHES_PER_PEER, EntityGatePurpose, HANDOFF_CAPTURES_PER_PEER,
    PublicationRehearsalRequest, PublicationRehearsalStep, RehearsedParkedRecords, RehearsedShare,
    RemoteOperationFailure,
};
use nervix_models::{ClusterNodeName, DomainName, NodeRef, NodeUnitRef};
use nervix_primitives::{
    sync::{Semaphore, SemaphorePermit},
    time::{Instant, timeout_at},
};
use tracing::debug;

use crate::{
    application::{
        entity_gate::{AskAgain, UnansweredDrain},
        session_service::SessionServiceImpl,
    },
    registry::{
        CopyChain, CopyPhase, DividedState, PublicationRehearsal, TakenOverState, TakenOverUnit,
        UnitCopy,
    },
};

/// How many units one cluster node takes over at the same time in a handoff.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a node prepares every unit a handoff gives it under one lock, \
                  `ownership_handoff_operations`, so one after another"
    )
)]
const TAKE_OVERS_PER_NODE: usize = 1;

/// A publication that failed behind its gates, as it was planned.
pub(super) struct RehearsedPublication {
    domain: DomainName,
    /// The runtime revision this node had applied when it planned the publication.
    revision: u64,
    waits: PublicationRehearsal,
    parked: RehearsedParkedRecords,
}

/// The cluster as a rehearsal goes through it.
trait RehearsalStage: Sync {
    /// The domain whose publication is rehearsed.
    fn domain(&self) -> &DomainName;

    /// How long each part of a publication may take.
    fn deadline(&self) -> Duration;

    /// Resolves once this node can commit a topology. Never resolves for a node that stopped
    /// leading.
    fn can_commit(&self) -> impl Future<Output = ()> + Send;

    /// Whether this node can commit a topology now.
    fn commits_now(&self) -> bool;

    /// Resolves once every node finished the work it held as it was asked. What rests on the way
    /// is pushed on until `limit`.
    fn finish_records(&self, limit: Instant) -> impl Future<Output = ()> + Send;

    /// How many captures a handoff that this node leads can have under way on `node` at the same
    /// time, or `None` when nothing bounds them.
    fn captures_at_once(&self, node: &ClusterNodeName) -> Option<usize>;

    /// Resolves once `copy` is made on the node that owns the state, for a reader that gets `share`
    /// of it.
    fn copy_state(&self, copy: &UnitCopy, share: RehearsedShare)
    -> impl Future<Output = ()> + Send;

    /// Resolves once every holder of `divided` read one share of what it holds, as `recipient` gets
    /// it to merge it. The holders do so at the same time.
    fn read_shares(
        &self,
        recipient: &ClusterNodeName,
        divided: &DividedState,
    ) -> impl Future<Output = ()> + Send;

    /// Resolves once `node` wrote what it would merge from its shares for `unit`.
    fn merge_state(
        &self,
        node: &ClusterNodeName,
        unit: &NodeUnitRef,
    ) -> impl Future<Output = ()> + Send;

    /// Resolves once `node` wrote its record of `unit`, which it would take over.
    fn record_unit(
        &self,
        node: &ClusterNodeName,
        unit: &NodeUnitRef,
    ) -> impl Future<Output = ()> + Send;
}

/// How much of one part of a handoff can go on at each cluster node at the same time. What finds no
/// room there waits, behind what came before it.
struct NodeRoom<'a> {
    bounded: BTreeMap<&'a ClusterNodeName, Semaphore>,
}

impl<'a> NodeRoom<'a> {
    /// The room for the captures that `copies` stand in for.
    fn for_captures(stage: &impl RehearsalStage, copies: &'a [CopyPhase]) -> Self {
        let mut bounded = BTreeMap::new();
        for phase in copies {
            for chain in &phase.chains {
                for UnitCopy { owner, .. } in &chain.copies {
                    if let Some(captures) = stage.captures_at_once(owner) {
                        bounded
                            .entry(owner)
                            .or_insert_with(|| Semaphore::new(captures));
                    }
                }
            }
        }
        Self { bounded }
    }

    /// The room for `taken_over`: every cluster node takes over one unit at a time.
    fn for_take_overs(taken_over: &'a [TakenOverUnit]) -> Self {
        let mut bounded = BTreeMap::new();
        for TakenOverUnit { nodes, .. } in taken_over {
            for node in nodes {
                bounded
                    .entry(node)
                    .or_insert_with(|| Semaphore::new(TAKE_OVERS_PER_NODE));
            }
        }
        Self { bounded }
    }

    /// Resolves once `node` has room, which the permit takes until it is dropped. A node that
    /// nothing bounds always has room.
    async fn on(&self, node: &ClusterNodeName) -> Option<SemaphorePermit<'_>> {
        let room = self.bounded.get(node)?;
        let taken = room
            .acquire()
            .await
            .assured("nothing closes the room of a rehearsal");
        Some(taken)
    }
}

/// Goes through what a publication waits for, round after round, and resolves after the first
/// round whose parts each fitted the deadline while this node could commit. The handoff of the
/// publication makes `copies` and then has the cluster nodes take `taken_over` over.
async fn until_a_round_fits(
    stage: &impl RehearsalStage,
    copies: &[CopyPhase],
    taken_over: &[TakenOverUnit],
) {
    let captures = NodeRoom::for_captures(stage, copies);
    let take_overs = NodeRoom::for_take_overs(taken_over);
    loop {
        nervix_primitives::task::consume_budget().await;
        stage.can_commit().await;
        let deadline = stage.deadline();
        let began = Instant::now();
        stage.finish_records(began + deadline).await;
        let records = began.elapsed();
        if records > deadline {
            debug!(
                domain = stage.domain().as_str(),
                ?records,
                ?deadline,
                "the records of a rehearsed publication take too long"
            );
            continue;
        }
        let began = Instant::now();
        for phase in copies {
            nervix_primitives::task::consume_budget().await;
            copy_phase(stage, &captures, phase).await;
        }
        take_units_over(stage, &take_overs, taken_over).await;
        let state = began.elapsed();
        if state > deadline {
            debug!(
                domain = stage.domain().as_str(),
                ?state,
                ?deadline,
                "the state of a rehearsed publication takes too long"
            );
            continue;
        }
        if stage.commits_now() {
            debug!(
                domain = stage.domain().as_str(),
                ?records,
                ?state,
                ?deadline,
                "a rehearsed publication fits its deadline"
            );
            return;
        }
    }
}

/// Makes the copies of `phase`, every reader of each chain beside all others.
async fn copy_phase(stage: &impl RehearsalStage, captures: &NodeRoom<'_>, phase: &CopyPhase) {
    let mut readers = FuturesUnordered::new();
    for chain in &phase.chains {
        for reader in 0..chain.readers.get() {
            readers.push(copy_as_reader(stage, captures, chain, reader));
        }
    }
    while let Some(()) = readers.next().await {
        nervix_primitives::task::consume_budget().await;
    }
}

/// Makes the copies of `chain` one after another, as its reader number `reader`.
async fn copy_as_reader(
    stage: &impl RehearsalStage,
    captures: &NodeRoom<'_>,
    chain: &CopyChain,
    reader: u32,
) {
    for (position, copy) in (0_u32..).zip(&chain.copies) {
        nervix_primitives::task::consume_budget().await;
        // The readers of a unit write its state once between them. A handoff gives each reader the
        // branch lifecycle of another unit, and an empty one of all the rest.
        let share = if position % chain.readers == reader {
            RehearsedShare::Whole
        } else {
            RehearsedShare::Empty
        };
        let _room = captures.on(&copy.owner).await;
        stage.copy_state(copy, share).await;
    }
}

/// Has the cluster nodes take `taken_over` over, every unit beside the others.
async fn take_units_over(
    stage: &impl RehearsalStage,
    take_overs: &NodeRoom<'_>,
    taken_over: &[TakenOverUnit],
) {
    let mut units = FuturesUnordered::new();
    for taken in taken_over {
        units.push(take_unit_over(stage, take_overs, taken));
    }
    while let Some(()) = units.next().await {
        nervix_primitives::task::consume_budget().await;
    }
}

/// Has the cluster nodes of `taken` take its unit over, one after another. Each of them gets the
/// state of the unit and records the unit before it has room for another one.
async fn take_unit_over(
    stage: &impl RehearsalStage,
    take_overs: &NodeRoom<'_>,
    taken: &TakenOverUnit,
) {
    let TakenOverUnit { unit, nodes, state } = taken;
    for node in nodes {
        nervix_primitives::task::consume_budget().await;
        let _room = take_overs.on(node).await;
        match state {
            TakenOverState::Moved(copy) => stage.copy_state(copy, RehearsedShare::Whole).await,
            TakenOverState::Merged(divided) => {
                stage.read_shares(node, divided).await;
                stage.merge_state(node, unit).await;
            }
        }
        stage.record_unit(node, unit).await;
    }
}

/// A rehearsal through the cluster `service` leads.
struct ClusterStage<'a> {
    service: &'a SessionServiceImpl,
    publication: &'a RehearsedPublication,
}

impl RehearsalStage for ClusterStage<'_> {
    fn domain(&self) -> &DomainName {
        &self.publication.domain
    }

    fn deadline(&self) -> Duration {
        self.service.inner.runtime.entity_gate_deadline()
    }

    async fn can_commit(&self) {
        let consensus = &self.service.inner.consensus;
        if let Err(error) = consensus.wait_for_writable_tenure().await {
            debug!(
                domain = self.publication.domain.as_str(),
                error = %format_args!("{error:#}"),
                "a rehearsal ends with the leadership it began under"
            );
            // The watcher that owns this rehearsal ends with its leadership and drops it.
            return pending().await;
        }
        consensus.wait_for_log_room().await;
    }

    fn commits_now(&self) -> bool {
        self.service
            .inner
            .consensus
            .current_writable_tenure()
            .is_some()
    }

    async fn finish_records(&self, limit: Instant) {
        // Every node a gate would close on is asked, those that hold none of the work too: a node
        // that cannot answer now would refuse its gate as well.
        let mut nodes = BTreeSet::from_iter(self.service.available_node_ids().await);
        nodes.insert(self.service.inner.consensus.local_node_id().clone());
        let mut finishing = FuturesUnordered::new();
        for node in &nodes {
            let asked = self.publication.waits.asked_on(node);
            let step = PublicationRehearsalStep::FinishRecords {
                graph_nodes: asked.into_iter().collect(),
                parked: self.publication.parked,
            };
            finishing.push(self.step_on(node, step));
        }
        let finished = async {
            while let Some(()) = finishing.next().await {
                nervix_primitives::task::consume_budget().await;
            }
        };
        nervix_primitives::select! {
            () = finished => {}
            never = self.push_on(limit) => match never {},
        }
    }

    fn captures_at_once(&self, node: &ClusterNodeName) -> Option<usize> {
        // What this node owns it captures itself, without a request.
        if node == self.service.inner.consensus.local_node_id() {
            return None;
        }
        Some(HANDOFF_CAPTURES_PER_PEER)
    }

    async fn copy_state(&self, copy: &UnitCopy, share: RehearsedShare) {
        let step = PublicationRehearsalStep::CopyState {
            unit: copy.unit.clone(),
            share,
        };
        self.step_on(&copy.owner, step).await;
    }

    async fn read_shares(&self, recipient: &ClusterNodeName, divided: &DividedState) {
        let mut reads = FuturesUnordered::new();
        for (holder, units) in &divided.holders {
            let step = PublicationRehearsalStep::ReadState {
                units: units.clone(),
                shares: divided.shares,
                recipient: recipient.clone(),
            };
            reads.push(self.step_on(holder, step));
        }
        while let Some(()) = reads.next().await {
            nervix_primitives::task::consume_budget().await;
        }
    }

    async fn merge_state(&self, node: &ClusterNodeName, unit: &NodeUnitRef) {
        let step = PublicationRehearsalStep::MergeState { unit: unit.clone() };
        self.step_on(node, step).await;
    }

    async fn record_unit(&self, node: &ClusterNodeName, unit: &NodeUnitRef) {
        let step = PublicationRehearsalStep::RecordUnit { unit: unit.clone() };
        self.step_on(node, step).await;
    }
}

impl ClusterStage<'_> {
    /// Has every node deliver the rows its held graph nodes collect until `limit`, as the drain
    /// behind a closed gate does for as long as it may take. A round that is not over by then does
    /// not fit, and from then on every row keeps its own cadence.
    async fn push_on(&self, limit: Instant) -> Infallible {
        let delivery = self.service.ask_every_record_carrier(
            &self.publication.domain,
            self.publication.waits.drained_work(),
        );
        let delivered = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the early deliveries of a rehearsal by the entity gate deadline it measures \
             against",
            timeout_at(limit, delivery)
        );
        match delivered.await {
            Ok(never) => match never {},
            Err(_elapsed) => pending().await,
        }
    }

    /// Resolves once `node` carried `step` out. This node carries out its own steps directly. A
    /// question to a peer that ends without an answer is asked again once the drain exchange says
    /// so: when the node is live again, or once the run the question reached ended.
    async fn step_on(&self, node: &ClusterNodeName, step: PublicationRehearsalStep) {
        let RehearsedPublication {
            domain, revision, ..
        } = self.publication;
        if node == self.service.inner.consensus.local_node_id() {
            return self
                .service
                .carry_out_rehearsal_step(domain, *revision, step)
                .await;
        }
        let mut ask_again = AskAgain::Now;
        loop {
            nervix_primitives::task::consume_budget().await;
            ask_again.wait(&self.service.inner.interconnect, node).await;
            let asked = self
                .service
                .ask_peer_drain(
                    node,
                    |coordination| PublicationRehearsalRequest {
                        coordination,
                        domain: domain.clone(),
                        revision: *revision,
                        step: step.clone(),
                    },
                    |(): ()| {},
                )
                .await;
            let UnansweredDrain {
                report,
                ask_again: after,
            } = match asked.answer {
                Ok(()) => return,
                Err(unanswered) => unanswered,
            };
            debug!(
                domain = domain.as_str(), %node,
                error = %format_args!("{report:#}"),
                "a step of a rehearsal ended without an answer; it is asked for again once the \
                 node can answer"
            );
            ask_again = after;
        }
    }
}

impl RehearsedPublication {
    /// The publication that waits for `waits` in `domain` behind gates that close for `purpose`,
    /// planned once this node had applied `revision`.
    pub(super) fn new(
        domain: DomainName,
        revision: u64,
        waits: PublicationRehearsal,
        purpose: EntityGatePurpose,
    ) -> Self {
        let parked = if purpose.keeps_parked_work() {
            RehearsedParkedRecords::LeftParked
        } else {
            RehearsedParkedRecords::Awaited
        };
        Self {
            domain,
            revision,
            waits,
            parked,
        }
    }

    /// Every cluster node that hands state over or takes it over in the publication.
    pub(super) fn handoff_nodes(&self) -> &BTreeSet<ClusterNodeName> {
        self.waits.handoff_nodes()
    }

    /// Resolves once the cluster went through everything this publication waits for within the
    /// deadline it would have, while this node could commit it. Dropping it withdraws every step
    /// still asked for.
    pub(super) async fn until_it_fits(&self, service: &SessionServiceImpl) {
        let stage = ClusterStage {
            service,
            publication: self,
        };
        until_a_round_fits(&stage, self.waits.copies(), self.waits.taken_over()).await;
    }
}

impl SessionServiceImpl {
    /// Carries out, for the leader, the step of a rehearsal that `request` names. Only the leader
    /// publishes a topology, so only its question is taken.
    pub(in crate::application) async fn answer_publication_rehearsal(
        &self,
        request: PublicationRehearsalRequest,
    ) -> Result<(), RemoteOperationFailure> {
        let PublicationRehearsalRequest {
            coordination,
            domain,
            revision,
            step,
        } = request;
        self.wait_for_leading_coordinator(coordination.coordinator(), &domain)
            .await?;
        self.carry_out_rehearsal_step(&domain, revision, step).await;
        Ok(())
    }

    /// Carries `step` out on this node once it runs the domain as `revision` or a later one places
    /// it. Nothing is paused for it.
    async fn carry_out_rehearsal_step(
        &self,
        domain: &DomainName,
        revision: u64,
        step: PublicationRehearsalStep,
    ) {
        let runtime = &self.inner.runtime;
        runtime.wait_until_applied(domain, revision).await;
        match step {
            PublicationRehearsalStep::FinishRecords {
                graph_nodes,
                parked,
            } => {
                let graph_nodes = BTreeSet::<NodeRef>::from_iter(graph_nodes);
                runtime
                    .finish_what_is_held(domain, &graph_nodes, parked)
                    .await;
            }
            PublicationRehearsalStep::CopyState { unit, share } => {
                runtime.rehearse_state_copy(domain, &unit, share).await;
            }
            PublicationRehearsalStep::ReadState {
                units,
                shares,
                recipient,
            } => {
                // Another node fetches the shares from this one, and only so many at a time.
                let at_once = if recipient == *self.inner.consensus.local_node_id() {
                    units.len()
                } else {
                    CHECKPOINT_FETCHES_PER_PEER
                };
                runtime
                    .rehearse_state_reads(domain, &units, shares, at_once)
                    .await;
            }
            PublicationRehearsalStep::MergeState { unit } => {
                runtime.rehearse_merged_state(domain, &unit).await;
            }
            PublicationRehearsalStep::RecordUnit { unit } => {
                runtime.rehearse_unit_record(domain, &unit).await;
            }
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;
