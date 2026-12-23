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
//! A round that fits permits a single try, so a round has to take at least as long as the same work
//! takes in the publication. What follows each other there therefore follows each other here. Above
//! all, a node prepares one unit at a time in a handoff, so it takes the units over one after
//! another in a rehearsal too, with as many reads and as many waits for stable storage for each.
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
use nervix_interconnect::{
    EntityGatePurpose, PublicationRehearsalRequest, PublicationRehearsalStep,
    RehearsedParkedRecords, RemoteOperationFailure,
};
use nervix_models::{ClusterNodeName, DomainName, NodeRef, NodeUnitRef};
use nervix_primitives::time::{Instant, timeout_at};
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

    /// Resolves once `copy` is made on the node that owns the state.
    fn copy_state(&self, copy: &UnitCopy) -> impl Future<Output = ()> + Send;

    /// Resolves once every holder of `divided` read one share of what it holds, all at the same
    /// time.
    fn read_shares(&self, divided: &DividedState) -> impl Future<Output = ()> + Send;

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

/// Goes through what a publication waits for, round after round, and resolves after the first
/// round whose parts each fitted the deadline while this node could commit. The handoff of the
/// publication makes `copies` and then has every node take its units of `taken_over` over.
async fn until_a_round_fits(
    stage: &impl RehearsalStage,
    copies: &[CopyPhase],
    taken_over: &BTreeMap<ClusterNodeName, Vec<TakenOverUnit>>,
) {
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
            copy_phase(stage, phase).await;
        }
        take_units_over(stage, taken_over).await;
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

/// Makes the copies of `phase`, each chain beside the others.
async fn copy_phase(stage: &impl RehearsalStage, phase: &CopyPhase) {
    let mut chains = FuturesUnordered::new();
    for chain in &phase.chains {
        chains.push(copy_chain(stage, chain));
    }
    while let Some(()) = chains.next().await {
        nervix_primitives::task::consume_budget().await;
    }
}

/// Makes the copies of `chain` step by step, those of one step beside each other.
async fn copy_chain(stage: &impl RehearsalStage, chain: &CopyChain) {
    for step in &chain.steps {
        nervix_primitives::task::consume_budget().await;
        let mut copies = FuturesUnordered::new();
        for copy in step {
            copies.push(stage.copy_state(copy));
        }
        while let Some(()) = copies.next().await {
            nervix_primitives::task::consume_budget().await;
        }
    }
}

/// Has every node take over the units `taken_over` lists for it, each node beside the others.
async fn take_units_over(
    stage: &impl RehearsalStage,
    taken_over: &BTreeMap<ClusterNodeName, Vec<TakenOverUnit>>,
) {
    let mut nodes = FuturesUnordered::new();
    for (node, units) in taken_over {
        nodes.push(take_over_on(stage, node, units));
    }
    while let Some(()) = nodes.next().await {
        nervix_primitives::task::consume_budget().await;
    }
}

/// Has `node` take `units` over, one after another: it gets the state of a unit, and records the
/// unit before it turns to the next.
async fn take_over_on(
    stage: &impl RehearsalStage,
    node: &ClusterNodeName,
    units: &[TakenOverUnit],
) {
    for TakenOverUnit { unit, state } in units {
        nervix_primitives::task::consume_budget().await;
        match state {
            TakenOverState::Moved(copy) => stage.copy_state(copy).await,
            TakenOverState::Merged(divided) => {
                stage.read_shares(divided).await;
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

    async fn copy_state(&self, copy: &UnitCopy) {
        let step = PublicationRehearsalStep::CopyState {
            unit: copy.unit.clone(),
            readers: copy.readers,
        };
        self.step_on(&copy.owner, step).await;
    }

    async fn read_shares(&self, divided: &DividedState) {
        let mut reads = FuturesUnordered::new();
        for (holder, units) in &divided.holders {
            let step = PublicationRehearsalStep::ReadState {
                units: units.clone(),
                shares: divided.shares,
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
        runtime.wait_until_applied(revision).await;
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
            PublicationRehearsalStep::CopyState { unit, readers } => {
                runtime.rehearse_state_copy(domain, &unit, readers).await;
            }
            PublicationRehearsalStep::ReadState { units, shares } => {
                runtime.rehearse_state_reads(domain, &units, shares).await;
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
