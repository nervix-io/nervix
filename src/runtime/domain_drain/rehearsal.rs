//! Telling when what this node holds at one moment is finished, while it keeps running.
//!
//! Layer: data plane.
//! - **Owns.** The wait for everything the named graph nodes hold on this node as it begins: the
//!   records their ingestors read, the batches their relays took in, the rows their units buffer
//!   and the messages their emitters failed to publish. Before it, the wait for the planned moves
//!   that still hold a unit of them.
//! - **Depends on.** The freeze a planned move keeps on a unit, the wait for an ingestor's older
//!   acknowledgement roots, the force flush of single units, the relays' admitted and handed-on
//!   totals, and the emitters' retries.
//! - **Must not know.** Who asks, what the answer decides, or how long the wait may take.
//!
//! The drain behind a closed gate reads counts that fall to zero, because nothing new arrives. Here
//! nothing is closed, and the counts of a busy unit may never reach zero. So each part is told by
//! what was there first. The parts are those the drain counts, and none is enough alone: a record's
//! root covers its rows on every node, but the results a window or a generator starts have none of
//! an ingestor's.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        data_plane,
        reason = "only observes the local domain's work owners and their flushes"
    ),
    nervix::context(
        lifecycle,
        reason = "a coordinator's question registers with its domain's retained work owners"
    )
)]

use std::collections::BTreeSet;

use futures_util::stream::FuturesUnordered;
use nervix_interconnect::RehearsedParkedRecords;

use super::{
    super::{
        emitter_buffer::EmitterHeldMessages, entity_gate::OwnershipHandoffFreezeWatch,
        task_status::TaskStatus, *,
    },
    DomainDrainOwners, DrainReach,
};
use crate::runtime_ack::older_roots::{self, ParkedRoots};

/// What an emitter unit on this node holds, and whether it waits to try a failed publish again.
struct PublishingEmitter {
    messages: Arc<EmitterHeldMessages>,
    status: Arc<TaskStatus<EmitterRetryStatus>>,
}

impl PublishingEmitter {
    /// Whether the emitter holds messages its destination did not take. An emitter that holds none
    /// can wait for its destination too, and holds up no drain.
    fn holds_failed_messages(&self) -> bool {
        let Some(failure) = self.status.snapshot() else {
            return false;
        };
        failure.retry.is_some() && self.messages.held() > 0
    }

    /// Resolves once the emitter holds no message its destination did not take. One that ends lets
    /// go of what it held.
    async fn publishes_failed_messages(&self) {
        let held = self.messages.drain_count().observe();
        loop {
            nervix_primitives::task::consume_budget().await;
            // Both are registered before the emitter is read, so a change after it ends this wait.
            let retry_changed = self.status.retry_changed();
            let let_go = held.signal().notified();
            held.synchronize();
            if !self.holds_failed_messages() {
                return;
            }
            nervix_primitives::select! {
                () = retry_changed => {}
                () = let_go => {}
            }
        }
    }
}

impl DomainDrainOwners {
    /// Resolves once every relay handed on as many batches as it held as this wait began.
    async fn hand_on_held_batches(&self) {
        let mut relays = FuturesUnordered::new();
        for relay in &self.relays {
            relays.push(relay.transit().hands_on_what_it_holds());
        }
        while let Some(()) = relays.next().await {
            nervix_primitives::task::consume_budget().await;
        }
    }
}

impl Runtime {
    /// Resolves once everything `graph_nodes` hold on this node as this wait begins is finished:
    /// the records their ingestors read, wherever the rows of them went, the batches their relays
    /// took in, the rows their units buffer, and the messages their emitters failed to publish.
    ///
    /// A unit that a planned move holds as this wait begins is left to that move first, and what the
    /// unit holds after it is finished like the rest.
    ///
    /// Nothing is paused, and what arrives meanwhile holds the wait up nowhere. Each unit is asked
    /// for one flush. A row that then rests in the next unit keeps that unit's cadence unless
    /// [`Self::deliver_rows_of`] stands beside this wait.
    pub(crate) async fn finish_what_is_held(
        &self,
        domain: &DomainName,
        graph_nodes: &BTreeSet<NodeRef>,
        parked: RehearsedParkedRecords,
    ) {
        self.let_planned_moves_end(domain, graph_nodes).await;
        let owners = self.domain_drain_owners(domain, DrainReach::GraphNodes(graph_nodes));
        let rows = async {
            if let Some(flushes) = &owners.flushes {
                flushes.flush_units(&owners.counters).await;
            }
            // An emitter that cannot reach its destination finishes its flush without publishing.
            // It records its retry before that, so the retry is read only now.
            self.publish_failed_messages(domain, graph_nodes).await;
        };
        let ((), (), ()) = futures_util::join!(
            self.finish_read_records(domain, graph_nodes, parked),
            owners.hand_on_held_batches(),
            rows,
        );
    }

    /// Resolves once each unit of `graph_nodes` that a planned move held on this node as this wait
    /// begins was let go.
    ///
    /// A node refuses to prepare a unit for one move while another holds it, and no committed input
    /// tells when a hold ends: the move that keeps it can have committed long before.
    async fn let_planned_moves_end(&self, domain: &DomainName, graph_nodes: &BTreeSet<NodeRef>) {
        let mut held = Vec::new();
        for freeze in self.inner.frozen_ownership_handoff_entities.iter() {
            let entity = &freeze.key().entity;
            if &entity.domain == domain
                && graph_nodes.contains(&entity.node)
                && freeze.value().is_frozen()
            {
                held.push(freeze.key().clone());
            }
        }
        for unit in held {
            let freeze = OwnershipHandoffFreezeWatch::for_unit(self, unit);
            loop {
                nervix_primitives::task::consume_budget().await;
                let observed = freeze.observe();
                if !observed.is_frozen() {
                    break;
                }
                observed.changed().await;
            }
        }
    }

    /// Resolves once every record that the ingestors among `graph_nodes` had read on this node as
    /// this wait begins is finished.
    async fn finish_read_records(
        &self,
        domain: &DomainName,
        graph_nodes: &BTreeSet<NodeRef>,
        parked: RehearsedParkedRecords,
    ) {
        let parked = match parked {
            RehearsedParkedRecords::LeftParked => ParkedRoots::LeftParked,
            RehearsedParkedRecords::Awaited => ParkedRoots::Awaited,
        };
        let mut trackers = Vec::new();
        for tracker in self.inner.in_flight_by_ingestor.iter() {
            let entity = &tracker.key().entity;
            if &entity.domain == domain && graph_nodes.contains(&entity.node) {
                trackers.push(tracker.value().clone());
            }
        }
        let mut units = FuturesUnordered::new();
        for tracker in &trackers {
            units.push(older_roots::finished(tracker, parked));
        }
        while let Some(()) = units.next().await {
            nervix_primitives::task::consume_budget().await;
        }
    }

    /// Resolves once each emitter unit of `graph_nodes` on this node was seen holding no message its
    /// destination did not take.
    async fn publish_failed_messages(&self, domain: &DomainName, graph_nodes: &BTreeSet<NodeRef>) {
        let mut statuses = Vec::new();
        for status in self.inner.emitter_statuses.iter() {
            let entity = &status.key().entity;
            if &entity.domain == domain && graph_nodes.contains(&entity.node) {
                statuses.push((status.key().clone(), status.value().clone()));
            }
        }
        let mut emitters = Vec::with_capacity(statuses.len());
        for (unit, status) in statuses {
            // An emitter that ended since holds nothing.
            if let Some(messages) = self.inner.emitter_buffers.get(&unit) {
                emitters.push(PublishingEmitter {
                    messages: messages.value().clone(),
                    status,
                });
            }
        }
        let mut publishing = FuturesUnordered::new();
        for emitter in &emitters {
            publishing.push(emitter.publishes_failed_messages());
        }
        while let Some(()) = publishing.next().await {
            nervix_primitives::task::consume_budget().await;
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "explores the wait beside the owners that release what they hold"
    )
)]
mod shuttle_tests;
