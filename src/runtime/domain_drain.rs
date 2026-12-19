//! The node that holds a domain drain question observes its domain's work and drives its flushes.
//!
//! Layer: data plane.
//! - **Owns.** The registrations a held domain question keeps with every owner of the domain's
//!   work on this node, the readings it announces, its demand for another flush, and the wait for
//!   the runtime revision a question names.
//! - **Depends on.** The applied runtime revisions, the domain's work counts, its emitters' and
//!   ingestors' publications and its force-flush coordinator.
//! - **Must not know.** How the coordinator carries the question between nodes, or why it asks.
//!
//! A question registers with every owner before it reads the domain, and reads again whenever one
//! of them announces that work left: a count fell, a relay handed a batch on or a consumer took
//! one, a force flush finished, an ingestor's quiesce changed, an emitter's retry ended. A
//! newly applied revision, or an emitter task that registered or retired, can bring or retire
//! owners, so the question then registers afresh. A burst of announcements during one read costs
//! one more read, and nothing the question waits for is read on a timer.
//!
//! A question about a whole domain either stands or settles. A standing question announces each
//! new reading until its coordinator withdraws it, because only the coordinator sees every node's
//! readings, and a node whose part drained still releases the work another node's flush sends it
//! later. A settling question answers with the first reading that settles it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        data_plane,
        reason = "only observes the local domain's work owners and their flushes"
    ),
    nervix::context(
        lifecycle,
        reason = "a held domain question registers with its domain's retained work owners"
    )
)]

use std::{collections::BTreeSet, convert::Infallible};

use futures_util::stream::FuturesUnordered;

use super::{
    emitter_buffer::EmitterHeldMessages, entity_gate::DomainDrainStatus,
    local_drain::LocalDomainDrainStatus, task_status::TaskStatus, *,
};
use crate::runtime_drain_count::DrainCount;

/// Every owner whose count a domain drain view reads, as this node holds them now.
#[derive(Default)]
struct DomainDrainOwners {
    counters: Vec<Arc<NodeQuiesceCounters>>,
    acks: Option<Arc<AckRootTracker>>,
    relays: Vec<RelayBoundaryFanout>,
    generators: Option<Arc<DrainCount>>,
    emitter_messages: Vec<Arc<EmitterHeldMessages>>,
    emitter_confirmations: Vec<Arc<DrainCount>>,
    emitter_statuses: Vec<Arc<TaskStatus<EmitterRetryStatus>>>,
    ingestors: Vec<Arc<IngestorQuiesceControl>>,
    flushes: Option<Arc<DomainForceFlush>>,
}

/// Which acknowledgement count of the domain a view reads: a paused domain's drain waits for every
/// root, and a backup cut, like a planned handoff, for every root apart from those whose pending
/// shares wait on `REQUIRED WAIT`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DomainAcknowledgements {
    Every,
    ExceptParked,
}

impl DomainAcknowledgements {
    const fn keeps_parked_work(self) -> bool {
        matches!(self, Self::ExceptParked)
    }
}

/// What a held question asks of its node beside reading: whether it releases the work it waits
/// for with force flushes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FlushDemand {
    /// While the node holds work of the domain it starts a force-flush generation unless one is
    /// running, and another once work moved since the previous one, so a flush that finds nothing
    /// to move is not repeated until something does.
    WhileHolding,
    /// The question starts no generation of its own.
    None,
}

/// What moved in the domain since a flush the question requested. A flush briefly counts as work
/// of its own and moves nothing by itself, so a rise in a count never asks for another one.
#[derive(Debug, Clone, PartialEq, Eq)]
struct DomainMotion {
    relay_batches: usize,
    node_work: usize,
    acknowledgements: usize,
    emitter_messages: usize,
    generators: usize,
    relay_transit: Vec<(u64, u64)>,
}

impl DomainMotion {
    /// Whether the node holds any work of the domain a flush could move on.
    fn holds_work(&self) -> bool {
        self.relay_batches != 0
            || self.node_work != 0
            || self.acknowledgements != 0
            || self.emitter_messages != 0
            || self.generators != 0
    }

    fn progressed_since(&self, before: &Self) -> bool {
        self.relay_batches != before.relay_batches
            || self.node_work < before.node_work
            || self.acknowledgements < before.acknowledgements
            || self.emitter_messages < before.emitter_messages
            || self.generators < before.generators
            || self.relay_transit != before.relay_transit
    }
}

impl DomainDrainOwners {
    fn motion(&self, acknowledgements: DomainAcknowledgements) -> DomainMotion {
        let mut motion = DomainMotion {
            relay_batches: 0,
            node_work: 0,
            acknowledgements: 0,
            emitter_messages: 0,
            generators: 0,
            relay_transit: Vec::with_capacity(self.relays.len()),
        };
        for relay in &self.relays {
            motion.relay_batches = motion
                .relay_batches
                .checked_add(relay.outstanding_work_len())
                .assured(COUNTS_IN_MEMORY);
            motion.relay_transit.push(relay.transit().drain_progress());
        }
        for counters in &self.counters {
            motion.node_work = motion
                .node_work
                .checked_add(counters.admitted_work())
                .assured(COUNTS_IN_MEMORY);
        }
        if let Some(acks) = &self.acks {
            motion.acknowledgements = match acknowledgements {
                DomainAcknowledgements::Every => acks.outstanding(),
                DomainAcknowledgements::ExceptParked => acks.outstanding_for_ownership_handoff(),
            };
        }
        for messages in &self.emitter_messages {
            motion.emitter_messages = motion
                .emitter_messages
                .checked_add(messages.held())
                .assured(COUNTS_IN_MEMORY);
        }
        if let Some(generators) = &self.generators {
            motion.generators = generators.load(Ordering::Acquire);
        }
        motion
    }
}

/// The bound every count a motion totals relies on.
const COUNTS_IN_MEMORY: &str = "every count totals work items this node already holds in memory";

/// One question a node holds about its domain: what it reads, when that reading settles it, and
/// whether it releases what it waits for.
struct DomainQuestion<'a, Read, Settled> {
    domain: &'a DomainName,
    acknowledgements: DomainAcknowledgements,
    flush: FlushDemand,
    read: Read,
    settled: Settled,
}

impl Runtime {
    /// The newest runtime revision this run of the node applied, if it applied any.
    pub(crate) fn latest_applied_runtime_revision(&self) -> Option<u64> {
        self.inner.applied_runtime_revisions.borrow().latest()
    }

    /// Resolves once this run of the node applied `revision` or a later one.
    pub(crate) async fn wait_until_applied(&self, revision: u64) {
        let mut applied = self.inner.applied_runtime_revisions.subscribe();
        loop {
            nervix_primitives::task::consume_budget().await;
            if applied
                .borrow_and_update()
                .latest()
                .is_some_and(|latest| latest >= revision)
            {
                return;
            }
            if applied.changed().await.is_err() {
                // The runtime owns the sender for as long as it lives, and `self` keeps it alive.
                return std::future::pending().await;
            }
        }
    }

    /// Drains this node's part of a paused domain once it applied `revision`, a state that
    /// includes the pause, and announces each new reading to `progress` until the coordinator
    /// withdraws the question. The part drained when no ingestor admits, no generator produces, no
    /// acknowledgement root is unresolved and no emitter holds a message. While the node holds any
    /// work of the domain it pushes the work on with force flushes, the work that reaches it after
    /// its part drained included. First it ends the ordering key of each of `ending_orderings`
    /// that runs here, whose key the change that paused the domain replaces: their branches release
    /// what they hold, in that key's order, while the rest of the domain still carries it on.
    pub(crate) async fn drain_paused_domain(
        &self,
        domain: &DomainName,
        revision: u64,
        ending_orderings: &[nervix_models::ReordererName],
        mut progress: impl FnMut(DomainDrainStatus),
    ) -> Infallible {
        self.wait_until_applied(revision).await;
        self.end_held_row_orderings(domain, ending_orderings);
        loop {
            nervix_primitives::task::consume_budget().await;
            // No reading settles a standing question, so its hold ends only when the coordinator
            // withdraws it.
            self.hold_domain_question(
                DomainQuestion {
                    domain,
                    acknowledgements: DomainAcknowledgements::Every,
                    flush: FlushDemand::WhileHolding,
                    read: |runtime: &Self| runtime.domain_drain_status(domain),
                    settled: |_: &DomainDrainStatus| false,
                },
                &mut progress,
            )
            .await;
        }
    }

    /// Ends the ordering key of every unit on this node of each reorderer of `reorderers` in
    /// `domain`. Each of their branches releases the rows it holds in the order of that key, and
    /// every row that reaches it later at once, until the change replaces the unit or the domain
    /// runs on without it.
    fn end_held_row_orderings(
        &self,
        domain: &DomainName,
        reorderers: &[nervix_models::ReordererName],
    ) {
        if reorderers.is_empty() {
            return;
        }
        let mut ending = BTreeSet::new();
        for reorderer in reorderers {
            ending.insert(ModelName::from(reorderer));
        }
        let Some(execution) = self.inner.executions.get(domain) else {
            return;
        };
        for (owner, task) in &execution.node_tasks {
            if owner.node.kind == ModelKind::Reorderer && ending.contains(&owner.node.identifier) {
                task.end_held_row_ordering();
            }
        }
    }

    /// Takes back every end of a held-row key in `domain`'s units on this node: the domain runs
    /// on, and a change that ends a key applies by replacing the units it ends it for, so a unit
    /// still here whose key ended belongs to a change that never applied.
    pub(super) fn continue_held_row_orderings(&self, domain: &DomainName) {
        let Some(execution) = self.inner.executions.get(domain) else {
            return;
        };
        for (owner, task) in &execution.node_tasks {
            if owner.node.kind == ModelKind::Reorderer {
                task.continue_held_row_ordering();
            }
        }
    }

    /// The first step of a backup cut's drain: announces this node's admitted work of the domain
    /// to `progress` until the coordinator withdraws the question, releasing what the node holds
    /// meanwhile.
    pub(crate) async fn drain_domain_for_cut(
        &self,
        domain: &DomainName,
        mut progress: impl FnMut(LocalDomainDrainStatus),
    ) -> Infallible {
        loop {
            nervix_primitives::task::consume_budget().await;
            // No reading settles a standing question, so its hold ends only when the coordinator
            // withdraws it.
            self.hold_domain_question(
                DomainQuestion {
                    domain,
                    acknowledgements: DomainAcknowledgements::ExceptParked,
                    flush: FlushDemand::WhileHolding,
                    read: |runtime: &Self| runtime.local_domain_drain_status(domain),
                    settled: |_: &LocalDomainDrainStatus| false,
                },
                &mut progress,
            )
            .await;
        }
    }

    /// The second step of a backup cut's drain: starts the force-flush generation that confirms
    /// nothing is still moving, and answers once that generation finished on this node, or as
    /// soon as it holds admitted work again, which the coordinator reads as work that moved.
    pub(crate) async fn confirm_domain_cut_flush(
        &self,
        domain: &DomainName,
        progress: impl FnMut(LocalDomainDrainStatus),
    ) -> LocalDomainDrainStatus {
        self.force_flush_domain(domain);
        self.settle_domain_cut_flushes(domain, progress).await
    }

    /// The last step of a backup cut's drain: answers with this node's view once no force-flush
    /// generation is running on it, at once in the usual case, or as soon as it holds admitted
    /// work again, which the coordinator reads as work that moved.
    pub(crate) async fn settle_domain_cut_flushes(
        &self,
        domain: &DomainName,
        progress: impl FnMut(LocalDomainDrainStatus),
    ) -> LocalDomainDrainStatus {
        self.hold_domain_question(
            DomainQuestion {
                domain,
                acknowledgements: DomainAcknowledgements::ExceptParked,
                flush: FlushDemand::None,
                read: |runtime: &Self| runtime.local_domain_drain_status(domain),
                settled: |status: &LocalDomainDrainStatus| {
                    status.force_flush_obligations == 0 || status.holds_admitted_work()
                },
            },
            progress,
        )
        .await
    }

    /// Reads the domain until `question` settles, registered with every owner of its work so that
    /// work leaving wakes the next read. Dropping the future removes every registration.
    async fn hold_domain_question<Status, Read, Settled>(
        &self,
        question: DomainQuestion<'_, Read, Settled>,
        mut progress: impl FnMut(Status),
    ) -> Status
    where
        Status: Clone + PartialEq,
        Read: Fn(&Self) -> Status,
        Settled: Fn(&Status) -> bool,
    {
        let DomainQuestion {
            domain,
            acknowledgements,
            flush,
            read,
            settled,
        } = question;
        let mut installed = self.inner.applied_runtime_revisions.subscribe();
        let mut previous = None::<Status>;
        loop {
            nervix_primitives::task::consume_budget().await;
            installed.borrow_and_update();
            // An emitter task registers its status and confirmation counts once it runs, which can
            // follow the revision that started it, so the question registers afresh when one does.
            let mut emitters_changed = std::pin::pin!(self.inner.emitter_registrations.notified());
            let owners = self.domain_drain_owners(domain);
            let flush_completions = owners
                .flushes
                .as_ref()
                .map(|flushes| flushes.observe_completions());
            let counts = owners
                .counters
                .iter()
                .map(|counters| counters.admitted_count())
                .chain(
                    owners
                        .acks
                        .iter()
                        .map(|acks| acks.drain_count(acknowledgements.keeps_parked_work())),
                )
                .chain(
                    owners
                        .relays
                        .iter()
                        .map(|relay| relay.transit().drain_count()),
                )
                .chain(
                    owners
                        .generators
                        .iter()
                        .map(|generators| generators.as_ref()),
                )
                .chain(
                    owners
                        .emitter_messages
                        .iter()
                        .map(|messages| messages.drain_count()),
                )
                .chain(
                    owners
                        .emitter_confirmations
                        .iter()
                        .map(|confirmations| confirmations.as_ref()),
                )
                .map(DrainCount::observe)
                .collect::<Vec<_>>();
            let consumer_releases = owners
                .relays
                .iter()
                .flat_map(|relay| {
                    let consumers = relay.consumers();
                    [
                        consumers.attached_runtime_consumers.observe_releases(),
                        consumers.detached_runtime_consumers.observe_releases(),
                    ]
                })
                .collect::<Vec<_>>();
            let mut last_flush = None::<DomainMotion>;
            loop {
                nervix_primitives::task::consume_budget().await;
                let mut changed = counts
                    .iter()
                    .map(|count| count.signal().notified())
                    .chain(
                        consumer_releases
                            .iter()
                            .map(|releases| releases.signal().notified()),
                    )
                    .chain(
                        flush_completions
                            .iter()
                            .map(|completions| completions.signal().notified()),
                    )
                    .chain(
                        owners
                            .ingestors
                            .iter()
                            .map(|control| control.changed.notified()),
                    )
                    .chain(
                        owners
                            .emitter_statuses
                            .iter()
                            .map(|status| status.retry_ended()),
                    )
                    .collect::<FuturesUnordered<_>>();
                // Pair each notification with its owner's read-modify-write before the reading. A
                // release that already happened is visible to it, or its publisher sees the
                // registration and wakes the wait.
                for count in &counts {
                    count.synchronize();
                }
                for releases in &consumer_releases {
                    releases.synchronize();
                }
                let status = read(self);
                if settled(&status) {
                    return status;
                }
                if flush == FlushDemand::WhileHolding
                    && let Some(flushes) = &owners.flushes
                {
                    let motion = owners.motion(acknowledgements);
                    if motion.holds_work()
                        && last_flush
                            .as_ref()
                            .is_none_or(|before| motion.progressed_since(before))
                        && flushes.request_for_drain()
                    {
                        tracing::trace!(%domain, "a domain drain requested a force flush");
                        last_flush = Some(motion);
                    }
                }
                if previous.as_ref() != Some(&status) {
                    progress(status.clone());
                    previous = Some(status);
                }
                nervix_primitives::select! {
                    _ = installed.changed() => break,
                    () = emitters_changed.as_mut() => break,
                    Some(()) = changed.next(), if !changed.is_empty() => {}
                }
            }
        }
    }

    /// Every owner of `domain`'s work on this node, as the node holds them now.
    fn domain_drain_owners(&self, domain: &DomainName) -> DomainDrainOwners {
        let mut owners = DomainDrainOwners {
            acks: self
                .inner
                .in_flight_by_domain
                .get(domain)
                .map(|acks| acks.value().clone()),
            generators: self
                .inner
                .generator_activity_by_domain
                .get(domain)
                .map(|generators| generators.value().clone()),
            // A domain without a force-flush coordinator has no participant on this node to flush.
            // A participant creates the coordinator as a revision starts it, and the question then
            // registers afresh.
            flushes: self
                .inner
                .force_flush_by_domain
                .get(domain)
                .map(|flushes| flushes.value().clone()),
            ..DomainDrainOwners::default()
        };
        for counters in self.inner.node_quiesce_counters.iter() {
            if &counters.key().entity.domain == domain {
                owners.counters.push(counters.value().clone());
            }
        }
        for fanout in self.inner.relay_boundary_fanouts.iter() {
            if &fanout.key().domain == domain {
                owners.relays.push(fanout.value().clone());
            }
        }
        for messages in self.inner.emitter_buffers.iter() {
            if &messages.key().entity.domain == domain {
                owners.emitter_messages.push(messages.value().clone());
            }
        }
        for confirmations in self.inner.emitter_confirmation_waits.iter() {
            if &confirmations.key().entity.domain == domain {
                owners
                    .emitter_confirmations
                    .push(confirmations.value().clone());
            }
        }
        for status in self.inner.emitter_statuses.iter() {
            if &status.key().entity.domain == domain {
                owners.emitter_statuses.push(status.value().clone());
            }
        }
        for control in self.inner.ingestor_quiescence.iter() {
            if &control.key().entity.domain == domain {
                owners.ingestors.push(control.value().clone());
            }
        }
        owners
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use nervix_primitives::sync::watch;

    use super::*;

    /// Waits for the reading the question announces after `seen` readings.
    async fn next_reading(
        readings: &mut watch::Receiver<Vec<LocalDomainDrainStatus>>,
        seen: usize,
    ) -> LocalDomainDrainStatus {
        let announced = readings
            .wait_for(|announced| announced.len() > seen)
            .await
            .assured("the question keeps its announcing sender until it is withdrawn");
        announced[seen].clone()
    }

    /// A backup cut confirms a quiet domain with a generation of its own. A quiet step that also
    /// requested one from a node holding no admitted work would make a participant that took that
    /// generation re-read a parked message's dependency for it, and then again for the
    /// confirmation, so the slow read held the cut twice.
    #[nervix_primitives::test]
    async fn a_quiet_step_requests_no_generation_from_a_node_holding_no_admitted_work() {
        let runtime = Runtime::default();
        let domain = domain("default");
        let counters = runtime.node_quiesce_counters(
            &domain,
            NodeRef::new(ModelKind::Junction, named::<ModelName>("wait_for_state")),
        );
        let mut participant = runtime.force_flush_participant(&domain, counters);
        let (announced, mut readings) = watch::channel(Vec::new());
        let asking = runtime.clone();
        let asked = domain.clone();
        let question = nervix_primitives::task::spawn(async move {
            asking
                .drain_domain_for_cut(&asked, |status| {
                    announced.send_modify(|announced| announced.push(status));
                })
                .await
        });

        // The question decides about a flush before it announces the reading it decided on.
        let status = next_reading(&mut readings, 0).await;
        assert!(!status.holds_admitted_work());
        assert_eq!(status.force_flush_obligations, 0);
        assert!(
            participant
                .pending_completion()
                .assured("the participant stays registered while the test holds it")
                .is_none(),
            "a node holding no admitted work requested a force-flush generation"
        );
        question.abort();
    }

    /// While its node holds admitted work, the quiet step starts one generation, none while that
    /// one runs, and another once the generation finished and work moved since it was requested.
    #[nervix_primitives::test]
    async fn a_quiet_step_requests_a_generation_at_a_time_while_its_node_holds_admitted_work() {
        let runtime = Runtime::default();
        let domain = domain("default");
        let counters = runtime.node_quiesce_counters(
            &domain,
            NodeRef::new(ModelKind::Junction, named::<ModelName>("route_orders")),
        );
        let mut participant = runtime.force_flush_participant(&domain, counters.clone());
        counters.admit(2);
        let (announced, mut readings) = watch::channel(Vec::new());
        let asking = runtime.clone();
        let asked = domain.clone();
        let question = nervix_primitives::task::spawn(async move {
            asking
                .drain_domain_for_cut(&asked, |status| {
                    announced.send_modify(|announced| announced.push(status));
                })
                .await
        });

        let first = next_reading(&mut readings, 0).await;
        assert!(first.holds_admitted_work());
        let completion = participant
            .pending_completion()
            .assured("the participant stays registered while the test holds it")
            .assured("a node holding admitted work requested a force-flush generation");

        // Work that moves while the generation runs requests no other.
        counters.withdraw_admitted(1);
        let moved = next_reading(&mut readings, 1).await;
        assert_eq!(moved.node_work_items, 1);
        assert_eq!(moved.force_flush_obligations, 1);
        assert!(
            participant
                .pending_completion()
                .assured("the participant stays registered while the test holds it")
                .is_none(),
            "the quiet step requested another generation while one was in flight"
        );

        // Once the generation finished, the work that moved since its request earns another.
        assert!(completion.complete());
        let finished = next_reading(&mut readings, 2).await;
        assert_eq!(finished.force_flush_obligations, 0);
        let next = participant
            .pending_completion()
            .assured("the participant stays registered while the test holds it");
        assert!(
            next.is_some(),
            "the quiet step requested no generation after work moved"
        );
        counters.withdraw_admitted(1);
        question.abort();
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod shuttle_tests;
