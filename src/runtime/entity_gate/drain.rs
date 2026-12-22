//! The node that holds an entity gate observes its work and drives its flushes.
//!
//! Layer: data plane.
//! - **Owns.** Registration with the retained owners, progress, and demand for another flush.
//! - **Depends on.** The gate, its work counters, and the domain's force-flush coordinator.
//! - **Must not know.** How the coordinator carries the answer between nodes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        data_plane,
        reason = "only observes the local gate and its runtime owners"
    ),
    nervix::context(
        lifecycle,
        reason = "binds the observation to the exact held gate and its retained work owners"
    )
)]

use futures_util::stream::FuturesUnordered;
use nervix_interconnect::{EntityDrainRequest, RemoteOperationFailure, RemoteOperationSubject};

use super::*;
use crate::runtime_drain_count::DrainCountObserver;

#[derive(Default)]
struct DrainOwners {
    counters: Vec<Arc<NodeQuiesceCounters>>,
    roots: Vec<Arc<AckRootTracker>>,
    relays: Vec<RelayBoundaryFanout>,
}

struct DrainMotion {
    relay_batches: usize,
    node_work: usize,
    acknowledgements: usize,
    relay_transit: Vec<(u64, u64)>,
    /// How often work entered a buffer of the held units that a force flush releases while the
    /// drain observed them, which only rises.
    buffered_admissions: u64,
}

impl DrainMotion {
    fn progressed_since(&self, before: &Self) -> bool {
        // The flush itself briefly counts as node work. A rise in that count alone cannot
        // drive another flush. Work handed on through relays, completed ACKs, and a fall in
        // retained work can leave another participant with work that needs flushing. So can work
        // that entered a buffer after the buffer's flush ran, such as a batch an ingestor hands
        // its route, which leaves every count where it was.
        self.relay_batches != before.relay_batches
            || self.node_work < before.node_work
            || self.acknowledgements < before.acknowledgements
            || self.relay_transit != before.relay_transit
            || self.buffered_admissions != before.buffered_admissions
    }
}

impl DrainOwners {
    /// Registers with every count the drain for `purpose` reads, and with the count on which a unit
    /// announces work that enters one of its buffers.
    fn observe(&self, purpose: EntityGatePurpose) -> Vec<DrainCountObserver<'_>> {
        let mut counts = Vec::new();
        for counters in &self.counters {
            counts.push(counters.drain_count(purpose).observe());
            if !purpose.keeps_parked_work() {
                counts.push(counters.admitted_count().observe());
            }
        }
        for roots in &self.roots {
            counts.push(roots.drain_count(purpose.keeps_parked_work()).observe());
        }
        for relay in &self.relays {
            counts.push(relay.transit().drain_count().observe());
        }
        counts
    }

    fn motion(&self, status: &EntityDrainStatus) -> DrainMotion {
        let obligations: usize = self
            .counters
            .iter()
            .map(|counter| counter.force_flush_obligations())
            .sum();
        DrainMotion {
            relay_batches: status.buffered_relay_batches,
            node_work: nervix_primitives::expect_lint!(
                nervix::clamped_arithmetic,
                "the counts were observed separately and this selects a flush, not a drain verdict",
                status.node_work_items.saturating_sub(obligations)
            ),
            acknowledgements: status.outstanding_acks,
            relay_transit: self
                .relays
                .iter()
                .map(|relay| relay.transit().drain_progress())
                .collect(),
            buffered_admissions: self
                .counters
                .iter()
                .map(|counter| counter.buffered_admissions())
                .sum(),
        }
    }
}

impl Runtime {
    /// Binds the request to the already held scope before the transport releases the request.
    pub(crate) fn entity_drain(
        &self,
        request: &EntityDrainRequest,
    ) -> Result<HeldEntityDrain, RemoteOperationFailure> {
        let EntityDrainRequest {
            operation: held_for,
            domain,
            step,
            ..
        } = request;
        let operation = {
            let Some(hold) = self.inner.entity_gate_holds.get(held_for) else {
                return Err(EntityGateOperationError::NotHeld {
                    held_for: held_for.clone(),
                }
                .as_remote_failure(RemoteOperationSubject::domain(domain)));
            };
            hold.value().clone()
        };
        let scope = operation.scope();
        if &scope.domain != domain {
            return Err(EntityGateOperationError::DomainMismatch {
                held_for: held_for.clone(),
                actual: scope.domain.clone(),
                requested: domain.clone(),
            }
            .as_remote_failure(RemoteOperationSubject::domain(domain)));
        }
        Ok(HeldEntityDrain {
            held_for: held_for.clone(),
            operation,
            step: *step,
        })
    }

    /// Answers one step of a registered gate's drain. [`EntityDrainStep::Drain`] drives the gate
    /// until it drains or its owner ends the hold, and the later steps of a planned move answer
    /// with one reading. Dropping this future removes all registrations immediately. It does not
    /// end the gate itself. The caller supplies its existing authority check before each
    /// observation.
    pub(crate) async fn drain_held_entity_gate(
        &self,
        hold: HeldEntityDrain,
        mut require_authority: impl FnMut(
            EntityGatePurpose,
            &GateOperation,
            &DomainName,
        ) -> Result<(), RemoteOperationFailure>,
        mut progress: impl FnMut(EntityDrainStatus),
    ) -> Result<EntityDrainStatus, RemoteOperationFailure> {
        let HeldEntityDrain {
            held_for,
            operation,
            step,
        } = &hold;
        let scope = operation.scope();
        let domain = &scope.domain;
        let purpose = scope.purpose;
        require_authority(purpose, held_for, domain)?;
        match step {
            EntityDrainStep::Drain => {
                if purpose == EntityGatePurpose::OwnershipHandoff {
                    self.lift_ownership_freeze(held_for, operation);
                }
            }
            EntityDrainStep::Freeze | EntityDrainStep::Confirm => {
                return self.read_registered_entity_gate(&hold);
            }
        }
        let mut installed = self.inner.applied_runtime_revisions.subscribe();
        let mut previous = None;
        loop {
            let flushes = self
                .inner
                .force_flush_by_domain
                .get(domain)
                .map(|flushes| flushes.value().clone());
            let flush_progress = flushes
                .as_ref()
                .map(|flushes| flushes.observe_completions());
            let owners = self.entity_drain_owners(&scope);
            let mut last_flush = None;
            let counts = owners.observe(purpose);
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
            loop {
                nervix_primitives::task::consume_budget().await;
                let ended = operation.lease_changed.notified();
                let flushed = flush_progress
                    .as_ref()
                    .map(|observer| observer.signal().notified());
                let mut changed = counts
                    .iter()
                    .map(|count| count.signal().notified())
                    .chain(
                        consumer_releases
                            .iter()
                            .map(|releases| releases.signal().notified()),
                    )
                    .collect::<FuturesUnordered<_>>();

                require_authority(purpose, held_for, domain)?;
                // Pair each notification with its owner's read-modify-write before taking the
                // ordered snapshot. A release that already happened is visible here, or its
                // publisher can see the registration and wake the wait.
                for count in &counts {
                    count.synchronize();
                }
                for releases in &consumer_releases {
                    releases.synchronize();
                }
                let status = self.read_registered_entity_gate(&hold)?;
                if status.is_drained() {
                    tracing::trace!(%domain, %held_for, "entity gate drained");
                    return Ok(status);
                }
                let motion = owners.motion(&status);
                if last_flush
                    .as_ref()
                    .is_none_or(|before| motion.progressed_since(before))
                    && flushes
                        .as_ref()
                        .is_some_and(|flushes| flushes.request_for_drain())
                {
                    tracing::trace!(%domain, %held_for, "entity gate requested a force flush");
                    last_flush = Some(motion);
                }
                if previous.as_ref() != Some(&status) {
                    tracing::trace!(
                        %domain, %held_for,
                        relay_batches = status.buffered_relay_batches,
                        work_items = status.node_work_items,
                        outstanding_acks = status.outstanding_acks,
                        "entity gate drain made progress"
                    );
                    progress(status.clone());
                    previous = Some(status);
                }

                nervix_primitives::select! {
                    _ = installed.changed() => break,
                    () = ended => {}
                    Some(()) = async {
                        flushed?.await;
                        Some(())
                    } => {}
                    _ = changed.next(), if !changed.is_empty() => {}
                }
            }
        }
    }

    /// Reads the held operation's step once, while the operation stays the one registered for it.
    fn read_registered_entity_gate(
        &self,
        hold: &HeldEntityDrain,
    ) -> Result<EntityDrainStatus, RemoteOperationFailure> {
        let HeldEntityDrain {
            held_for,
            operation,
            step,
        } = hold;
        let remote_failure = |error: &EntityGateOperationError| {
            error.as_remote_failure(RemoteOperationSubject::Domain {
                domain: operation.scope().domain.clone(),
            })
        };
        let current = self.inner.entity_gate_holds.get(held_for);
        let Some(current) =
            current.filter(|entry| Arc::ptr_eq(entry.value(), operation) && !entry.has_ended())
        else {
            return Err(remote_failure(&EntityGateOperationError::LeaseEnded {
                held_for: held_for.clone(),
            }));
        };
        // Holding the registry entry joins the drained observation to the freeze and take-up of
        // this exact lease while its release waits for the entry.
        self.read_held_entity_gate(held_for, current.value(), *step)
            .map_err(|error| remote_failure(error.current_context()))
    }

    /// The owners whose changes can change a reading of `scope`: its relays and units on this
    /// node. A planned move's reading also counts every relay its units read, those only moved
    /// units write among them, which the hold leaves open so the work in them can drain.
    fn entity_drain_owners(&self, scope: &EntityGateScope) -> DrainOwners {
        let mut owners = DrainOwners::default();
        let relays = if scope.purpose == EntityGatePurpose::OwnershipHandoff {
            self.ownership_drain_relays(&scope.domain, &scope.relays, &scope.targets)
        } else {
            scope.relays.to_vec()
        };
        for relay in &relays {
            let key = DomainNodeRef::node_in(scope.domain.clone(), ModelKind::Relay, relay.clone());
            if let Some(fanout) = self.inner.relay_boundary_fanouts.get(&key) {
                owners.relays.push(fanout.value().clone());
            }
        }
        for unit in self.entity_gate_units(&scope.domain, &scope.targets) {
            let key = DomainNodeUnitRef::new(unit.node.in_domain(&scope.domain), unit.unit);
            if let Some(counters) = self.inner.node_quiesce_counters.get(&key) {
                owners.counters.push(counters.value().clone());
            }
            if unit.node.kind == ModelKind::Ingestor
                && let Some(roots) = self.inner.in_flight_by_ingestor.get(&key)
            {
                owners.roots.push(roots.value().clone());
            }
        }
        owners
    }
}
