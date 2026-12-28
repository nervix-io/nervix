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
use nervix_interconnect::{
    EntityDrainRequest, EntityDrainStep, RemoteOperationFailure, RemoteOperationSubject,
};

use super::*;
use crate::runtime_drain_count::DrainCountObserver;

mod planned_holds;

#[derive(Default)]
struct DrainOwners {
    /// The controls of the held ingestors, which count the reads they have yet to finish.
    ingestors: Vec<Arc<IngestorQuiesceControl>>,
    counters: Vec<Arc<NodeQuiesceCounters>>,
    /// The WASM processor units among them whose guests this step of the drain waits for. Only a
    /// planned move does, in the steps that read what its units hold.
    guest_units: Vec<Arc<NodeQuiesceCounters>>,
    roots: Vec<Arc<AckRootTracker>>,
    /// What the relays hold in transit on this node, and the relays whose readers free room.
    transits: Vec<Arc<RelayTransit>>,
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
        for control in &self.ingestors {
            counts.push(control.reads_underway().observe());
            if purpose == EntityGatePurpose::DepartingIngestorUnits {
                counts.push(control.subscriptions_underway().observe());
            }
        }
        for counters in &self.counters {
            counts.push(counters.drain_count(purpose).observe());
            if !purpose.keeps_parked_work() {
                counts.push(counters.admitted_count().observe());
            }
        }
        for unit in &self.guest_units {
            counts.push(unit.unflushed_guest_count().observe());
        }
        for roots in &self.roots {
            counts.push(roots.drain_count(purpose.keeps_parked_work()).observe());
        }
        for transit in &self.transits {
            counts.push(transit.drain_count().observe());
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
                .transits
                .iter()
                .map(|transit| transit.drain_progress())
                .collect(),
            buffered_admissions: self
                .counters
                .iter()
                .map(|counter| counter.buffered_admissions())
                .sum(),
        }
    }

    /// Asks the units to flush whose WASM guest took input in since its last flush, unless they owe
    /// one already.
    ///
    /// The domain's next flush starts only once every participant answered the last one, and an
    /// emitter whose destination is down keeps that open. So these units are asked on their own. A
    /// unit owes its flush until its guests count as flushed, so a unit that owes none and still
    /// counts such a guest took that input in after its last flush.
    fn flush_waiting_guests(&self, flushes: &DomainForceFlush) {
        let mut waiting = Vec::new();
        for unit in &self.guest_units {
            if unit.unflushed_guests() != 0 && unit.force_flush_obligations() == 0 {
                waiting.push(unit.clone());
            }
        }
        if !waiting.is_empty() {
            flushes.request_for_units(&waiting);
        }
    }
}

impl Runtime {
    /// Binds the request to the already held scope before the transport releases the request.
    pub(crate) fn entity_drain(
        &self,
        request: &EntityDrainRequest,
    ) -> Result<HeldEntityDrain, RemoteOperationFailure> {
        // The question's own identity ends with the exchange that carried it here.
        let EntityDrainRequest {
            coordination: _,
            operation: held_for,
            domain,
            step,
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

    /// Drives a registered gate until its drain reached the asked step or its owner ends the hold.
    /// Dropping this future removes all registrations immediately. It does not end the gate itself.
    /// The caller supplies its existing authority check before each observation.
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
        let remote_failure = |error: EntityGateOperationError| {
            error.as_remote_failure(RemoteOperationSubject::Domain {
                domain: domain.clone(),
            })
        };
        let purpose = scope.purpose;
        require_authority(purpose, held_for, domain)?;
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
            let owners = self.entity_drain_owners(&scope, *step);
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
                let status = {
                    let current = self.inner.entity_gate_holds.get(held_for);
                    let Some(current) = current.filter(|entry| {
                        Arc::ptr_eq(entry.value(), operation) && !entry.has_ended()
                    }) else {
                        return Err(remote_failure(EntityGateOperationError::LeaseEnded {
                            held_for: held_for.clone(),
                        }));
                    };
                    // Holding the registry entry joins the drained observation to the freeze
                    // and take-up of this exact lease while its release waits for the entry.
                    self.read_held_entity_gate(held_for, current.value(), *step)
                        .map_err(|error| remote_failure(error.current_context().clone()))?
                };
                if status.is_drained() {
                    tracing::trace!(%domain, %held_for, ?step, "entity gate drained");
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
                if let Some(flushes) = &flushes {
                    owners.flush_waiting_guests(flushes);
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

    fn entity_drain_owners(&self, scope: &EntityGateScope, step: EntityDrainStep) -> DrainOwners {
        let mut owners = DrainOwners::default();
        if matches!(
            scope.purpose,
            EntityGatePurpose::OwnershipHandoff | EntityGatePurpose::IngestorLayoutChange
        ) {
            let revision = self
                .inner
                .executions
                .get(&scope.domain)
                .map(|execution| execution.revision.clone());
            self.move_relays(
                &scope.domain,
                &scope.relays,
                &scope.targets,
                revision.as_deref(),
            )
            .observe_with(&mut owners.transits, &mut owners.relays);
        } else {
            for relay in scope.relays.iter() {
                let key =
                    DomainNodeRef::node_in(scope.domain.clone(), ModelKind::Relay, relay.clone());
                if let Some(fanout) = self.inner.relay_boundary_fanouts.get(&key) {
                    owners.transits.push(fanout.value().transit().clone());
                    owners.relays.push(fanout.value().clone());
                }
            }
        }
        let units = self.entity_gate_units(&scope.domain, &scope.targets);
        owners.ingestors = self.ingestor_controls_of(&scope.domain, &units);
        owners.counters = self.quiesce_counters_of(&scope.domain, &units);
        let reads_units = match step {
            EntityDrainStep::EmptyRelays => false,
            EntityDrainStep::HandOn | EntityDrainStep::Settle => true,
        };
        if reads_units
            && matches!(
                scope.purpose,
                EntityGatePurpose::OwnershipHandoff | EntityGatePurpose::IngestorLayoutChange
            )
        {
            let mut wasm_units = units.clone();
            wasm_units.retain(|unit| unit.node.kind == ModelKind::WasmProcessor);
            owners.guest_units = self.quiesce_counters_of(&scope.domain, &wasm_units);
        }
        for unit in units {
            let key = DomainNodeUnitRef::new(unit.node.in_domain(&scope.domain), unit.unit);
            if unit.node.kind == ModelKind::Ingestor
                && let Some(roots) = self.inner.in_flight_by_ingestor.get(&key)
            {
                owners.roots.push(roots.value().clone());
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
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "explores the drain beside the tasks that hold its rows"
    )
)]
mod shuttle_tests;
