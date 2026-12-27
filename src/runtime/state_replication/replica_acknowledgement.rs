//! Layer: data plane.
//! Owns: telling an owner which copies its replica holds, and holding those confirmations while a
//! forced takeover selects the unit's saved copies.
//! May depend on: the interconnect dispatcher, membership, the durable state store, and the exact
//! recovery transition and round that open or close a unit's confirmation gate.
//! Must not know: how copies are fetched or selected, what a copy holds, what the owner does with
//! a confirmation, or the readiness protocol.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "a replica acknowledges every copy it takes from its owner"
    )
)]

use std::future::Future;

use nervix_models::{CheckpointLineage, CheckpointRevision};
use nervix_primitives::sync::{OwnedSemaphorePermit, Semaphore};

use super::*;
use crate::runtime::{relay_interaction::wait_for_shutdown, remote_dispatch::RemoteDispatchError};

#[cfg(all(test, feature = "testing"))]
#[path = "replica_acknowledgement_tests.rs"]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "replica_acknowledgement_shuttle_tests.rs"]
mod shuttle_tests;

// A preparation takes every permit before it reads its first copy. Once it changes the phase,
// no acknowledgement from the former owner can start until the preparation is discarded.
// A permit remains held through dispatch. The test-only send pause occurs before a permit.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the fixed permit pool lets one preparation wait for every in-flight \
                  confirmation; queued confirmations cannot bypass it"
    )
)]
const ACKNOWLEDGEMENT_PERMITS: u32 = 65_536;

#[derive(Default)]
pub(in crate::runtime) struct ReplicaAcknowledgementGates {
    units: DashMap<DomainNodeUnitRef, StdArc<ReplicaAcknowledgementGate>, RandomState>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct PendingRecovery {
    request: nervix_interconnect::PrepareForcedOwnershipRecoveryRequest,
    round: (u64, u64),
    identity: ForcedRuntimeStateRecoveryIdentity,
    source: ClusterNodeName,
    source_lineage: CheckpointLineage,
    destination_incarnation: ClusterNodeIncarnation,
    base_schedule_fingerprint: [u8; 32],
    target_schedule_fingerprint: [u8; 32],
}

impl PendingRecovery {
    fn of(
        request: &nervix_interconnect::PrepareForcedOwnershipRecoveryRequest,
        source_lineage: CheckpointLineage,
    ) -> Self {
        let entity = request.entity.in_domain(&request.domain);
        let transition = ForcedRuntimeStateRecoveryTransition::from_request(request, &entity);
        Self {
            request: request.clone(),
            round: super::preparation::forced_recovery_round_order(&request.round),
            identity: transition.identity(),
            source: request.source.clone(),
            source_lineage,
            destination_incarnation: request.destination_incarnation,
            base_schedule_fingerprint: request.base_schedule_fingerprint,
            target_schedule_fingerprint: request.target_schedule_fingerprint,
        }
    }

    fn matches(&self, transition: &ForcedRuntimeStateRecoveryTransition<'_>) -> bool {
        self.identity.matches(transition)
            && self.destination_incarnation == transition.destination_incarnation
            && self.target_schedule_fingerprint == transition.target_schedule_fingerprint
    }

    fn matches_request(
        &self,
        request: &nervix_interconnect::PrepareForcedOwnershipRecoveryRequest,
    ) -> bool {
        self == &Self::of(request, self.source_lineage)
    }
}

#[derive(Debug, Clone, Default)]
struct AcknowledgementPhase {
    epoch: u64,
    preparing: Option<PendingRecovery>,
    /// An old replica task may still hold a former owner's history while later placements are
    /// installed. Keep the highest fenced history per owner name. A return to that name in a
    /// later history may acknowledge normally.
    installed: Vec<(ClusterNodeName, CheckpointLineage)>,
}

impl AcknowledgementPhase {
    fn advance(&mut self) {
        self.epoch = self
            .epoch
            .checked_add(1)
            .assured("one runtime changes a unit's recovery gate fewer than 2^64 times");
    }
}

pub(super) struct ReplicaAcknowledgementGate {
    permits: StdArc<Semaphore>,
    phase: watch::Sender<AcknowledgementPhase>,
}

impl ReplicaAcknowledgementGate {
    fn new() -> Self {
        Self {
            permits: StdArc::new(Semaphore::new(
                usize::try_from(ACKNOWLEDGEMENT_PERMITS)
                    .assured("the acknowledgement permit count fits usize"),
            )),
            phase: watch::channel(AcknowledgementPhase::default()).0,
        }
    }

    pub(super) async fn permit_for(
        &self,
        owner: &ClusterNodeName,
        lineage: CheckpointLineage,
        starting_epoch: u64,
    ) -> Option<(OwnedSemaphorePermit, bool)> {
        let mut phase = self.phase.subscribe();
        let mut changed = false;
        loop {
            let permit = self
                .permits
                .clone()
                .acquire_owned()
                .await
                .assured("the acknowledgement gate never closes its permits");
            let (installed, preparing, epoch) = {
                let state = phase.borrow_and_update();
                (
                    state
                        .installed
                        .iter()
                        .any(|(source, history)| source == owner && lineage <= *history),
                    state.preparing.is_some(),
                    state.epoch,
                )
            };
            changed |= epoch != starting_epoch;
            if installed {
                return None;
            }
            if preparing {
                changed = true;
                drop(permit);
                phase
                    .changed()
                    .await
                    .assured("the runtime retains the acknowledgement gate");
            } else {
                return Some((permit, changed));
            }
        }
    }

    fn discard(&self, request: &nervix_interconnect::PrepareForcedOwnershipRecoveryRequest) {
        self.phase.send_if_modified(|phase| {
            if phase
                .preparing
                .as_ref()
                .is_some_and(|current| current.matches_request(request))
            {
                phase.preparing = None;
                phase.advance();
                true
            } else {
                false
            }
        });
    }

    fn installed(&self, transition: &ForcedRuntimeStateRecoveryTransition<'_>) {
        self.install_if(|current| current.matches(transition));
    }

    fn installed_for_schedule(
        &self,
        operation_id: &str,
        source: &ClusterNodeName,
        destination: &ClusterNodeName,
        entity: &DomainNodeRef,
        unit: Unit,
        target_schedule_fingerprint: [u8; 32],
    ) {
        self.install_if(|current| {
            current.matches(&ForcedRuntimeStateRecoveryTransition {
                operation_id,
                source,
                destination,
                destination_incarnation: current.destination_incarnation,
                entity,
                unit,
                target_schedule_fingerprint,
            })
        });
    }

    /// A restarted participant first restores its durable hold, then installs the schedule.
    /// The base still needs the hold; a committed takeover fences that owner's old history. A
    /// different change that kept the owner invalidates the attempt and releases the hold.
    fn resolved_by_schedule(&self, primary: Option<&ClusterNodeName>, fingerprint: [u8; 32]) {
        self.phase.send_if_modified(|phase| {
            let Some(current) = phase.preparing.as_ref() else {
                return false;
            };
            if primary != Some(&current.source) {
                let fenced = (current.source.clone(), current.source_lineage);
                if let Some((_, latest)) = phase
                    .installed
                    .iter_mut()
                    .find(|(source, _)| source == &fenced.0)
                {
                    *latest = (*latest).max(fenced.1);
                } else {
                    phase.installed.push(fenced);
                }
            } else if fingerprint == current.base_schedule_fingerprint {
                return false;
            }
            phase.preparing = None;
            phase.advance();
            true
        });
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the two callers compare one pending recovery with an exact \
                                   transition or schedule; the predicate only reads that value \
                                   and cannot wait or write")
    )]
    fn install_if(&self, matches: impl Fn(&PendingRecovery) -> bool) {
        self.phase.send_if_modified(|phase| {
            if let Some(current) = phase.preparing.as_ref()
                && matches(current)
            {
                let fenced = (current.source.clone(), current.source_lineage);
                if let Some((_, latest)) = phase
                    .installed
                    .iter_mut()
                    .find(|(source, _)| source == &fenced.0)
                {
                    *latest = (*latest).max(fenced.1);
                } else {
                    phase.installed.push(fenced);
                }
                phase.preparing = None;
                phase.advance();
                true
            } else {
                false
            }
        });
    }
}

impl ReplicaAcknowledgementGates {
    /// Snapshot preparations without retaining map guards across a reconciliation's storage work.
    pub(super) fn pending_recoveries(
        &self,
    ) -> Vec<nervix_interconnect::PrepareForcedOwnershipRecoveryRequest> {
        nervix_primitives::expect_lint!(
            nervix::sync_acquisition,
            "one reconciliation copies pending requests before any asynchronous discard",
            self.units.iter()
        )
        .filter_map(|gate| {
            gate.phase
                .borrow()
                .preparing
                .as_ref()
                .map(|pending| pending.request.clone())
        })
        .collect()
    }

    pub(in crate::runtime) fn restore_acknowledgement_hold(
        &self,
        request: &nervix_interconnect::PrepareForcedOwnershipRecoveryRequest,
        source_lineage: CheckpointLineage,
    ) {
        let unit = DomainNodeUnitRef::new(request.entity.in_domain(&request.domain), request.unit);
        let gate = self.gate(unit);
        gate.phase.send_if_modified(|phase| {
            phase.preparing = Some(PendingRecovery::of(request, source_lineage));
            phase.advance();
            true
        });
    }

    #[cfg(all(test, not(feature = "shuttle"), not(feature = "loom")))]
    pub(super) fn phase_state(
        &self,
        unit: &DomainNodeUnitRef,
        source: &ClusterNodeName,
    ) -> (bool, bool) {
        let Some(gate) = nervix_primitives::expect_lint!(
            nervix::sync_acquisition,
            "one test observation reads a unit's gate without waiting while holding the map guard",
            self.units.get(unit)
        ) else {
            return (false, false);
        };
        let phase = gate.phase.borrow();
        (
            phase.preparing.is_some(),
            phase.installed.iter().any(|(owner, _)| owner == source),
        )
    }

    pub(super) fn gate(&self, unit: DomainNodeUnitRef) -> StdArc<ReplicaAcknowledgementGate> {
        nervix_primitives::expect_lint!(
            nervix::sync_acquisition,
            "one short map entry lookup resolves the shared gate for this confirmation or \
             recovery; no other lock is held",
            self.units.entry(unit)
        )
        .or_insert_with(|| StdArc::new(ReplicaAcknowledgementGate::new()))
        .clone()
    }

    fn finish(&self, unit: &DomainNodeUnitRef, gate: &StdArc<ReplicaAcknowledgementGate>) {
        nervix_primitives::expect_lint!(
            nervix::sync_acquisition,
            "one short removal after a confirmation or transition drops an idle gate only when no \
             other task holds it",
            self.units.remove_if(unit, |_, current| {
                StdArc::ptr_eq(current, gate) && StdArc::strong_count(gate) == 2 && {
                    let phase = gate.phase.borrow();
                    phase.preparing.is_none() && phase.installed.is_empty()
                }
            })
        );
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a forced recovery closes the confirmation gate once for its unit selection"
        )
    )]
    pub(super) async fn begin(
        &self,
        request: &nervix_interconnect::PrepareForcedOwnershipRecoveryRequest,
        rejected: &watch::Sender<(u64, u64)>,
        source_lineage: CheckpointLineage,
        deadline: Instant,
    ) -> OwnershipHandoffResult<()> {
        let recovery = PendingRecovery::of(request, source_lineage);
        let unit = DomainNodeUnitRef::new(request.entity.in_domain(&request.domain), request.unit);
        let gate = self.gate(unit.clone());
        let acquired = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait for in-flight replica confirmations before recovery selection",
            nervix_primitives::time::timeout_at(
                deadline,
                gate.permits
                    .clone()
                    .acquire_many_owned(ACKNOWLEDGEMENT_PERMITS)
            )
        )
        .await;
        let all = match acquired {
            Ok(permit) => permit.assured("the acknowledgement gate never closes its permits"),
            Err(_) => {
                self.finish(&unit, &gate);
                return Err(Report::new(OwnershipHandoffError::BudgetPassed));
            }
        };
        let mut begun = false;
        let mut superseded = None;
        gate.phase.send_if_modified(|phase| {
            if *rejected.borrow() >= recovery.round {
                return false;
            }
            if let Some(current) = phase.preparing.as_ref() {
                // A new leader term fences the previous leader's unpublished decision. A newer
                // attempt in the same term waits for that leader's exact discard instead.
                if recovery.round.0 <= current.round.0 {
                    return false;
                }
                superseded = Some(current.round);
            }
            phase.preparing = Some(recovery.clone());
            phase.advance();
            begun = true;
            true
        });
        drop(all);
        if let Some(round) = superseded {
            rejected.send_if_modified(|latest| {
                if *latest >= round {
                    return false;
                }
                *latest = round;
                true
            });
        }
        if !begun {
            self.finish(&unit, &gate);
            return Err(
                Report::new(OwnershipHandoffError::BudgetPassed).attach_printable(
                    "the forced recovery round ended or another preparation still owns the unit",
                ),
            );
        }
        Ok(())
    }

    pub(super) fn discard(
        &self,
        request: &nervix_interconnect::PrepareForcedOwnershipRecoveryRequest,
    ) {
        let unit = DomainNodeUnitRef::new(request.entity.in_domain(&request.domain), request.unit);
        let gate = nervix_primitives::expect_lint!(
            nervix::sync_acquisition,
            "one discard resolves its unit's gate, then releases the map guard before waking \
             confirmations",
            self.units.get(&unit).map(|gate| gate.clone())
        );
        if let Some(gate) = gate {
            gate.discard(request);
            self.finish(&unit, &gate);
        }
    }

    pub(super) fn installed(&self, transition: &ForcedRuntimeStateRecoveryTransition<'_>) {
        let unit = DomainNodeUnitRef::new(transition.entity.clone(), transition.unit);
        if let Some(gate) = nervix_primitives::expect_lint!(
            nervix::sync_acquisition,
            "one installation resolves its unit's gate and releases the map guard after changing \
             the phase",
            self.units.get(&unit)
        ) {
            gate.installed(transition);
        }
    }

    /// A source replica installs the published schedule without activating the destination's
    /// prepared copies. Its own completed swap fences its old-owner acknowledgements instead.
    pub(in crate::runtime) fn installed_for_revision(&self, revision: &ExecutionRevision) {
        for node in revision.nodes.values() {
            for (unit, scheduled) in &node.units {
                let entity = node.identity().in_domain(&revision.domain);
                let key = DomainNodeUnitRef::new(entity.clone(), *unit);
                if let Some(gate) = nervix_primitives::expect_lint!(
                    nervix::sync_acquisition,
                    "one completed schedule swap checks each moved unit's gate once and retains \
                     no guard across a wait",
                    self.units.get(&key)
                ) {
                    let fingerprint =
                        revision.ownership_target(&NodeUnitRef::new(node.identity(), *unit));
                    if let Some(transition) = scheduled.ownership_transition.as_ref() {
                        gate.installed_for_schedule(
                            &transition.id,
                            &transition.source,
                            &transition.destination,
                            &entity,
                            *unit,
                            fingerprint,
                        );
                    }
                    gate.resolved_by_schedule(
                        scheduled.primary_node.as_ref(),
                        revision.forced_recovery_base(&NodeUnitRef::new(node.identity(), *unit)),
                    );
                }
            }
        }
    }
}

/// The acknowledgement of one copy, on its way from the replica that holds it to the owner of the
/// state.
struct ReplicaAcknowledgement {
    /// The revision of the copy.
    revision: CheckpointRevision,
}

impl ReplicaAcknowledgement {
    /// Send the acknowledgement until the owner takes it.
    ///
    /// `ready` waits while forced recovery has selected copies that an acknowledgement could
    /// invalidate. Before every send, `newest` reads the durable copy again; `ready` also reports
    /// whether a preparation changed since this acknowledgement began, so an ended assignment
    /// sends nothing after that change. `send` gives up when membership drops the
    /// owner. The owner still needs the acknowledgement then: it offers each checkpoint once and
    /// may wait for this answer before it has a newer one to offer. The acknowledgement waits for
    /// `owner_returned`, then sets out again for the revision `newest` names. It names none once
    /// this node copies the state for that owner no more. Membership and recovery phase changes
    /// wake these waits without a polling timer. `stopped` ends a wait; a send already in flight
    /// runs to its end.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies the send to the owner, the wait for its return, the \
                      recovery gate and the read of what the replica holds; each is analysed \
                      where it is written"
        )
    )]
    async fn until_delivered<Sent, Returned, Newest, Ready, Permit>(
        self,
        mut send: impl FnMut(CheckpointRevision, Permit) -> Sent,
        mut owner_returned: impl FnMut() -> Returned,
        mut newest: impl FnMut(CheckpointRevision) -> Newest,
        mut ready: impl FnMut(CheckpointRevision) -> Ready,
        stopped: impl Future<Output = ()>,
    ) -> Result<(), Report<RemoteDispatchError>>
    where
        Sent: Future<Output = Result<(), Report<RemoteDispatchError>>>,
        Returned: Future<Output = ()>,
        Newest: Future<Output = Option<CheckpointRevision>>,
        Ready: Future<Output = Option<(Permit, bool)>>,
    {
        tokio::pin!(stopped);
        let mut revision = self.revision;
        let mut owner_was_away = false;
        loop {
            nervix_primitives::task::consume_budget().await;
            let permit = nervix_primitives::select! {
                biased;
                permit = ready(revision) => permit,
                () = &mut stopped => return Ok(()),
            };
            let Some((permit, recovery_changed)) = permit else {
                return Ok(());
            };
            if let Some(held) = newest(revision).await {
                if held.lineage != revision.lineage {
                    revision = held;
                    drop(permit);
                    continue;
                }
                revision = held;
            } else if recovery_changed || owner_was_away {
                return Ok(());
            }
            let Err(undelivered) = send(revision, permit).await else {
                return Ok(());
            };
            if !matches!(
                undelivered.current_context(),
                RemoteDispatchError::TargetLeft { .. }
            ) {
                return Err(undelivered);
            }
            debug!(
                error = %format_args!("{undelivered:#}"),
                "the acknowledgement of a replicated checkpoint waits until the owner is back"
            );
            nervix_primitives::select! {
                biased;
                () = &mut stopped => return Ok(()),
                () = owner_returned() => {}
            }
            owner_was_away = true;
        }
    }
}

/// Resolves once the replica task `shutdown` belongs to is told to stop.
///
/// The task's own receiver does not see the change here. It finds it at the head of the task's
/// loop, which is where the task ends.
pub(in crate::runtime) async fn replica_told_to_stop(shutdown: &watch::Receiver<bool>) {
    wait_for_shutdown(&mut shutdown.clone()).await;
}

impl Runtime {
    /// Tell `owner` that this replica holds revision `revision` of the state `placement` places.
    /// Returns once the owner took that, or once nothing can tell it any more.
    ///
    /// An owner that membership drops first is told as soon as it is back, of the newest revision
    /// `held` reports by then. It reports none once this node's assignment as a replica of that
    /// owner was replaced. `stopped` resolves when the replica is told to stop, which ends the wait
    /// for an owner that is away.
    ///
    /// Every kind of replicated state is acknowledged here. An acknowledgement that arrives twice
    /// or late changes nothing: the owner keeps the highest revision each replica reported.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies the read of the revision it holds and \
                                   the end of its replica task")
    )]
    pub(in crate::runtime) async fn acknowledge_replica_copy(
        &self,
        owner: &ClusterNodeName,
        placement: &RuntimeStatePlacement,
        revision: CheckpointRevision,
        held: impl Fn() -> Option<CheckpointRevision>,
        stopped: impl Future<Output = ()>,
    ) {
        let Some(dispatcher) = self.inner.remote_dispatcher.load_full() else {
            return;
        };
        let gate = self
            .inner
            .replica_acknowledgement_gates
            .gate(placement.unit_ref());
        let starting_epoch = gate.phase.borrow().epoch;
        let replica = dispatcher.local_node_id();
        let dispatcher_ref = dispatcher.as_ref();
        let gate_ref = gate.as_ref();
        let acknowledged = ReplicaAcknowledgement { revision }
            .until_delivered(
                |revision, permit| async move {
                    let sent = self
                        .send_replica_acknowledgement(dispatcher_ref, owner, placement, revision)
                        .await;
                    drop(permit);
                    sent
                },
                || dispatcher.target_returned(owner),
                |missed| {
                    let held = held();
                    async move { Some(self.newest_durable_copy(missed, held?).await) }
                },
                |revision| async move {
                    // The test-only pause is before the gate, so releasing an injected hold
                    // still cannot send a confirmation while preparation remains pending.
                    self.inner
                        .fault_injection
                        .hold_replica_acknowledgement_if_armed(replica, owner)
                        .await;
                    gate_ref
                        .permit_for(owner, revision.lineage, starting_epoch)
                        .await
                },
                stopped,
            )
            .await;
        if let Err(error) = acknowledged {
            warn!(
                destination = %owner,
                %placement,
                error = %format_args!("{error:#}"),
                "failed to acknowledge replicated runtime state checkpoint"
            );
        }
        self.inner
            .replica_acknowledgement_gates
            .finish(&placement.unit_ref(), &gate);
    }

    /// Send one acknowledgement for as long as membership keeps the owner.
    async fn send_replica_acknowledgement(
        &self,
        dispatcher: &RemoteDispatcher,
        owner: &ClusterNodeName,
        placement: &RuntimeStatePlacement,
        revision: CheckpointRevision,
    ) -> Result<(), Report<RemoteDispatchError>> {
        let replica = dispatcher.local_node_id();
        let sent = dispatcher
            .dispatch(
                owner,
                Envelope::Control(nervix_interconnect::ControlEnvelope::StateReplicationAck(
                    nervix_interconnect::StateReplicationAck {
                        placement: placement.to_remote(),
                        lineage: revision.lineage,
                        lsm: revision.lsm,
                    },
                )),
            )
            .await;
        if sent.is_err() {
            self.inner
                .fault_injection
                .observe_undelivered_replica_acknowledgement(replica, owner);
        }
        sent
    }

    /// The revision to acknowledge once the owner that missed `missed` is back: `held`, what this
    /// replica holds by then, when that is newer, and `missed` otherwise.
    ///
    /// An acknowledgement promises that the copy survives this node. A replica can hold a branch
    /// lifecycle it read from its store before a synchronization covered it, so stable storage
    /// confirms a newer revision first. Where it does not, `missed` stands, which was already
    /// durable when it first set out.
    async fn newest_durable_copy(
        &self,
        missed: CheckpointRevision,
        held: CheckpointRevision,
    ) -> CheckpointRevision {
        if held <= missed {
            return missed;
        }
        let Some(store) = self.inner.state_store.as_ref() else {
            return held;
        };
        if let Err(error) = store.synchronize().await {
            warn!(
                error = %format_args!("{error:#}"),
                "acknowledging an older replicated checkpoint, as stable storage did not confirm \
                 the newest one"
            );
            return missed;
        }
        held
    }
}
