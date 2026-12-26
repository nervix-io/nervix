//! A replica's acknowledgement to an owner that membership drops and names again, explored under
//! Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The ordering invariants of one acknowledgement: an owner that missed it learns of
//!   the newest copy its replica holds once it is back, however its absence falls, and a replica
//!   that is told to stop never waits on for an owner that is away.
//! - **Depends on.** The production acknowledgement, the owner's production checkpoint replication
//!   and the Shuttle runner of the model harness.
//! - **Must not know.** What a checkpoint holds, the interconnect, or stable storage.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use error_stack::Report;
use meticulous::ResultExt as _;
use nervix_checkpoint_replication::CheckpointReplication;
use nervix_interconnect::{ForcedOwnershipRecoveryRound, PrepareForcedOwnershipRecoveryRequest};
use nervix_model_harness::shuttle::check_interleavings;
use nervix_models::{
    CheckpointLineage, CheckpointRevision, ClusterNodeIncarnation, ClusterNodeName,
    ClusterParameterDuration, ClusterParameterValues, CoordinationIdentity, DomainName, ModelKind,
    ModelName, NodeRef, Unit,
};
use nervix_primitives::{
    sync::{
        CancellationToken, StdArc,
        atomic::{AtomicBool, Ordering},
        watch,
    },
    time::Instant,
};

use super::{
    AcknowledgementPhase, PendingRecovery, ReplicaAcknowledgement, ReplicaAcknowledgementGate,
    ReplicaAcknowledgementGates,
};
use crate::runtime::{
    DomainNodeUnitRef, ForcedRuntimeStateRecoveryTransition, remote_dispatch::RemoteDispatchError,
};

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the whole execution when a model task panics, so no join observes one";

fn owner() -> ClusterNodeName {
    ClusterNodeName::parse("node-1").assured("a literal node name is valid")
}

fn replica() -> ClusterNodeName {
    ClusterNodeName::parse("node-2").assured("a literal node name is valid")
}

fn rev(lsm: u64) -> CheckpointRevision {
    CheckpointRevision::new(CheckpointLineage::new(0), lsm)
}

fn recovery_request() -> PrepareForcedOwnershipRecoveryRequest {
    PrepareForcedOwnershipRecoveryRequest {
        round: ForcedOwnershipRecoveryRound {
            leader_term: 1,
            coordination: CoordinationIdentity::new(owner(), 1, 1),
        },
        recovery_budget: ClusterParameterDuration::try_from(
            ClusterParameterValues::default().forced_recovery_budget(),
        )
        .assured("the default recovery budget fits the request"),
        operation_id: "modelled-recovery".to_owned(),
        source: owner(),
        destination: replica(),
        destination_incarnation: ClusterNodeIncarnation::new(1),
        domain: DomainName::parse("modelled").assured("the domain name is valid"),
        unit: Unit::SINGLE,
        entity: NodeRef::new(
            ModelKind::Deduplicator,
            ModelName::parse("modelled_state").assured("the model name is valid"),
        ),
        base_schedule_fingerprint: [1; 32],
        target_schedule_fingerprint: [2; 32],
    }
}

/// Releasing a preparation and installing it have opposite outcomes for a waiting confirmation.
/// Shuttle covers a release before or after the waiter subscribes to the phase change.
fn a_confirmation_waits_for_the_preparation_resolution(install: bool) {
    shuttle::future::block_on(async {
        let gate = StdArc::new(ReplicaAcknowledgementGate::new());
        let request = recovery_request();
        let recovery = PendingRecovery::of(&request, CheckpointLineage::new(0));
        gate.phase.send_modify(|phase| {
            *phase = AcknowledgementPhase {
                epoch: 1,
                preparing: Some(recovery.clone()),
                installed: Vec::new(),
            };
        });
        let delivered = StdArc::new(AtomicBool::new(false));
        let waiting = nervix_primitives::task::spawn({
            let gate = gate.clone();
            let delivered = delivered.clone();
            async move {
                if gate
                    .permit_for(&owner(), CheckpointLineage::new(0), 1)
                    .await
                    .is_some()
                {
                    delivered.store(true, Ordering::Release);
                }
            }
        });
        let resolving = nervix_primitives::task::spawn({
            let gate = gate.clone();
            async move {
                if install {
                    let entity = request.entity.in_domain(&request.domain);
                    let transition =
                        ForcedRuntimeStateRecoveryTransition::from_request(&request, &entity);
                    gate.installed(&transition);
                } else {
                    gate.discard(&request);
                }
            }
        });
        resolving.await.assured(MODEL_TASK_JOINS);
        waiting.await.assured(MODEL_TASK_JOINS);
        assert_eq!(delivered.load(Ordering::Acquire), !install);
    });
}

#[test]
fn shuttle_discard_wakes_a_waiting_confirmation() {
    check_interleavings(|| a_confirmation_waits_for_the_preparation_resolution(false));
}

#[test]
fn shuttle_installation_ends_a_waiting_confirmation() {
    check_interleavings(|| a_confirmation_waits_for_the_preparation_resolution(true));
}

/// The first checkpoint read may start only after a send that already acquired the unit's permit
/// has finished. A waiting preparation cannot slip past that in-flight confirmation.
#[test]
fn shuttle_preparation_waits_for_an_in_flight_confirmation() {
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let request = recovery_request();
            let unit =
                DomainNodeUnitRef::new(request.entity.in_domain(&request.domain), request.unit);
            let gates = StdArc::new(ReplicaAcknowledgementGates::default());
            let gate = gates.gate(unit);
            let (sending, _) = gate
                .permit_for(&owner(), CheckpointLineage::new(0), 0)
                .await
                .expect("the initial confirmation can set out");
            let rejected = watch::channel((0, 0)).0;
            let started = watch::channel(false).0;
            let prepared = StdArc::new(AtomicBool::new(false));
            let preparing = nervix_primitives::task::spawn({
                let gates = gates.clone();
                let prepared = prepared.clone();
                let started = started.clone();
                async move {
                    started.send_replace(true);
                    gates
                        .begin(
                            &request,
                            &rejected,
                            CheckpointLineage::new(0),
                            Instant::now() + Duration::from_secs(5),
                        )
                        .await
                        .assured("the next preparation begins after the send completes");
                    prepared.store(true, Ordering::Release);
                }
            });
            started
                .subscribe()
                .wait_for(|started| *started)
                .await
                .assured("the preparation task remains present");
            assert!(
                !prepared.load(Ordering::Acquire),
                "checkpoint selection cannot start while an earlier confirmation is in flight"
            );
            drop(sending);
            preparing.await.assured(MODEL_TASK_JOINS);
            assert!(prepared.load(Ordering::Acquire));
        });
    });
}

/// One state's owner and its replica, joined and parted by membership.
struct Link {
    /// What the owner knows its replica to hold.
    ledger: CheckpointReplication,
    /// Whether membership names the owner to the replica.
    owner_is_member: watch::Sender<bool>,
    /// Whether the owner missed an acknowledgement.
    owner_missed_one: AtomicBool,
    /// The newest revision the replica holds.
    held: watch::Sender<u64>,
}

impl Link {
    fn new(owner_is_member: bool) -> StdArc<Self> {
        StdArc::new(Self {
            ledger: CheckpointReplication::new(),
            owner_is_member: watch::channel(owner_is_member).0,
            owner_missed_one: AtomicBool::new(false),
            held: watch::channel(1).0,
        })
    }

    /// Sends an acknowledgement as the interconnect does: it arrives while membership names the
    /// owner and ends once membership does not.
    async fn send(&self, revision: CheckpointRevision) -> Result<(), Report<RemoteDispatchError>> {
        nervix_primitives::task::yield_now().await;
        if !*self.owner_is_member.borrow() {
            self.owner_missed_one.store(true, Ordering::Release);
            return Err(Report::new(RemoteDispatchError::TargetLeft {
                target: owner(),
            }));
        }
        self.ledger.record(&replica(), revision.lsm);
        Ok(())
    }

    /// Resolves once membership names the owner, at once when it does now.
    async fn owner_returned(&self) {
        self.owner_is_member
            .subscribe()
            .wait_for(|member| *member)
            .await
            .assured("the link keeps its membership for as long as the model runs");
    }

    /// Starts with revision 1 as a replica task does, then checks its newest durable copy before
    /// sending until the owner takes a confirmation or `stopped` ends the wait.
    async fn acknowledge(&self, stopped: &CancellationToken) {
        ReplicaAcknowledgement { revision: rev(1) }
            .until_delivered(
                |revision, ()| self.send(revision),
                || self.owner_returned(),
                |missed| async move { Some(missed.max(rev(*self.held.borrow()))) },
                |_revision| async { Some(((), false)) },
                stopped.cancelled(),
            )
            .await
            .assured("this model ends a send only because its owner left");
    }

    fn known_to_the_owner(&self) -> Option<u64> {
        self.ledger
            .with_progress(|progress| progress.held(&replica()))
    }
}

/// Membership drops the owner while its replica acknowledges revision 1, the replica takes
/// revision 2 meanwhile, and membership names the owner again. A commit of the owner waits for the
/// replica to hold revision 1, and only this acknowledgement can tell it. The commit always goes
/// on: an acknowledgement that ended with the owner's absence, or that missed the owner's return,
/// would leave it waiting, which Shuttle reports as a deadlock. An owner that missed the
/// acknowledgement learns of revision 2, the newest its replica holds by then. If no send was
/// missed, the first send may already carry revision 2 because the replica checks its durable
/// copy before sending.
fn an_owner_away_while_its_replica_acknowledges() {
    shuttle::future::block_on(async {
        let link = Link::new(true);
        let committing = nervix_primitives::task::spawn({
            let link = link.clone();
            async move {
                link.ledger
                    .wait_until(|progress| progress.held(&replica()) >= Some(1))
                    .await;
            }
        });
        let membership = nervix_primitives::task::spawn({
            let link = link.clone();
            async move {
                link.owner_is_member.send_replace(false);
                link.held.send_replace(2);
                nervix_primitives::task::yield_now().await;
                link.owner_is_member.send_replace(true);
            }
        });
        let acknowledging = nervix_primitives::task::spawn({
            let link = link.clone();
            async move { link.acknowledge(&CancellationToken::new()).await }
        });
        membership.await.assured(MODEL_TASK_JOINS);
        acknowledging.await.assured(MODEL_TASK_JOINS);
        committing.await.assured(MODEL_TASK_JOINS);
        let known = link.known_to_the_owner();
        assert!(
            matches!(known, Some(1 | 2)),
            "the owner learns an actually held revision: {known:?}"
        );
        if link.owner_missed_one.load(Ordering::Acquire) {
            assert_eq!(
                known,
                Some(2),
                "an owner that missed an acknowledgement learns of the newest copy its replica \
                 holds"
            );
        }
    });
}

#[test]
fn shuttle_an_owner_that_missed_an_acknowledgement_learns_of_the_newest_copy_once_it_is_back() {
    check_interleavings(an_owner_away_while_its_replica_acknowledges);
}

/// A replica is told to stop while it acknowledges revision 1 to an owner that is away. The owner
/// comes back at the same time or never does. The acknowledgement always ends: a stop that fell
/// between a send and the wait after it, and went unseen, would leave the replica's task waiting
/// for good, which Shuttle reports as a deadlock.
fn a_stop_while_the_owner_is_away(owner_returns: bool) {
    shuttle::future::block_on(async {
        let link = Link::new(false);
        let stopped = CancellationToken::new();
        let acknowledging = nervix_primitives::task::spawn({
            let link = link.clone();
            let stopped = stopped.clone();
            async move { link.acknowledge(&stopped).await }
        });
        let stopping = nervix_primitives::task::spawn(async move { stopped.cancel() });
        if owner_returns {
            link.owner_is_member.send_replace(true);
        }
        stopping.await.assured(MODEL_TASK_JOINS);
        acknowledging.await.assured(MODEL_TASK_JOINS);
        if !owner_returns {
            assert_eq!(
                link.known_to_the_owner(),
                None,
                "an owner that never came back took nothing"
            );
        }
    });
}

#[test]
fn shuttle_a_stopped_replica_waits_no_longer_for_an_owner_that_never_returns() {
    check_interleavings(|| a_stop_while_the_owner_is_away(false));
}

#[test]
fn shuttle_a_stop_racing_the_return_of_the_owner_ends_the_acknowledgement() {
    check_interleavings(|| a_stop_while_the_owner_is_away(true));
}
