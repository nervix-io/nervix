//! Layer: test harness.
//! Owns: recovery schedule selection, its installation wait and its deadline outcomes.
//! May depend on: the production runtime, current schedule Models and the Shuttle runner.
//! Must not know: checkpoint encoding, connector drivers or state recreation policy.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns focused tests of runtime installation")
)]

use nervix_models::{
    ClusterSchedule, CreateRelay, CreateSchema, DomainStatus, NodeSchedule, ParseAsType,
    RelayParametrization, ResolvedParametrization, ScheduledDomain, SchemaField, SchemaFingerprint,
    SchemaName,
};
use nonzero_ext::nonzero;

use super::*;

struct InstallationFixture {
    domain: DomainName,
    node: NodeRef,
    schedule: ClusterSchedule,
    fingerprint: [u8; 32],
}

impl InstallationFixture {
    fn new() -> Self {
        let domain = domain("recovery_installation");
        let source = named::<ClusterNodeName>("node-1");
        let schema = named::<SchemaName>("event");
        let schema_node = NodeSchedule::new(
            nervix_models::Model::Schema(CreateSchema {
                labels: Default::default(),
                name: schema.clone(),
                fields: vec![SchemaField {
                    name: named("sequence"),
                    ty: ParseAsType::U64,
                    optional: false,
                    sensitive: false,
                }],
            }),
            SchemaFingerprint::from_digest([3; 32]),
        );
        let relay = NodeSchedule::new(
            nervix_models::Model::Relay(CreateRelay {
                labels: Default::default(),
                memory_request: None,
                name: named("events"),
                schema,
                buffer: nonzero!(4usize),
                parametrization: RelayParametrization::unparametrized(),
                materialized_state: None,
            }),
            SchemaFingerprint::from_digest([3; 32]),
        )
        .with_resolved_parametrization(Some(ResolvedParametrization::unparametrized()))
        .placed_on(Some(source.clone()), vec![source]);
        let node = relay.identity();
        let schedule = ScheduledDomain::new(domain.clone(), vec![schema_node, relay], Vec::new());
        let fingerprint = single_unit_forced_recovery_base(&schedule, &node);
        Self {
            domain,
            node,
            schedule: ClusterSchedule::from_iter([schedule]),
            fingerprint,
        }
    }

    #[cfg(not(feature = "shuttle"))]
    fn with_remote_source() -> Self {
        let mut fixture = Self::new();
        let scheduled = fixture
            .schedule
            .domains
            .get_mut(&fixture.domain)
            .expect("the fixture has its scheduled domain");
        scheduled
            .placement
            .unit_mut(&NodeUnitRef::new(
                fixture.node.clone(),
                nervix_models::Unit::SINGLE,
            ))
            .expect("the relay has one unit")
            .assigned_nodes
            .push(named("node-2"));
        fixture.fingerprint = single_unit_forced_recovery_base(scheduled, &fixture.node);
        fixture
    }

    async fn install(&self, runtime: &Runtime) {
        let mut state = unpaced_domain_state(self.domain.as_str());
        state.status = DomainStatus::Stopped;
        runtime
            .apply_cluster_state(
                &named::<ClusterNodeName>("node-2"),
                1,
                &BTreeMap::from([(self.domain.clone(), state)]),
                &BTreeMap::new(),
                &self.schedule,
            )
            .await
            .assured("the complete stopped relay schedule installs without external resources");
    }

    fn request(&self) -> nervix_interconnect::PrepareForcedOwnershipRecoveryRequest {
        nervix_interconnect::PrepareForcedOwnershipRecoveryRequest {
            round: nervix_interconnect::ForcedOwnershipRecoveryRound {
                leader_term: 1,
                coordination: CoordinationIdentity::new(named("node-1"), 1, 1),
            },
            recovery_budget: nervix_models::ClusterParameterDuration::try_from(
                nervix_models::ClusterParameterValues::default().forced_recovery_budget(),
            )
            .expect("the declared recovery default fits the transport value"),
            operation_id: "await-installation".to_owned(),
            source: named("node-1"),
            destination: named("node-2"),
            destination_incarnation: ClusterNodeIncarnation::new(42),
            domain: self.domain.clone(),
            unit: nervix_models::Unit::SINGLE,
            entity: self.node.clone(),
            base_schedule_fingerprint: self.fingerprint,
            target_schedule_fingerprint: self.fingerprint,
        }
    }
}

/// A live replica can be excluded as the takeover destination while it still holds copies for
/// the former owner. It closes its own confirmation gate before another node reads those copies.
#[cfg(not(feature = "shuttle"))]
#[nervix_primitives::test]
async fn a_non_destination_source_holds_confirmations_until_discard_or_installation() {
    let fixture = InstallationFixture::with_remote_source();
    let runtime = Runtime::new();
    let replica = named::<ClusterNodeName>("node-2");
    crate::runtime::test_fixtures::attach_loopback_cluster(&runtime, &replica).await;
    fixture.install(&runtime).await;
    let mut request = fixture.request();
    request.destination = named("node-3");
    let key = DomainNodeUnitRef::new(request.entity.in_domain(&request.domain), request.unit);

    runtime
        .prepare_forced_recovery_source(&request, Instant::now() + Duration::from_secs(5))
        .await
        .expect("the assigned replica holds its confirmations for another destination");
    assert!(
        runtime
            .inner
            .replica_acknowledgement_gates
            .phase_state(&key, &request.source)
            .0
    );
    let gate = runtime
        .inner
        .replica_acknowledgement_gates
        .gate(key.clone());
    let former = request.source.clone();
    let mut waiting_confirmation = nervix_primitives::task::spawn(async move {
        gate.permit_for(&former, nervix_models::CheckpointLineage::new(0), 0)
            .await
    });
    assert!(
        nervix_primitives::time::timeout(Duration::from_millis(100), &mut waiting_confirmation)
            .await
            .is_err(),
        "a source that supplied the preparation cannot confirm a later copy"
    );
    runtime
        .discard_forced_recovery_source(&request)
        .await
        .expect("the source removes its rejected hold");
    let released = nervix_primitives::time::timeout(Duration::from_secs(5), waiting_confirmation)
        .await
        .expect("discard wakes the source's waiting confirmation")
        .expect("the confirmation task succeeds");
    assert!(
        released.is_some(),
        "discard permits the newest confirmation"
    );
    drop(released);
    assert!(
        !runtime
            .inner
            .replica_acknowledgement_gates
            .phase_state(&key, &request.source)
            .0
    );

    let mut target = fixture
        .schedule
        .domain(&fixture.domain)
        .expect("the fixture has its scheduled domain")
        .clone();
    let placed = target
        .placement
        .unit_mut(&NodeUnitRef::new(fixture.node.clone(), request.unit))
        .expect("the relay has one unit");
    placed.primary_node = Some(request.destination.clone());
    placed.assigned_nodes = vec![request.destination.clone(), replica];
    placed.ownership_transition = Some(nervix_models::OwnershipTransition {
        id: request.operation_id.clone(),
        source: request.source.clone(),
        destination: request.destination.clone(),
        state_recovery: nervix_models::OwnershipStateRecoveryOutcome::Unverified,
        resets: Vec::new(),
    });
    request.round.coordination = CoordinationIdentity::new(named("node-1"), 1, 2);
    request.target_schedule_fingerprint = single_unit_target(&target, &fixture.node);
    runtime
        .prepare_forced_recovery_source(&request, Instant::now() + Duration::from_secs(5))
        .await
        .expect("a later round may hold the same source after discard");
    let gate = runtime
        .inner
        .replica_acknowledgement_gates
        .gate(key.clone());
    let former = request.source.clone();
    let mut late_confirmation = nervix_primitives::task::spawn(async move {
        gate.permit_for(&former, nervix_models::CheckpointLineage::new(0), 0)
            .await
    });
    assert!(
        nervix_primitives::time::timeout(Duration::from_millis(100), &mut late_confirmation)
            .await
            .is_err(),
        "the next round holds the former owner's confirmation"
    );
    let revision = ExecutionRevision::from_scheduled(&target)
        .expect("the target relay schedule has an execution revision");
    runtime
        .inner
        .replica_acknowledgement_gates
        .installed_for_revision(&revision);
    assert!(
        nervix_primitives::time::timeout(Duration::from_secs(5), late_confirmation)
            .await
            .expect("schedule installation wakes the old confirmation")
            .expect("the confirmation task succeeds")
            .is_none(),
        "an installed takeover cannot confirm a copy in the former owner's history"
    );
    assert_eq!(
        runtime
            .inner
            .replica_acknowledgement_gates
            .phase_state(&key, &request.source),
        (false, true)
    );
    runtime.shutdown().await;
}

/// A source that answered the coordinator must keep its confirmation hold even if its process
/// restarts before the coordinator decides what to publish.
#[cfg(not(feature = "shuttle"))]
#[nervix_primitives::test]
async fn a_restarted_source_restores_its_pending_confirmation_hold() {
    let fixture = InstallationFixture::with_remote_source();
    let directory = tempfile::tempdir().expect("the source storage directory opens");
    let open = || {
        let db = fjall::Database::builder(directory.path())
            .open()
            .expect("the source database opens");
        Runtime::with_persistence(Some(db), Duration::from_secs(3_600))
            .expect("the source runtime opens persisted state")
    };
    let replica = named::<ClusterNodeName>("node-2");
    let mut request = fixture.request();
    request.destination = named("node-3");
    let key = DomainNodeUnitRef::new(request.entity.in_domain(&request.domain), request.unit);

    let runtime = open();
    crate::runtime::test_fixtures::attach_loopback_cluster(&runtime, &replica).await;
    fixture.install(&runtime).await;
    runtime
        .prepare_forced_recovery_source(&request, Instant::now() + Duration::from_secs(5))
        .await
        .expect("the source durably holds confirmation before answering the coordinator");
    runtime.shutdown().await;
    drop(runtime);

    let restarted = open();
    assert!(
        restarted
            .inner
            .replica_acknowledgement_gates
            .phase_state(&key, &request.source)
            .0,
        "a restart restores the hold before replica tasks can send confirmations"
    );
    crate::runtime::test_fixtures::attach_loopback_cluster(&restarted, &replica).await;
    fixture.install(&restarted).await;
    assert!(
        restarted
            .inner
            .replica_acknowledgement_gates
            .phase_state(&key, &request.source)
            .0,
        "reinstalling the unchanged base schedule keeps the pending hold"
    );
    restarted
        .discard_forced_recovery_source(&request)
        .await
        .expect("discard removes the persisted source hold");
    assert!(
        !restarted
            .inner
            .state_store
            .as_ref()
            .expect("the restarted source keeps its state store")
            .persist_forced_recovery_acknowledgement_hold(
                &request,
                nervix_models::CheckpointLineage::new(0),
                || true,
            )
            .expect("a rejected late preparation is checked under the store barrier"),
        "a cancelled preparation cannot restore a discarded source hold"
    );
    restarted.shutdown().await;
    drop(restarted);

    let after_discard = open();
    assert!(
        !after_discard
            .inner
            .replica_acknowledgement_gates
            .phase_state(&key, &request.source)
            .0,
        "discarded holds do not return on a later restart"
    );
    after_discard.shutdown().await;
}

/// A leader that never published its move cannot leave the former owner's replicas waiting for
/// confirmation forever. The reconciliation barrier makes its unpublished decision obsolete.
#[cfg(not(feature = "shuttle"))]
#[nervix_primitives::test]
async fn a_new_leader_discards_an_unpublished_source_confirmation_hold() {
    let fixture = InstallationFixture::with_remote_source();
    let runtime = Runtime::new();
    let replica = named::<ClusterNodeName>("node-2");
    crate::runtime::test_fixtures::attach_loopback_cluster(&runtime, &replica).await;
    fixture.install(&runtime).await;
    let mut request = fixture.request();
    request.destination = named("node-3");
    let key = DomainNodeUnitRef::new(request.entity.in_domain(&request.domain), request.unit);
    runtime
        .prepare_forced_recovery_source(&request, Instant::now() + Duration::from_secs(5))
        .await
        .expect("the source holds confirmations for the first leader");
    let plan = PlannedClusterRevision::of(&fixture.schedule)
        .expect("the installed schedule has a revision plan");
    let next_leader = CoordinationIdentity::new(named("node-4"), 1, 1);
    assert_eq!(
        runtime
            .reconcile_forced_recovery_acknowledgement_holds(&next_leader, 2, &plan)
            .await
            .expect("the next leader discards the unpublished preparation"),
        1
    );
    assert!(
        !runtime
            .inner
            .replica_acknowledgement_gates
            .phase_state(&key, &request.source)
            .0,
        "the abandoned source hold no longer blocks confirmations"
    );
    let late = runtime
        .prepare_forced_recovery_source(&request, Instant::now() + Duration::from_secs(5))
        .await
        .expect_err("a delayed request from the old leader cannot recreate its hold");
    assert!(late.current_context().is_budget_expiry());
    request.round.leader_term = 2;
    request.round.coordination = next_leader;
    runtime
        .prepare_forced_recovery_source(&request, Instant::now() + Duration::from_secs(5))
        .await
        .expect("a request from the new leader may hold the source");
    runtime
        .discard_forced_recovery_source(&request)
        .await
        .expect("the new request can be discarded");
    runtime.shutdown().await;
}

/// A new term may replace the in-memory gate before its own durable write. Reconciliation must
/// still find the older saved hold so a later restart cannot restore that abandoned round.
#[cfg(not(feature = "shuttle"))]
#[nervix_primitives::test]
async fn a_new_leader_discards_a_replaced_durable_source_hold() {
    let fixture = InstallationFixture::with_remote_source();
    let directory = tempfile::tempdir().expect("the source storage directory opens");
    let db = fjall::Database::builder(directory.path())
        .open()
        .expect("the source database opens");
    let runtime = Runtime::with_persistence(Some(db), Duration::from_secs(3_600))
        .expect("the source runtime opens persisted state");
    let replica = named::<ClusterNodeName>("node-2");
    crate::runtime::test_fixtures::attach_loopback_cluster(&runtime, &replica).await;
    fixture.install(&runtime).await;
    let mut old = fixture.request();
    old.destination = named("node-3");
    runtime
        .prepare_forced_recovery_source(&old, Instant::now() + Duration::from_secs(5))
        .await
        .expect("the old leader saves its source hold");

    let next_leader = CoordinationIdentity::new(named("node-4"), 1, 1);
    let mut current = old.clone();
    current.round.leader_term = 2;
    current.round.coordination = next_leader.clone();
    runtime
        .inner
        .replica_acknowledgement_gates
        .begin(
            &current,
            &runtime.inner.rejected_forced_recovery_round,
            nervix_models::CheckpointLineage::new(0),
            Instant::now() + Duration::from_secs(5),
        )
        .await
        .expect("the new term replaces the in-memory gate before its durable write");
    assert_eq!(
        runtime
            .inner
            .state_store
            .as_ref()
            .expect("the source has a store")
            .forced_recovery_acknowledgement_holds()
            .expect("the saved hold can be read")
            .len(),
        1,
        "the disk still has the old term's hold"
    );
    let plan = PlannedClusterRevision::of(&fixture.schedule)
        .expect("the installed schedule has a revision plan");
    assert_eq!(
        runtime
            .reconcile_forced_recovery_acknowledgement_holds(&next_leader, 2, &plan)
            .await
            .expect("the abandoned saved hold is discarded"),
        1
    );
    assert!(
        runtime
            .inner
            .state_store
            .as_ref()
            .expect("the source has a store")
            .forced_recovery_acknowledgement_holds()
            .expect("the saved holds can be read")
            .is_empty(),
        "a restart cannot restore the old term's hold"
    );
    let key = DomainNodeUnitRef::new(current.entity.in_domain(&current.domain), current.unit);
    assert!(
        runtime
            .inner
            .replica_acknowledgement_gates
            .phase_state(&key, &current.source)
            .0,
        "discarding the older record leaves the new leader's gate intact"
    );
    runtime
        .discard_forced_recovery_source(&current)
        .await
        .expect("the new hold can be discarded");
    runtime.shutdown().await;
}

/// A newly elected leader cannot discard a move that already reached the committed schedule:
/// the participant still needs its hold until it installs that exact move.
#[cfg(not(feature = "shuttle"))]
#[nervix_primitives::test]
async fn a_new_leader_keeps_a_committed_source_confirmation_hold_until_installation() {
    let fixture = InstallationFixture::with_remote_source();
    let runtime = Runtime::new();
    let replica = named::<ClusterNodeName>("node-2");
    crate::runtime::test_fixtures::attach_loopback_cluster(&runtime, &replica).await;
    fixture.install(&runtime).await;
    let mut request = fixture.request();
    request.destination = named("node-3");
    let mut target = fixture
        .schedule
        .domain(&fixture.domain)
        .expect("the fixture has its domain")
        .clone();
    let placed = target
        .placement
        .unit_mut(&NodeUnitRef::new(fixture.node.clone(), request.unit))
        .expect("the relay has one unit");
    placed.primary_node = Some(request.destination.clone());
    placed.assigned_nodes = vec![request.destination.clone(), replica];
    placed.ownership_transition = Some(nervix_models::OwnershipTransition {
        id: request.operation_id.clone(),
        source: request.source.clone(),
        destination: request.destination.clone(),
        state_recovery: nervix_models::OwnershipStateRecoveryOutcome::Complete,
        resets: Vec::new(),
    });
    request.target_schedule_fingerprint = single_unit_target(&target, &fixture.node);
    runtime
        .prepare_forced_recovery_source(&request, Instant::now() + Duration::from_secs(5))
        .await
        .expect("the source holds confirmations before the committed move");
    let plan = PlannedClusterRevision::of(&ClusterSchedule::from_iter([target]))
        .expect("the committed target has a revision plan");
    let next_leader = CoordinationIdentity::new(named("node-4"), 1, 1);
    assert_eq!(
        runtime
            .reconcile_forced_recovery_acknowledgement_holds(&next_leader, 2, &plan)
            .await
            .expect("reconciliation preserves the committed transition"),
        0
    );
    let key = DomainNodeUnitRef::new(request.entity.in_domain(&request.domain), request.unit);
    assert!(
        runtime
            .inner
            .replica_acknowledgement_gates
            .phase_state(&key, &request.source)
            .0,
        "the committed move still needs its hold until installation"
    );
    runtime.shutdown().await;
}

/// Installation also removes the durable hold. If the unit later moves back to the same servers,
/// a restart must not mistake that old preparation for a new one.
#[cfg(not(feature = "shuttle"))]
#[nervix_primitives::test]
async fn an_installed_source_confirmation_hold_does_not_return_after_restart() {
    let fixture = InstallationFixture::with_remote_source();
    let directory = tempfile::tempdir().expect("the source storage directory opens");
    let open = || {
        let db = fjall::Database::builder(directory.path())
            .open()
            .expect("the source database opens");
        Runtime::with_persistence(Some(db), Duration::from_secs(3_600))
            .expect("the source runtime opens persisted state")
    };
    let replica = named::<ClusterNodeName>("node-2");
    let mut request = fixture.request();
    request.destination = named("node-3");
    let runtime = open();
    crate::runtime::test_fixtures::attach_loopback_cluster(&runtime, &replica).await;
    fixture.install(&runtime).await;
    runtime
        .prepare_forced_recovery_source(&request, Instant::now() + Duration::from_secs(5))
        .await
        .expect("the source durably holds the preparation");
    let mut target = fixture
        .schedule
        .domain(&fixture.domain)
        .expect("the fixture has its domain")
        .clone();
    let placed = target
        .placement
        .unit_mut(&NodeUnitRef::new(fixture.node.clone(), request.unit))
        .expect("the relay has one unit");
    placed.primary_node = Some(request.destination.clone());
    placed.assigned_nodes = vec![request.destination.clone(), replica.clone()];
    placed.ownership_transition = Some(nervix_models::OwnershipTransition {
        id: request.operation_id.clone(),
        source: request.source.clone(),
        destination: request.destination.clone(),
        state_recovery: nervix_models::OwnershipStateRecoveryOutcome::Complete,
        resets: Vec::new(),
    });
    let mut state = unpaced_domain_state(fixture.domain.as_str());
    state.status = DomainStatus::Stopped;
    runtime
        .apply_cluster_state(
            &replica,
            2,
            &BTreeMap::from([(fixture.domain.clone(), state)]),
            &BTreeMap::new(),
            &ClusterSchedule::from_iter([target]),
        )
        .await
        .expect("the committed takeover installs on the source");
    assert!(
        runtime
            .inner
            .state_store
            .as_ref()
            .expect("the source has a store")
            .forced_recovery_acknowledgement_holds()
            .expect("the durable holds can be read")
            .is_empty(),
        "installation removes the old source hold from durable storage"
    );
    runtime.shutdown().await;
    drop(runtime);

    let restarted = open();
    let key = DomainNodeUnitRef::new(request.entity.in_domain(&request.domain), request.unit);
    assert!(
        !restarted
            .inner
            .replica_acknowledgement_gates
            .phase_state(&key, &request.source)
            .0,
        "a restart cannot restore the finished hold before a later move back"
    );
    restarted.shutdown().await;
}

/// The takeover destination also survives a restart after it has answered the coordinator with
/// staged copies; an old owner's later copy cannot be confirmed before the decision is installed.
#[cfg(not(feature = "shuttle"))]
#[nervix_primitives::test]
async fn a_restarted_destination_restores_its_pending_confirmation_hold() {
    let fixture = InstallationFixture::new();
    let directory = tempfile::tempdir().expect("the destination storage directory opens");
    let open = || {
        let db = fjall::Database::builder(directory.path())
            .open()
            .expect("the destination database opens");
        Runtime::with_persistence(Some(db), Duration::from_secs(3_600))
            .expect("the destination runtime opens persisted state")
    };
    let destination = named::<ClusterNodeName>("node-2");
    let request = fixture.request();
    let key = DomainNodeUnitRef::new(request.entity.in_domain(&request.domain), request.unit);

    let runtime = open();
    crate::runtime::test_fixtures::attach_loopback_cluster(&runtime, &destination).await;
    fixture.install(&runtime).await;
    runtime
        .prepare_forced_ownership_recovery(request.clone(), Instant::now() + Duration::from_secs(5))
        .await
        .expect("the destination stages its copies and durably holds confirmations");
    runtime.shutdown().await;
    drop(runtime);

    let restarted = open();
    assert!(
        restarted
            .inner
            .replica_acknowledgement_gates
            .phase_state(&key, &request.source)
            .0,
        "the destination restores its hold before replica tasks start"
    );
    crate::runtime::test_fixtures::attach_loopback_cluster(&restarted, &destination).await;
    fixture.install(&restarted).await;
    assert!(
        restarted
            .inner
            .replica_acknowledgement_gates
            .phase_state(&key, &request.source)
            .0,
        "the unchanged base schedule keeps the destination's hold"
    );
    restarted
        .discard_forced_recovery_preparation(request.clone())
        .await
        .expect("discard durably removes the destination's staged copies and hold");
    restarted.shutdown().await;
    drop(restarted);

    let after_discard = open();
    assert!(
        !after_discard
            .inner
            .replica_acknowledgement_gates
            .phase_state(&key, &request.source)
            .0,
        "a discarded destination hold does not return on restart"
    );
    after_discard.shutdown().await;
}

async fn installation_racing_recovery_resolves_the_exact_node() {
    let fixture = InstallationFixture::new();
    let runtime = Runtime::new();
    let waiting_runtime = runtime.clone();
    let domain = fixture.domain.clone();
    let unit = NodeUnitRef::new(fixture.node.clone(), nervix_models::Unit::SINGLE);
    let fingerprint = fixture.fingerprint;
    let waiter = nervix_primitives::task::spawn(async move {
        waiting_runtime
            .installed_forced_recovery_node(&domain, &unit, fingerprint)
            .await
    });
    fixture.install(&runtime).await;
    let installed = waiter
        .await
        .assured("a spawned test failure propagates through its join")
        .assured("the committed matching schedule supplies the requested node");
    assert_eq!(installed.identity(), fixture.node);
    assert_eq!(
        installed.primary_node(),
        Some(&named::<ClusterNodeName>("node-1"))
    );
}

#[cfg(not(feature = "shuttle"))]
#[nervix_primitives::test]
async fn recovery_resolves_a_schedule_installed_concurrently() {
    installation_racing_recovery_resolves_the_exact_node().await;
}

#[cfg(not(feature = "shuttle"))]
#[nervix_primitives::test]
async fn recovery_installation_deadline_names_the_domain_and_node() {
    let fixture = InstallationFixture::new();
    let runtime = Runtime::new();
    let outcome = runtime
        .prepare_forced_ownership_recovery(fixture.request(), Instant::now())
        .await;
    let failure = match outcome {
        Ok(_) => panic!("an uninstalled schedule cannot prepare recovery"),
        Err(failure) => failure,
    };
    match failure.current_context() {
        OwnershipHandoffError::ScheduleInstallationDeadline { domain, node } => {
            assert_eq!(domain, &fixture.domain);
            assert_eq!(node, &fixture.node);
        }
        failure => panic!("the installation deadline must retain its identity: {failure}"),
    }
}

#[cfg(not(feature = "shuttle"))]
#[nervix_primitives::test]
async fn installed_recovery_schedule_retains_fingerprint_and_node_validation() {
    let fixture = InstallationFixture::new();
    let runtime = Runtime::new();
    fixture.install(&runtime).await;
    for (node, fingerprint) in [
        (fixture.node.clone(), [9; 32]),
        (
            NodeRef::new(ModelKind::Relay, named::<ModelName>("unassigned")),
            fixture.fingerprint,
        ),
    ] {
        nervix_primitives::task::consume_budget().await;
        let unit = NodeUnitRef::new(node, nervix_models::Unit::SINGLE);
        let outcome = runtime
            .installed_forced_recovery_node(&fixture.domain, &unit, fingerprint)
            .await;
        let failure = match outcome {
            Ok(_) => panic!("a recovery must match the installed schedule and its node"),
            Err(failure) => failure,
        };
        assert!(matches!(
            failure.current_context(),
            OwnershipHandoffError::Schedule(_)
        ));
    }
}

/// A stale preparation request after a placement change says nothing about whether the currently
/// installed replica still has a copy. The coordinator must replan, rather than publish a reset.
#[cfg(not(feature = "shuttle"))]
#[nervix_primitives::test]
async fn a_stale_recovery_schedule_retries_without_classifying_its_copies_as_missing() {
    let fixture = InstallationFixture::new();
    let runtime = Runtime::new();
    fixture.install(&runtime).await;
    let request = nervix_interconnect::PrepareForcedOwnershipRecoveryRequest {
        base_schedule_fingerprint: [9; 32],
        ..fixture.request()
    };
    let failure = runtime
        .prepare_forced_ownership_recovery(request, Instant::now() + Duration::from_secs(5))
        .await
        .expect_err("the destination cannot use a request for another schedule");
    assert!(
        failure.current_context().is_budget_expiry(),
        "a changed schedule retries, rather than resetting saved state: {failure:#}"
    );
}

/// A destination or non-destination source replica lagging on R1 after an unrelated graph node
/// changed in R2 still prepares forced recovery for an unchanged unit.
#[cfg(not(feature = "shuttle"))]
#[nervix_primitives::test]
async fn forced_recovery_prepares_destination_and_source_lagging_behind_unrelated_graph_change() {
    let mut base = InstallationFixture::with_remote_source();
    let unrelated = NodeSchedule::new(
        nervix_models::Model::Relay(CreateRelay {
            labels: Default::default(),
            memory_request: None,
            name: named("unrelated_events"),
            schema: named("event"),
            buffer: nonzero!(4usize),
            parametrization: RelayParametrization::unparametrized(),
            materialized_state: None,
        }),
        SchemaFingerprint::from_digest([3; 32]),
    )
    .with_resolved_parametrization(Some(ResolvedParametrization::unparametrized()))
    .placed_on(Some(named("node-2")), vec![named("node-2")]);
    let unrelated_id = unrelated.identity();
    let base_domain = base
        .schedule
        .domains
        .get_mut(&base.domain)
        .expect("fixture has domain");
    base_domain
        .placement
        .place(unrelated_id.clone(), unrelated.placement);
    base_domain
        .schedule
        .nodes
        .insert(unrelated_id.clone(), unrelated.node);
    base.fingerprint = single_unit_forced_recovery_base(base_domain, &base.node);

    let mut r2 = base.schedule.clone();
    let r2_domain = r2.domains.get_mut(&base.domain).expect("r2 has domain");
    let nervix_models::Model::Relay(unrelated_cfg) = r2_domain
        .schedule
        .nodes
        .get_mut(&unrelated_id)
        .expect("r2 has unrelated relay")
        .config
        .as_mut()
    else {
        unreachable!("unrelated is a relay");
    };
    unrelated_cfg.buffer = nonzero!(16usize);
    assert_ne!(
        single_unit_base(
            base.schedule.domain(&base.domain).expect("r1 domain"),
            &base.node
        ),
        single_unit_base(r2_domain, &base.node),
        "the unrelated change advances whole-domain ownership_base"
    );
    let r2_fingerprint = single_unit_forced_recovery_base(r2_domain, &base.node);
    assert_eq!(r2_fingerprint, base.fingerprint);

    let runtime = Runtime::new();
    let local = named::<ClusterNodeName>("node-2");
    crate::runtime::test_fixtures::attach_loopback_cluster(&runtime, &local).await;
    // Install R1 only; node-2 lags behind R2.
    base.install(&runtime).await;

    // Lagging non-destination source accepts the confirmation hold against R2's fingerprint.
    let mut source_request = base.request();
    source_request.destination = named("node-3");
    source_request.base_schedule_fingerprint = r2_fingerprint;
    runtime
        .prepare_forced_recovery_source(&source_request, Instant::now() + Duration::from_secs(5))
        .await
        .expect("a source lagging behind an unrelated change accepts the confirmation hold");
    runtime
        .discard_forced_recovery_source(&source_request)
        .await
        .expect("the source hold discards cleanly");

    // Lagging destination prepares forced recovery against R2's fingerprint.
    let mut dest_request = base.request();
    dest_request.round.coordination = CoordinationIdentity::new(named("node-1"), 1, 2);
    dest_request.base_schedule_fingerprint = r2_fingerprint;
    runtime
        .prepare_forced_ownership_recovery(
            dest_request.clone(),
            Instant::now() + Duration::from_secs(5),
        )
        .await
        .expect("a destination lagging behind an unrelated change prepares forced recovery");
    runtime
        .discard_forced_recovery_preparation(dest_request)
        .await
        .expect("the prepared recovery discards cleanly");
    runtime.shutdown().await;
}

/// Installing an unrelated graph change while a forced-recovery confirmation hold is pending keeps
/// that hold intact in memory and on disk; a change to the held unit itself releases it.
#[cfg(not(feature = "shuttle"))]
#[nervix_primitives::test]
async fn forced_recovery_hold_survives_unrelated_graph_change_installation() {
    let mut base = InstallationFixture::with_remote_source();
    let unrelated = NodeSchedule::new(
        nervix_models::Model::Relay(CreateRelay {
            labels: Default::default(),
            memory_request: None,
            name: named("unrelated_events"),
            schema: named("event"),
            buffer: nonzero!(4usize),
            parametrization: RelayParametrization::unparametrized(),
            materialized_state: None,
        }),
        SchemaFingerprint::from_digest([3; 32]),
    )
    .with_resolved_parametrization(Some(ResolvedParametrization::unparametrized()))
    .placed_on(Some(named("node-2")), vec![named("node-2")]);
    let unrelated_id = unrelated.identity();
    let base_domain = base
        .schedule
        .domains
        .get_mut(&base.domain)
        .expect("fixture has domain");
    base_domain
        .placement
        .place(unrelated_id.clone(), unrelated.placement);
    base_domain
        .schedule
        .nodes
        .insert(unrelated_id.clone(), unrelated.node);
    base.fingerprint = single_unit_forced_recovery_base(base_domain, &base.node);

    let directory = tempfile::tempdir().expect("temporary storage directory opens");
    let db = fjall::Database::builder(directory.path())
        .open()
        .expect("database opens");
    let runtime = Runtime::with_persistence(Some(db), Duration::from_secs(3_600))
        .expect("runtime opens persisted state");
    let replica = named::<ClusterNodeName>("node-2");
    crate::runtime::test_fixtures::attach_loopback_cluster(&runtime, &replica).await;
    base.install(&runtime).await;

    let mut request = base.request();
    request.destination = named("node-3");
    let key = DomainNodeUnitRef::new(request.entity.in_domain(&request.domain), request.unit);
    runtime
        .prepare_forced_recovery_source(&request, Instant::now() + Duration::from_secs(5))
        .await
        .expect("source records its confirmation hold");

    // Installing R2 (altering only the unrelated relay) preserves the hold in memory and on disk.
    let mut r2 = base.schedule.clone();
    let nervix_models::Model::Relay(unrelated_cfg) = r2
        .domains
        .get_mut(&base.domain)
        .expect("r2 domain")
        .schedule
        .nodes
        .get_mut(&unrelated_id)
        .expect("unrelated relay")
        .config
        .as_mut()
    else {
        unreachable!("unrelated is a relay");
    };
    unrelated_cfg.buffer = nonzero!(32usize);
    let mut state = unpaced_domain_state(base.domain.as_str());
    state.status = DomainStatus::Stopped;
    runtime
        .apply_cluster_state(
            &replica,
            2,
            &BTreeMap::from([(base.domain.clone(), state.clone())]),
            &BTreeMap::new(),
            &r2,
        )
        .await
        .expect("unrelated revision installs");
    assert_eq!(
        runtime
            .inner
            .replica_acknowledgement_gates
            .phase_state(&key, &request.source),
        (true, false),
        "installing an unrelated graph change keeps the pending hold active"
    );
    assert_eq!(
        runtime
            .inner
            .state_store
            .as_ref()
            .expect("runtime has state store")
            .forced_recovery_acknowledgement_holds()
            .expect("saved holds read")
            .len(),
        1,
        "installing an unrelated graph change keeps the durable hold"
    );

    // Changing the held unit's own replica set while keeping the former owner releases the hold.
    let mut r3 = r2.clone();
    r3.domains
        .get_mut(&base.domain)
        .expect("r3 domain")
        .placement
        .unit_mut(&NodeUnitRef::new(
            base.node.clone(),
            nervix_models::Unit::SINGLE,
        ))
        .expect("events unit")
        .assigned_nodes
        .push(named("node-3"));
    runtime
        .apply_cluster_state(
            &replica,
            3,
            &BTreeMap::from([(base.domain.clone(), state)]),
            &BTreeMap::new(),
            &r3,
        )
        .await
        .expect("unit-changing revision installs");
    assert_eq!(
        runtime
            .inner
            .replica_acknowledgement_gates
            .phase_state(&key, &request.source),
        (false, false),
        "changing the held unit itself releases the obsolete confirmation hold"
    );
    assert!(
        runtime
            .inner
            .state_store
            .as_ref()
            .expect("runtime has state store")
            .forced_recovery_acknowledgement_holds()
            .expect("saved holds read")
            .is_empty(),
        "changing the held unit itself removes the obsolete durable hold"
    );
    runtime.shutdown().await;
}

/// Changing the failing-over unit's own definition, replica set or move history still rejects
/// preparation as BudgetPassed so a stale schedule never resets saved state.
#[cfg(not(feature = "shuttle"))]
#[nervix_primitives::test]
async fn forced_recovery_rejects_changes_to_units_own_definition_replicas_or_history() {
    let fixture = InstallationFixture::with_remote_source();
    let runtime = Runtime::new();
    let local = named::<ClusterNodeName>("node-2");
    crate::runtime::test_fixtures::attach_loopback_cluster(&runtime, &local).await;
    fixture.install(&runtime).await;

    let base_domain = fixture
        .schedule
        .domain(&fixture.domain)
        .expect("base domain");

    let mut own_def = base_domain.clone();
    let nervix_models::Model::Relay(cfg) = own_def
        .schedule
        .nodes
        .get_mut(&fixture.node)
        .expect("events node")
        .config
        .as_mut()
    else {
        unreachable!("events is a relay");
    };
    cfg.buffer = nonzero!(32usize);

    let mut own_replicas = base_domain.clone();
    own_replicas
        .placement
        .unit_mut(&NodeUnitRef::new(
            fixture.node.clone(),
            nervix_models::Unit::SINGLE,
        ))
        .expect("events unit")
        .assigned_nodes
        .push(named("node-3"));

    let mut own_history = base_domain.clone();
    own_history
        .placement
        .unit_mut(&NodeUnitRef::new(
            fixture.node.clone(),
            nervix_models::Unit::SINGLE,
        ))
        .expect("events unit")
        .ownership_transition = Some(nervix_models::OwnershipTransition {
        id: "round-trip-back-to-node-1".to_owned(),
        source: named("node-3"),
        destination: named("node-1"),
        state_recovery: nervix_models::OwnershipStateRecoveryOutcome::Complete,
        resets: Vec::new(),
    });

    for (label, changed) in [
        ("own definition", own_def),
        ("replica set", own_replicas),
        ("ownership transition history", own_history),
    ] {
        let mut request = fixture.request();
        request.base_schedule_fingerprint =
            single_unit_forced_recovery_base(&changed, &fixture.node);
        let failure = runtime
            .prepare_forced_ownership_recovery(request, Instant::now() + Duration::from_secs(5))
            .await
            .expect_err("a change to the failing-over unit itself must not prepare against R1");
        assert!(
            failure.current_context().is_budget_expiry(),
            "change to {label} must retry as BudgetPassed rather than reset: {failure:#}"
        );
    }
    runtime.shutdown().await;
}

#[cfg(feature = "shuttle")]
#[test]
fn shuttle_recovery_never_misses_initial_schedule_installation() {
    nervix_model_harness::shuttle::check_interleavings(|| {
        shuttle::future::block_on(installation_racing_recovery_resolves_the_exact_node());
    });
}

#[cfg(feature = "shuttle")]
#[test]
fn shuttle_rejected_recovery_cannot_leave_or_replace_a_preparation() {
    nervix_model_harness::shuttle::check_interleavings(|| {
        shuttle::future::block_on(async {
            let runtime = Runtime::new();
            let rejected = InstallationFixture::new().request();
            let entity = rejected.entity.in_domain(&rejected.domain);
            let key = DomainNodeUnitRef::new(entity.clone(), rejected.unit);
            let prepare = nervix_primitives::task::spawn({
                let runtime = runtime.clone();
                let rejected = rejected.clone();
                let entity = entity.clone();
                async move {
                    let transition =
                        ForcedRuntimeStateRecoveryTransition::from_request(&rejected, &entity);
                    runtime
                        .stage_forced_recovery_preparation(&rejected.round, &transition, Vec::new())
                        .is_ok()
                }
            });
            let discard = nervix_primitives::task::spawn({
                let runtime = runtime.clone();
                let rejected = rejected.clone();
                async move {
                    runtime.record_rejected_forced_recovery_round(&rejected.round);
                    runtime
                        .discard_forced_recovery_unit(&rejected)
                        .expect("discard the rejected round");
                }
            });
            prepare.await.expect("preparation task completes");
            discard.await.expect("discard task completes");
            assert!(
                !runtime
                    .inner
                    .prepared_forced_runtime_state_recoveries
                    .contains_key(&key)
            );

            let newer = nervix_interconnect::PrepareForcedOwnershipRecoveryRequest {
                round: nervix_interconnect::ForcedOwnershipRecoveryRound {
                    leader_term: 2,
                    coordination: CoordinationIdentity::new(named("node-3"), 1, 1),
                },
                operation_id: "second-attempt".into(),
                ..rejected.clone()
            };
            let transition = ForcedRuntimeStateRecoveryTransition::from_request(&newer, &entity);
            runtime
                .stage_forced_recovery_preparation(&newer.round, &transition, Vec::new())
                .expect("the newer round can prepare the same unit");
            let delayed = ForcedRuntimeStateRecoveryTransition::from_request(&rejected, &entity);
            let failure = runtime
                .stage_forced_recovery_preparation(&rejected.round, &delayed, Vec::new())
                .expect_err("a rejected round cannot stage after a newer placement");
            assert!(
                failure.current_context().is_budget_expiry(),
                "a rejected round retries without resetting saved state: {failure:#}"
            );
            runtime
                .discard_forced_recovery_unit(&rejected)
                .expect("retry the rejected discard");
            let retained = runtime
                .inner
                .prepared_forced_runtime_state_recoveries
                .get(&key)
                .expect("the newer preparation survives");
            assert!(retained.recovery.matches(&transition));
        });
    });
}
