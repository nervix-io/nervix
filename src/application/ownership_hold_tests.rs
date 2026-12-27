//! Tests of when a node ends its hold of a planned move.
//!
//! Layer: test harness.
//!
//! - **Owns.** Coverage of which coordinator may keep a hold here and how long another waits for it,
//!   of a release that waits for its settled revision and for the committed placement, on a
//!   stopping node too, of the reconciliation that ends the holds of former coordinators, of a
//!   dropped coordinator that settles its proposed move first, and of the end of the leadership a
//!   move is coordinated under.
//! - **Depends on.** The hold's control plane, the entity gate of a running domain and the server
//!   test fixture.
//! - **Must not know.** Connector implementations or how a move's state travels.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{path::PathBuf, time::Duration};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_wire::CommandRequest;
use nervix_consensus::{LeaderTenure, LeadershipObservation};
use nervix_interconnect::{
    EntityGatePurpose, EntityGateRequest, ReconcileOwnershipHandoffPreparationsRequest,
    RemoteOperationFailure,
};
use nervix_models::{
    ClusterNodeName, CoordinationIdentity, DomainName, EntityGateTargets, ModelKind, ModelName,
    NodeRef, NodeUnitRef, ScheduledDomain, Unit,
};
use nervix_primitives::{
    sync::Arc,
    time::{Instant, sleep, timeout},
};
use nervix_recovery::Discarded as _;

use super::super::{
    entity_gate::{ClusterEntityGateScope, EntityGateParticipants, HoldSettlement},
    session_service::SessionServiceImpl,
    subscription::SessionSubscriptions,
    test_fixtures::{TestService, build_test_service, named, test_execution_reference},
};
use crate::{
    registry::{EntityGateEngagementOrder, RecordCarriers, Registry},
    runtime::EntityGateLease,
};

/// How long a test waits for a step the service takes on its own, on a loaded machine.
const SERVICE_STEP: Duration = Duration::from_secs(60);

/// How long a test watches a wait that nothing ends stay unfinished.
const STILL_WAITING: Duration = Duration::from_millis(200);

/// A service whose domain runs one junction, the unit a test holds and moves.
struct HeldJunction {
    service: SessionServiceImpl,
    registry: Arc<Registry>,
    path: PathBuf,
    domain: DomainName,
    targets: EntityGateTargets,
}

impl HeldJunction {
    async fn build() -> Self {
        let TestService {
            service,
            registry,
            path,
        } = build_test_service(true).await;
        let mut subscriptions = SessionSubscriptions::new();
        for command in [
            "CREATE SCHEMA event ( id I64 );",
            "CREATE RELAY inbound SCHEMA event UNPARAMETRIZED;",
            "CREATE RELAY outbound SCHEMA event UNPARAMETRIZED;",
            "CREATE JUNCTION moving_route FROM inbound UNPARAMETRIZED TO outbound INHERIT ALL \
             FLUSH IMMEDIATE;",
        ] {
            let result = service
                .test_command(
                    CommandRequest {
                        query: command.to_string(),
                        domain: Some(named("default")),
                        execution_reference: test_execution_reference(),
                        expected_transaction_position: None,
                        expected_preview: None,
                    },
                    &mut subscriptions,
                )
                .await;
            assert!(result.succeeded(), "'{command}' succeeds: {result:?}");
        }
        subscriptions.stop_all().await;
        Self {
            service,
            registry,
            path,
            domain: named("default"),
            targets: EntityGateTargets::Units(vec![NodeUnitRef::new(
                NodeRef::new(ModelKind::Junction, named::<ModelName>("moving_route")),
                Unit::SINGLE,
            )]),
        }
    }

    /// The identity of a coordination this node's process issues now.
    fn local_coordination(&self) -> CoordinationIdentity {
        self.service
            .inner
            .interconnect
            .next_coordination_identity()
            .assured("the fixture's transport issues coordination identities")
    }

    /// The identity an earlier process of this node issued.
    fn former_coordination(&self, sequence: u64) -> CoordinationIdentity {
        let current = self.local_coordination();
        let former_epoch = current.process_epoch() ^ 1;
        CoordinationIdentity::new(current.coordinator().clone(), former_epoch, sequence)
    }

    /// Engages the junction's hold for `coordination`, as a participant does.
    async fn engage(&self, coordination: &CoordinationIdentity) {
        self.service
            .inner
            .runtime
            .engage_entity_gate_operation(
                coordination,
                &self.domain,
                &[],
                &self.targets,
                EntityGatePurpose::OwnershipHandoff,
                EntityGateLease {
                    deadline: Instant::now() + SERVICE_STEP,
                    reason: "a planned move",
                },
            )
            .await
            .assured("the hold engages on this node");
    }

    /// Reads the drain of the hold `coordination` keeps, which takes it up.
    fn take_up(&self, coordination: &CoordinationIdentity) -> Result<(), RemoteOperationFailure> {
        self.service
            .local_entity_drain_status(
                coordination,
                &self.domain,
                &[],
                &self.targets,
                EntityGatePurpose::OwnershipHandoff,
            )
            .map(|_| ())
    }

    fn is_held(&self, coordination: &CoordinationIdentity) -> bool {
        self.service
            .inner
            .runtime
            .entity_gate_operation_is_held(coordination)
    }

    async fn wait_until_ended(&self, coordination: &CoordinationIdentity) {
        timeout(SERVICE_STEP, async {
            while self.is_held(coordination) {
                nervix_primitives::task::consume_budget().await;
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .assured("a hold whose end is due ends");
    }

    /// Lets the waits that judge a hold look at it again several times.
    async fn let_waits_look_again(&self) {
        for _ in 0..4 {
            nervix_primitives::task::consume_budget().await;
            sleep(
                self.service
                    .cluster_parameters()
                    .ownership_handoff_poll_interval(),
            )
            .await;
        }
    }

    async fn committed(&self) -> ScheduledDomain {
        let schedule = self.service.inner.consensus.current_schedule().await;
        schedule
            .domain(&self.domain)
            .verified("the fixture committed the domain's schedule")
            .clone()
    }

    /// Commits a schedule that runs the junction on `destination`, which this node's runtime does
    /// not apply before a test asks it to.
    async fn commit_move_to(&self, destination: &ClusterNodeName) -> u64 {
        let inputs = self
            .service
            .inner
            .consensus
            .domain_planning_inputs(&self.domain)
            .await;
        let mut moved = self.committed().await;
        let EntityGateTargets::Units(units) = &self.targets else {
            unreachable!("the fixture holds one unit");
        };
        for member in units {
            let placement = moved
                .placement
                .of_mut(&member.node)
                .verified("the fixture scheduled the junction");
            assert!(placement.place_unit(
                member.unit,
                Some(destination.clone()),
                vec![destination.clone()],
            ));
        }
        self.service
            .inner
            .consensus
            .change_domain_schedule(inputs.placement_change(Some(&moved)), None)
            .await
            .assured("the fixture's leader commits the move");
        self.service.inner.consensus.current_revision().await
    }

    /// Records an entry that changes nothing, and answers its revision.
    async fn record_entry(&self) -> u64 {
        self.service
            .inner
            .consensus
            .establish_ownership_handoff_reconciliation(self.local_coordination())
            .await
            .assured("the fixture's leader records a barrier")
    }

    fn remove(self) {
        let Self {
            service,
            registry,
            path,
            ..
        } = self;
        drop(service);
        drop(registry);
        std::fs::remove_dir_all(path).discarded("the throwaway test database may already be gone");
    }
}

#[nervix_primitives::test]
async fn a_release_under_which_nothing_was_proposed_ends_the_hold_at_once() {
    let fixture = HeldJunction::build().await;
    let coordination = fixture.local_coordination();
    fixture.engage(&coordination).await;
    fixture
        .take_up(&coordination)
        .assured("the leader reads the drain of its own hold");
    let elsewhere: ClusterNodeName = named("elsewhere");
    fixture.commit_move_to(&elsewhere).await;

    fixture
        .service
        .release_local_entity_gate(&coordination, &fixture.domain, None)
        .await
        .assured("a coordinator that proposed nothing releases its hold");

    assert!(
        !fixture.is_held(&coordination),
        "a release that names no revision waits for nothing, whatever is committed meanwhile"
    );
    fixture.remove();
}

#[nervix_primitives::test]
async fn a_settled_release_waits_until_this_node_has_applied_its_revision() {
    let fixture = HeldJunction::build().await;
    let coordination = fixture.local_coordination();
    fixture.engage(&coordination).await;
    fixture
        .take_up(&coordination)
        .assured("the leader reads the drain of its own hold");
    let applied = fixture.service.inner.consensus.current_revision().await;
    let settled_at = applied
        .checked_add(1)
        .assured("a fixture's log is far shorter than u64::MAX entries");

    for _ in 0..2 {
        fixture
            .service
            .release_local_entity_gate(&coordination, &fixture.domain, Some(settled_at))
            .await
            .assured("the node takes the release, however often it is sent");
    }
    fixture.let_waits_look_again().await;
    assert!(
        fixture.is_held(&coordination),
        "nothing settles the move before its revision is applied here"
    );
    fixture
        .take_up(&coordination)
        .expect_err("a hold whose end was asked for is not taken up again");

    assert!(fixture.record_entry().await >= settled_at);
    fixture.wait_until_ended(&coordination).await;
    fixture.remove();
}

#[nervix_primitives::test]
async fn a_settled_release_waits_until_this_node_runs_the_committed_placement() {
    let fixture = HeldJunction::build().await;
    let coordination = fixture.local_coordination();
    fixture.engage(&coordination).await;
    fixture
        .take_up(&coordination)
        .assured("the leader reads the drain of its own hold");
    let elsewhere: ClusterNodeName = named("elsewhere");
    let settled_at = fixture.commit_move_to(&elsewhere).await;

    fixture
        .service
        .release_local_entity_gate(&coordination, &fixture.domain, Some(settled_at))
        .await
        .assured("the node takes the release");
    fixture.let_waits_look_again().await;
    assert!(
        fixture.is_held(&coordination),
        "the source stays held until this node runs the move its state was captured for"
    );

    fixture
        .service
        .apply_current_cluster_state()
        .await
        .assured("this node applies the committed move");
    fixture.wait_until_ended(&coordination).await;

    let committed = fixture.committed().await;
    assert_eq!(
        fixture
            .service
            .inner
            .runtime
            .running_unit_owners(&fixture.domain, &fixture.targets),
        Some(committed.placement.unit_owners(&fixture.targets))
    );
    fixture.remove();
}

/// A stopping node saves what it holds once its service work has ended. A record the hold keeps
/// back is part of that, and moves on only when the hold ends.
#[nervix_primitives::test]
async fn a_settled_release_ends_the_hold_of_a_stopping_node_that_runs_the_committed_placement() {
    let fixture = HeldJunction::build().await;
    let coordination = fixture.local_coordination();
    fixture.engage(&coordination).await;
    fixture
        .take_up(&coordination)
        .assured("the leader reads the drain of its own hold");
    let elsewhere: ClusterNodeName = named("elsewhere");
    let settled_at = fixture.commit_move_to(&elsewhere).await;
    fixture.service.inner.service_tasks.stop();
    fixture.service.inner.service_tasks.wait_stopped().await;

    fixture
        .service
        .release_local_entity_gate(&coordination, &fixture.domain, Some(settled_at))
        .await
        .assured("the node takes the release");
    fixture.let_waits_look_again().await;
    assert!(
        fixture.is_held(&coordination),
        "the source stays held until this node runs the move its state was captured for"
    );

    fixture
        .service
        .apply_current_cluster_state()
        .await
        .assured("this node applies the committed move");
    fixture.wait_until_ended(&coordination).await;
    fixture.remove();
}

#[nervix_primitives::test]
async fn a_settled_release_ends_the_hold_of_a_move_that_was_not_recorded_at_once() {
    let fixture = HeldJunction::build().await;
    let coordination = fixture.local_coordination();
    fixture.engage(&coordination).await;
    fixture
        .take_up(&coordination)
        .assured("the leader reads the drain of its own hold");
    let settled_at = fixture.record_entry().await;

    fixture
        .service
        .release_local_entity_gate(&coordination, &fixture.domain, Some(settled_at))
        .await
        .assured("the node ends the hold");

    assert!(
        !fixture.is_held(&coordination),
        "this node already runs the committed placement, so nothing is left to wait for"
    );
    fixture.remove();
}

#[nervix_primitives::test]
async fn a_reconciliation_ends_the_holds_of_every_other_coordinator_process() {
    let fixture = HeldJunction::build().await;
    let current = fixture.local_coordination();
    let former = fixture.former_coordination(1);
    let pending_former = fixture.former_coordination(2);
    fixture.engage(&current).await;
    fixture
        .take_up(&current)
        .assured("the leader reads the drain of its own hold");
    fixture.engage(&former).await;

    let authority = fixture.local_coordination();
    let settled_at = fixture.record_entry().await;
    fixture
        .service
        .reconcile_local_ownership_handoff_preparations(
            &ReconcileOwnershipHandoffPreparationsRequest {
                coordination: authority.clone(),
                authoritative_revision: settled_at,
            },
        )
        .await
        .assured("the leader reconciles this node");
    assert!(
        !fixture.is_held(&former),
        "no process but the leader's own has a move left to commit"
    );
    assert!(
        fixture.is_held(&current),
        "the leader's own process still coordinates its move"
    );

    // A former coordinator's move that is committed and not applied here yet stays held until it
    // is, however the reconciliation reaches it.
    fixture.engage(&pending_former).await;
    let elsewhere: ClusterNodeName = named("elsewhere");
    let settled_at = fixture.commit_move_to(&elsewhere).await;
    for _ in 0..2 {
        fixture
            .service
            .reconcile_local_ownership_handoff_preparations(
                &ReconcileOwnershipHandoffPreparationsRequest {
                    coordination: authority.clone(),
                    authoritative_revision: settled_at,
                },
            )
            .await
            .assured("the leader reconciles this node again");
    }
    fixture.let_waits_look_again().await;
    assert!(fixture.is_held(&pending_former));
    fixture
        .service
        .apply_current_cluster_state()
        .await
        .assured("this node applies the committed move");
    fixture.wait_until_ended(&pending_former).await;
    assert!(fixture.is_held(&current));
    fixture.remove();
}

#[nervix_primitives::test]
async fn only_the_leader_engages_and_takes_up_the_hold_of_a_planned_move() {
    let fixture = HeldJunction::build().await;
    let stranger = CoordinationIdentity::new(named("elsewhere"), 1, 1);
    let request = EntityGateRequest {
        coordination: stranger.clone(),
        domain: fixture.domain.clone(),
        relays: Vec::new(),
        targets: fixture.targets.clone(),
        purpose: EntityGatePurpose::OwnershipHandoff,
        deadline_millis: 60_000,
        reason: "a planned move of a node that does not lead".to_string(),
    };
    let lease = |lasting: Duration| EntityGateLease {
        deadline: Instant::now() + lasting,
        reason: "a planned move of a node that does not lead",
    };
    // The asking node may lead without this node having learned of it, so the request waits for as
    // long as the hold could last. It is refused then, and nothing was held meanwhile.
    let asked = Instant::now();
    let refused = fixture
        .service
        .engage_requested_entity_gate(&request, lease(STILL_WAITING))
        .await
        .expect_err("a node that does not lead coordinates no planned move");
    assert!(
        asked.elapsed() >= STILL_WAITING,
        "the request of a node this node does not see leading waits before it is refused"
    );
    assert!(
        refused
            .to_string()
            .contains("was not issued by the current cluster leader"),
        "{refused}"
    );
    assert!(!fixture.is_held(&stranger));

    // A hold it engaged while it led ends at its deadline unless it takes it up, which it no
    // longer may.
    fixture.engage(&stranger).await;
    let refused = fixture
        .take_up(&stranger)
        .expect_err("a node that does not lead takes no hold up");
    assert!(
        refused
            .to_string()
            .contains("was not issued by the current cluster leader"),
        "{refused}"
    );

    // Another operation's hold is not a planned move's.
    fixture
        .service
        .engage_requested_entity_gate(
            &EntityGateRequest {
                coordination: CoordinationIdentity::new(named("elsewhere"), 1, 2),
                purpose: EntityGatePurpose::ModelAlteration,
                ..request
            },
            lease(SERVICE_STEP),
        )
        .await
        .assured("an alteration's hold does not depend on who this node sees leading");
    fixture.remove();
}

#[nervix_primitives::test]
async fn a_dropped_coordinator_settles_its_proposed_move_before_it_releases_the_hold() {
    let fixture = HeldJunction::build().await;
    let local: ClusterNodeName = fixture.service.inner.consensus.local_node_id().clone();
    let tenure = fixture
        .service
        .inner
        .consensus
        .current_leader_tenure()
        .verified("the fixture's node leads");
    let mut gate = fixture
        .service
        .engage_cluster_entity_gates(
            ClusterEntityGateScope {
                domain: &fixture.domain,
                relays: &[],
                targets: &fixture.targets,
                purpose: EntityGatePurpose::OwnershipHandoff,
                participants: EntityGateParticipants::AvailableAmong(
                    &std::collections::BTreeSet::from([local]),
                ),
                carriers: &RecordCarriers::default(),
                engagement_order: &EntityGateEngagementOrder::default(),
            },
            Instant::now() + SERVICE_STEP,
            None,
        )
        .await
        .assured("the coordinator engages its own node");
    let coordination = gate.coordination.clone();
    fixture
        .take_up(&coordination)
        .assured("the coordinator reads the drain of its hold");
    // The schedule of the move is recorded, and this node has not applied it yet, as when the
    // coordinating task is cancelled between its write and the answer.
    gate.settle(HoldSettlement::Proposed(tenure));
    let elsewhere: ClusterNodeName = named("elsewhere");
    let committed_at = fixture.commit_move_to(&elsewhere).await;
    drop(gate);

    timeout(SERVICE_STEP, async {
        while fixture.service.inner.consensus.current_revision().await <= committed_at {
            nervix_primitives::task::consume_budget().await;
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .assured("the coordinator records a barrier after what it proposed");
    fixture.let_waits_look_again().await;
    assert!(
        fixture.is_held(&coordination),
        "a hold whose move was recorded stays until this node runs it"
    );
    fixture
        .service
        .apply_current_cluster_state()
        .await
        .assured("this node applies the committed move");
    fixture.wait_until_ended(&coordination).await;
    fixture.remove();
}

#[nervix_primitives::test]
async fn a_gate_whose_move_may_be_recorded_is_released_only_once_that_is_settled() {
    let fixture = HeldJunction::build().await;
    let local: ClusterNodeName = fixture.service.inner.consensus.local_node_id().clone();
    let tenure = fixture
        .service
        .inner
        .consensus
        .current_leader_tenure()
        .verified("the fixture's node leads");
    let mut gate = fixture
        .service
        .engage_cluster_entity_gates(
            ClusterEntityGateScope {
                domain: &fixture.domain,
                relays: &[],
                targets: &fixture.targets,
                purpose: EntityGatePurpose::OwnershipHandoff,
                participants: EntityGateParticipants::AvailableAmong(
                    &std::collections::BTreeSet::from([local]),
                ),
                carriers: &RecordCarriers::default(),
                engagement_order: &EntityGateEngagementOrder::default(),
            },
            Instant::now() + SERVICE_STEP,
            None,
        )
        .await
        .assured("the coordinator engages its own node");
    let coordination = gate.coordination.clone();
    fixture
        .take_up(&coordination)
        .assured("the coordinator reads the drain of its hold");
    gate.settle(HoldSettlement::Proposed(tenure));
    let before = fixture.service.inner.consensus.current_revision().await;

    assert!(
        !fixture.service.release_cluster_entity_gates(gate).await,
        "a hold whose move may still be recorded is not released at once"
    );
    fixture.wait_until_ended(&coordination).await;
    assert!(
        fixture.service.inner.consensus.current_revision().await > before,
        "the coordinator recorded a barrier after what it may have proposed"
    );
    fixture.remove();
}

/// A barrier that settles a move and that consensus refused for a lapsed lease is proposed again
/// once this node can write, not on a timer, and only once: the sole voter can write again at once.
#[cfg(feature = "testing")]
#[nervix_primitives::test]
async fn a_settlement_barrier_refused_for_a_lapsed_lease_is_proposed_again_once_the_node_can_write()
{
    let fixture = HeldJunction::build().await;
    let local: ClusterNodeName = fixture.service.inner.consensus.local_node_id().clone();
    let tenure = fixture
        .service
        .inner
        .consensus
        .current_leader_tenure()
        .verified("the fixture's node leads");
    let mut gate = fixture
        .service
        .engage_cluster_entity_gates(
            ClusterEntityGateScope {
                domain: &fixture.domain,
                relays: &[],
                targets: &fixture.targets,
                purpose: EntityGatePurpose::OwnershipHandoff,
                participants: EntityGateParticipants::AvailableAmong(
                    &std::collections::BTreeSet::from([local]),
                ),
                carriers: &RecordCarriers::default(),
                engagement_order: &EntityGateEngagementOrder::default(),
            },
            Instant::now() + SERVICE_STEP,
            None,
        )
        .await
        .assured("the coordinator engages its own node");
    let coordination = gate.coordination.clone();
    fixture
        .take_up(&coordination)
        .assured("the coordinator reads the drain of its hold");
    gate.settle(HoldSettlement::Proposed(tenure));
    let faults = fixture.service.inner.runtime.fault_injection();
    faults.refuse_next_proposal_barrier();
    let before = fixture.service.inner.consensus.current_revision().await;

    assert!(
        !fixture.service.release_cluster_entity_gates(gate).await,
        "a hold whose move may still be recorded is not released at once"
    );
    fixture.wait_until_ended(&coordination).await;
    assert!(
        fixture.service.inner.consensus.current_revision().await > before,
        "the coordinator recorded the barrier once it could write"
    );
    assert_eq!(
        faults.proposal_barriers_proposed(),
        2,
        "a refused barrier is proposed again exactly once after this node can write"
    );
    fixture.remove();
}

/// A preparation for the leader's move waits while a hold that a former process of a coordinator
/// keeps owns its unit here, and goes on once that hold ends. The leader's own hold never holds it
/// up, and nothing does when no hold owns the unit.
#[nervix_primitives::test]
async fn a_preparation_waits_only_for_the_hold_a_former_coordinator_left_over_its_unit() {
    let fixture = HeldJunction::build().await;
    let current = fixture.local_coordination();
    let former = fixture.former_coordination(1);
    let member = NodeUnitRef::new(
        NodeRef::new(ModelKind::Junction, named::<ModelName>("moving_route")),
        Unit::SINGLE,
    );
    let runtime = &fixture.service.inner.runtime;
    let preparation =
        || runtime.wait_for_other_ownership_holds_to_end(&current, &fixture.domain, &member);
    timeout(SERVICE_STEP, preparation())
        .await
        .assured("no hold owns the unit, so nothing holds the preparation up");

    fixture.engage(&current).await;
    fixture
        .take_up(&current)
        .assured("the leader reads the drain of its own hold");
    timeout(SERVICE_STEP, preparation())
        .await
        .assured("the leader's own hold does not hold its preparation up");

    fixture.engage(&former).await;
    fixture
        .take_up(&former)
        .assured("the former process of this node took its hold up while it led");
    assert!(
        timeout(STILL_WAITING, preparation()).await.is_err(),
        "a hold a former coordinator left over the unit holds the preparation up"
    );
    runtime
        .release_entity_gate_operation(&former, &fixture.domain)
        .await
        .assured("this node ends the former coordinator's hold");
    timeout(SERVICE_STEP, preparation())
        .await
        .assured("the end of the former coordinator's hold lets the preparation go on");
    fixture.remove();
}

/// The leadership a planned move is coordinated under ends once another follows it, also when the
/// same node leads again, and lasts while this node leads under it.
#[nervix_primitives::test]
async fn a_coordinators_leadership_ends_with_its_own_term() {
    let fixture = HeldJunction::build().await;
    let service = &fixture.service;
    let leading = service
        .inner
        .consensus
        .current_leader_tenure()
        .verified("the fixture's node leads");
    let preceding_term = leading
        .term()
        .checked_sub(1)
        .assured("the fixture's node was elected, so it leads a term after the initial one");
    let preceding = LeaderTenure::new(leading.leader_id().clone(), preceding_term);
    timeout(SERVICE_STEP, service.leadership_ended(&preceding))
        .await
        .assured("an earlier term of this node has ended");
    assert!(
        timeout(STILL_WAITING, service.leadership_ended(&leading))
            .await
            .is_err(),
        "the term this node leads under has not ended"
    );
    fixture.remove();
}

/// A question only the leader may ask waits for this node to observe its asker leading instead of
/// being refused: the leader itself is answered at once, and another node's question keeps waiting
/// while this node observes no such leadership. The node that asks learns the same way that another
/// one leads, so that it stops asking.
#[nervix_primitives::test]
async fn a_leader_only_question_waits_until_its_asker_is_seen_leading() {
    let TestService {
        service,
        registry,
        path,
    } = build_test_service(false).await;
    let domain: DomainName = named("accounts");
    let local = service.inner.consensus.local_node_id().clone();
    timeout(
        SERVICE_STEP,
        service.wait_for_leading_coordinator(&local, &domain),
    )
    .await
    .assured("the single-node fixture's node comes to lead")
    .assured("this node keeps observing the cluster leadership");
    let other: ClusterNodeName = named("former_leader");
    assert!(
        timeout(
            STILL_WAITING,
            service.wait_for_leading_coordinator(&other, &domain),
        )
        .await
        .is_err(),
        "a question from a node this node does not see leading waits"
    );
    assert_eq!(
        timeout(SERVICE_STEP, service.wait_for_successor_of(&other))
            .await
            .assured("this node sees itself leading in the place of the other one"),
        LeadershipObservation::Leader(local.clone())
    );
    assert!(
        timeout(STILL_WAITING, service.wait_for_successor_of(&local))
            .await
            .is_err(),
        "nobody succeeds the node that leads"
    );
    drop(service);
    drop(registry);
    std::fs::remove_dir_all(path).discarded("the throwaway test database may already be gone");
}
