//! Tests of when a node ends its hold of a recorded move.
//!
//! Layer: test harness.
//!
//! - **Owns.** Coverage of which leadership may keep a hold of a recorded move here, of a release
//!   that waits for its settled revision and for the committed placement, on a stopping node too,
//!   of the move's record that ends a hold whichever leader wrote the end, of a dropped gate of a
//!   move that leaves its holds to that record, and of the end of the leadership a move is
//!   coordinated under.
//! - **Depends on.** The hold's control plane, consensus for the move's record, the entity gate of
//!   a running domain and the server test fixture.
//! - **Must not know.** Connector implementations or how a move's state travels.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{collections::BTreeMap, path::PathBuf, time::Duration};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_wire::CommandRequest;
use nervix_consensus::{LeaderTenure, LeadershipObservation};
use nervix_interconnect::{EntityGatePurpose, EntityGateRequest, RemoteOperationFailure};
use nervix_models::{
    ClusterNodeIncarnation, ClusterNodeName, CoordinationIdentity, DomainName, DomainWrites,
    EntityGateTargets, GateOperation, ModelKind, ModelName, ModelsWrite, MoveId, MoveKind,
    MovePhase, MoveStep, MoveWrite, NodeRef, NodeRun, NodeUnitRef, ScheduledDomain, Unit, UnitMove,
};
use nervix_primitives::{
    sync::Arc,
    time::{Instant, sleep, timeout},
};
use nervix_recovery::Discarded as _;

use super::super::{
    entity_gate::{ClusterEntityGateScope, EntityGateParticipants, GateHolder},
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

    /// The leadership the fixture's node holds.
    fn tenure(&self) -> LeaderTenure {
        self.service
            .inner
            .consensus
            .current_leader_tenure()
            .verified("the fixture's node leads")
    }

    /// Records the begin of a move of the junction onto `destination`, and answers the step a
    /// participant's hold of it is kept for.
    async fn begin_move(&self, destination: &ClusterNodeName) -> MoveStep {
        let EntityGateTargets::Units(units) = &self.targets else {
            unreachable!("the fixture holds one unit");
        };
        let tenure = self.tenure();
        let id = MoveId::from_u128(uuid::Uuid::now_v7().as_u128());
        let run = |node: &ClusterNodeName| NodeRun {
            node: node.clone(),
            incarnation: ClusterNodeIncarnation::new(1),
        };
        let local = self.service.inner.consensus.local_node_id().clone();
        let mut moves = BTreeMap::new();
        for member in units {
            let unit_move = UnitMove {
                id,
                kind: MoveKind::Planned,
                source: run(&local),
                destination: Some(run(destination)),
                planned_against: None,
                origin: None,
            };
            moves.insert(member.clone(), MoveWrite::Begin(Box::new(unit_move)));
        }
        let inputs = self
            .service
            .inner
            .consensus
            .domain_planning_inputs(&self.domain)
            .await;
        let begin = inputs.move_step_change(DomainWrites {
            models: ModelsWrite::Keep,
            units: BTreeMap::new(),
            moves,
        });
        let recorded_at = self
            .service
            .inner
            .consensus
            .begin_recorded_move(&tenure, begin, None)
            .await
            .assured("the fixture's leader records the move");
        MoveStep {
            id,
            leader: tenure.leader_id().clone(),
            term: tenure.term(),
            recorded_at,
        }
    }

    /// Ends the move `step` names, which did not switch, as its executor does.
    async fn end_move(&self, step: &MoveStep) {
        self.service
            .end_recorded_move(&self.tenure(), &self.domain, step.id, MovePhase::Preparing)
            .await
            .assured("the fixture's leader ends the move");
    }

    /// Engages the junction's hold for `held_for`, as a participant does.
    async fn engage(&self, held_for: &GateOperation) {
        self.service
            .inner
            .runtime
            .engage_entity_gate_operation(
                held_for,
                &self.domain,
                &[],
                &self.targets,
                EntityGatePurpose::OwnershipHandoff,
                EntityGateLease {
                    deadline: Instant::now() + SERVICE_STEP,
                    reason: "a recorded move",
                },
            )
            .await
            .assured("the hold engages on this node");
    }

    /// Reads the drain of the hold kept for `held_for`, which takes it up.
    fn take_up(&self, held_for: &GateOperation) -> Result<(), RemoteOperationFailure> {
        self.service
            .local_entity_drain_status(
                held_for,
                &self.domain,
                &[],
                &self.targets,
                EntityGatePurpose::OwnershipHandoff,
                nervix_interconnect::EntityDrainStep::Settle,
            )
            .map(|_| ())
    }

    fn is_held(&self, held_for: &GateOperation) -> bool {
        self.service
            .inner
            .runtime
            .entity_gate_operation_is_held(held_for)
    }

    async fn wait_until_ended(&self, held_for: &GateOperation) {
        timeout(SERVICE_STEP, async {
            while self.is_held(held_for) {
                nervix_primitives::task::consume_budget().await;
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .assured("a hold whose end is due ends");
    }

    /// Runs this node's ends of the holds of moves no longer recorded, until the fixture's service
    /// stops.
    fn end_holds_by_the_record(&self) {
        let service = self.service.clone();
        drop(nervix_primitives::task::spawn(async move {
            service.run_recorded_move_hold_ends().await;
        }));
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
        let inputs = self
            .service
            .inner
            .consensus
            .domain_planning_inputs(&self.domain)
            .await;
        let committed = self.committed().await;
        self.service
            .inner
            .consensus
            .change_domain_schedule(inputs.placement_change(Some(&committed)), None)
            .await
            .assured("the fixture's leader records an entry that changes nothing");
        self.service.inner.consensus.current_revision().await
    }

    fn remove(self) {
        let Self {
            service,
            registry,
            path,
            ..
        } = self;
        service.inner.drain_support_shutdown.cancel();
        drop(service);
        drop(registry);
        std::fs::remove_dir_all(path).discarded("the throwaway test database may already be gone");
    }
}

#[nervix_primitives::test]
async fn a_release_without_a_revision_ends_the_hold_at_once() {
    let fixture = HeldJunction::build().await;
    let elsewhere: ClusterNodeName = named("elsewhere");
    let held_for = GateOperation::Move(fixture.begin_move(&elsewhere).await);
    fixture.engage(&held_for).await;
    fixture
        .take_up(&held_for)
        .assured("the leader reads the drain of its own hold");
    fixture.commit_move_to(&elsewhere).await;

    fixture
        .service
        .release_local_entity_gate(&held_for, &fixture.domain, None)
        .await
        .assured("a release that names no revision ends the hold");

    assert!(
        !fixture.is_held(&held_for),
        "a release that names no revision waits for nothing, whatever is committed meanwhile"
    );
    fixture.remove();
}

#[nervix_primitives::test]
async fn a_settled_release_waits_until_this_node_has_applied_its_revision() {
    let fixture = HeldJunction::build().await;
    let elsewhere: ClusterNodeName = named("elsewhere");
    let held_for = GateOperation::Move(fixture.begin_move(&elsewhere).await);
    fixture.engage(&held_for).await;
    fixture
        .take_up(&held_for)
        .assured("the leader reads the drain of its own hold");
    let applied = fixture.service.inner.consensus.current_revision().await;
    let settled_at = applied
        .checked_add(1)
        .assured("a fixture's log is far shorter than u64::MAX entries");

    for _ in 0..2 {
        fixture
            .service
            .release_local_entity_gate(&held_for, &fixture.domain, Some(settled_at))
            .await
            .assured("the node takes the release, however often it is sent");
    }
    fixture.let_waits_look_again().await;
    assert!(
        fixture.is_held(&held_for),
        "nothing settles the move before its revision is applied here"
    );
    fixture
        .take_up(&held_for)
        .expect_err("a hold whose end was asked for is not taken up again");

    assert!(fixture.record_entry().await >= settled_at);
    fixture.wait_until_ended(&held_for).await;
    fixture.remove();
}

#[nervix_primitives::test]
async fn a_settled_release_waits_until_this_node_runs_the_committed_placement() {
    let fixture = HeldJunction::build().await;
    let elsewhere: ClusterNodeName = named("elsewhere");
    let held_for = GateOperation::Move(fixture.begin_move(&elsewhere).await);
    fixture.engage(&held_for).await;
    fixture
        .take_up(&held_for)
        .assured("the leader reads the drain of its own hold");
    let settled_at = fixture.commit_move_to(&elsewhere).await;

    fixture
        .service
        .release_local_entity_gate(&held_for, &fixture.domain, Some(settled_at))
        .await
        .assured("the node takes the release");
    fixture.let_waits_look_again().await;
    assert!(
        fixture.is_held(&held_for),
        "the source stays held until this node runs the move its state was captured for"
    );

    fixture
        .service
        .apply_current_cluster_state()
        .await
        .assured("this node applies the committed move");
    fixture.wait_until_ended(&held_for).await;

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
    let elsewhere: ClusterNodeName = named("elsewhere");
    let held_for = GateOperation::Move(fixture.begin_move(&elsewhere).await);
    fixture.engage(&held_for).await;
    fixture
        .take_up(&held_for)
        .assured("the leader reads the drain of its own hold");
    let settled_at = fixture.commit_move_to(&elsewhere).await;
    fixture.service.inner.service_tasks.stop();
    fixture.service.inner.service_tasks.wait_stopped().await;

    fixture
        .service
        .release_local_entity_gate(&held_for, &fixture.domain, Some(settled_at))
        .await
        .assured("the node takes the release");
    fixture.let_waits_look_again().await;
    assert!(
        fixture.is_held(&held_for),
        "the source stays held until this node runs the move its state was captured for"
    );

    fixture
        .service
        .apply_current_cluster_state()
        .await
        .assured("this node applies the committed move");
    fixture.wait_until_ended(&held_for).await;
    fixture.remove();
}

#[nervix_primitives::test]
async fn a_settled_release_ends_the_hold_at_once_when_this_node_runs_the_committed_placement() {
    let fixture = HeldJunction::build().await;
    let elsewhere: ClusterNodeName = named("elsewhere");
    let held_for = GateOperation::Move(fixture.begin_move(&elsewhere).await);
    fixture.engage(&held_for).await;
    fixture
        .take_up(&held_for)
        .assured("the leader reads the drain of its own hold");
    let settled_at = fixture.record_entry().await;

    fixture
        .service
        .release_local_entity_gate(&held_for, &fixture.domain, Some(settled_at))
        .await
        .assured("the node ends the hold");

    assert!(
        !fixture.is_held(&held_for),
        "this node already runs the committed placement, so nothing is left to wait for"
    );
    fixture.remove();
}

#[nervix_primitives::test]
async fn the_end_of_a_recorded_move_ends_its_hold_once_this_node_applies_it() {
    let fixture = HeldJunction::build().await;
    fixture.end_holds_by_the_record();
    let elsewhere: ClusterNodeName = named("elsewhere");
    let step = fixture.begin_move(&elsewhere).await;
    let held_for = GateOperation::Move(step.clone());
    fixture.engage(&held_for).await;
    fixture
        .take_up(&held_for)
        .assured("the leader reads the drain of its own hold");
    fixture.let_waits_look_again().await;
    assert!(
        fixture.is_held(&held_for),
        "a hold of a move that is still recorded stays, however long the move takes"
    );

    // Whichever leader writes the end, every node lets its hold go once it applies it.
    fixture.end_move(&step).await;
    fixture.wait_until_ended(&held_for).await;
    fixture.remove();
}

#[nervix_primitives::test]
async fn only_the_leading_leadership_engages_and_takes_up_the_hold_of_a_recorded_move() {
    let fixture = HeldJunction::build().await;
    let elsewhere: ClusterNodeName = named("elsewhere");
    let step = fixture.begin_move(&elsewhere).await;
    let earlier = MoveStep {
        term: step
            .term
            .checked_sub(1)
            .assured("the fixture leads in a term after the first"),
        ..step.clone()
    };
    let request = EntityGateRequest {
        operation: GateOperation::Move(earlier.clone()),
        domain: fixture.domain.clone(),
        relays: Vec::new(),
        targets: fixture.targets.clone(),
        purpose: EntityGatePurpose::OwnershipHandoff,
        deadline_millis: 60_000,
        reason: "a recorded move of a leadership that is over".to_string(),
        required_revision: None,
    };
    let lease = |lasting: Duration| EntityGateLease {
        deadline: Instant::now() + lasting,
        reason: "a recorded move of a leadership that is over",
    };
    // A step of a leadership this node knows to be over is refused at once.
    let refused = fixture
        .service
        .engage_requested_entity_gate(&request, lease(STILL_WAITING))
        .await
        .expect_err("a leadership that is over runs no recorded move");
    assert!(
        refused
            .to_string()
            .contains("comes from a leadership this node knows to be over"),
        "{refused}"
    );
    assert!(!fixture.is_held(&GateOperation::Move(earlier.clone())));

    // A later leadership may lead without this node having learned of it, so its step waits for
    // as long as the hold could last. It is refused then, and nothing was held meanwhile.
    let later = MoveStep {
        leader: elsewhere.clone(),
        term: step
            .term
            .checked_add(1)
            .assured("a test term is far below the counter's range"),
        ..step.clone()
    };
    let asked = Instant::now();
    let refused = fixture
        .service
        .engage_requested_entity_gate(
            &EntityGateRequest {
                operation: GateOperation::Move(later.clone()),
                ..request.clone()
            },
            lease(STILL_WAITING),
        )
        .await
        .expect_err("a leadership this node does not see leading keeps no hold");
    assert!(
        asked.elapsed() >= STILL_WAITING,
        "the step of a leadership this node does not see leading waits before it is refused"
    );
    assert!(
        refused
            .to_string()
            .contains("was not sent by the leadership this node sees leading"),
        "{refused}"
    );
    assert!(!fixture.is_held(&GateOperation::Move(later)));

    // A hold it engaged while it led ends at its deadline unless it takes it up, which it no
    // longer may.
    fixture.engage(&GateOperation::Move(earlier.clone())).await;
    let refused = fixture
        .take_up(&GateOperation::Move(earlier))
        .expect_err("a leadership that is over takes no hold up");
    assert!(
        refused
            .to_string()
            .contains("was not sent by the leadership this node sees leading"),
        "{refused}"
    );

    // The hold of an ownership handoff is kept for a recorded move, never for a coordinator's
    // identity.
    let refused = fixture
        .service
        .engage_requested_entity_gate(
            &EntityGateRequest {
                operation: GateOperation::Coordination(CoordinationIdentity::new(
                    named("elsewhere"),
                    1,
                    1,
                )),
                ..request.clone()
            },
            lease(SERVICE_STEP),
        )
        .await
        .expect_err("an ownership handoff's hold is kept for a recorded move");
    assert!(
        refused.to_string().contains("is kept for a recorded move"),
        "{refused}"
    );

    // Another operation's hold is not a recorded move's.
    fixture
        .service
        .engage_requested_entity_gate(
            &EntityGateRequest {
                operation: GateOperation::Coordination(CoordinationIdentity::new(
                    named("elsewhere"),
                    1,
                    2,
                )),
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
async fn a_dropped_gate_of_a_recorded_move_leaves_its_holds_to_the_moves_record() {
    let fixture = HeldJunction::build().await;
    fixture.end_holds_by_the_record();
    let local: ClusterNodeName = fixture.service.inner.consensus.local_node_id().clone();
    let elsewhere: ClusterNodeName = named("elsewhere");
    let step = fixture.begin_move(&elsewhere).await;
    let gate = fixture
        .service
        .engage_cluster_entity_gates(
            ClusterEntityGateScope {
                domain: &fixture.domain,
                relays: &[],
                targets: &fixture.targets,
                purpose: EntityGatePurpose::OwnershipHandoff,
                holder: GateHolder::Move(&step),
                participants: EntityGateParticipants::AvailableAmong(
                    &std::collections::BTreeSet::from([local]),
                ),
                required_live_nodes: &[],
                carriers: &RecordCarriers::default(),
                engagement_order: &EntityGateEngagementOrder::default(),
            },
            Instant::now() + SERVICE_STEP,
            None,
        )
        .await
        .assured("the executor engages its own node");
    let held_for = gate.held_for.clone();
    fixture
        .take_up(&held_for)
        .assured("the executor reads the drain of its hold");
    // The requester's task is cancelled while a write may still switch the move: it sends no
    // release, and the hold stays for as long as the move is recorded.
    drop(gate);
    fixture.let_waits_look_again().await;
    assert!(
        fixture.is_held(&held_for),
        "a hold whose move is still recorded is not released by a dropped gate"
    );

    fixture.end_move(&step).await;
    fixture.wait_until_ended(&held_for).await;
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

/// A remote entity gate request that names a `required_revision` waits when a returning server has
/// not yet completed its initial post-return installation through that revision, preventing it
/// from closing relays in front of an ingestor that a newer committed revision already dropped.
/// Once that admission generation has completed an installation, a subsequent gate does not stall
/// on transient lag or another domain's failing entity swap.
#[nervix_primitives::test]
async fn a_remote_entity_gate_waits_for_its_required_revision_before_closing_relays() {
    let fixture = HeldJunction::build().await;
    let service = &fixture.service;
    let local = service.inner.consensus.local_node_id().clone();
    let current = service.inner.application_progress.local();
    let future_revision = current
        .runtime_prepared
        .unwrap_or(0)
        .checked_add(1)
        .assured("test revision fits in u64");
    let next_generation = current
        .admission_generation
        .next()
        .assured("next test admission generation fits in u64");

    // Simulate a returning server re-admitted in a new admission generation before its initial
    // post-return runtime installation completes (`runtime_prepared == None`).
    service
        .inner
        .application_progress
        .begin_admission_generation(next_generation);

    let gate_id = CoordinationIdentity::new(local.clone(), 1, 1);
    let request = EntityGateRequest {
        operation: GateOperation::Coordination(gate_id),
        domain: fixture.domain.clone(),
        relays: Vec::new(),
        targets: fixture.targets.clone(),
        purpose: EntityGatePurpose::ModelAlteration,
        deadline_millis: 5_000,
        reason: "test required_revision gate".to_string(),
        required_revision: Some(future_revision),
    };

    let service_for_gate = service.clone();
    let engage = nervix_primitives::task::spawn(async move {
        let lease = EntityGateLease {
            deadline: Instant::now() + Duration::from_secs(5),
            reason: "test required_revision gate",
        };
        service_for_gate
            .engage_requested_entity_gate(&request, lease)
            .await
    });

    // While this returning run has not yet prepared `future_revision`, the gate engagement must
    // stay waiting rather than closing relays on stale installed state.
    assert!(
        timeout(STILL_WAITING, async {
            while !engage.is_finished() {
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .is_err(),
        "entity gate must wait until required_revision is prepared"
    );

    // Once this node prepares `future_revision`, the gate engagement completes immediately.
    service
        .inner
        .application_progress
        .record_runtime_prepared(future_revision, None);
    let engaged = timeout(SERVICE_STEP, engage)
        .await
        .assured("entity gate completes after required_revision is prepared")
        .assured("entity gate task joins cleanly");
    assert!(
        engaged.is_ok(),
        "entity gate succeeds once required_revision is prepared: {engaged:?}"
    );

    // Once the current admission generation has prepared a revision, a subsequent entity gate
    // asking for a newer revision engages immediately without blocking on paused or failing
    // installations in another domain.
    let next_request = EntityGateRequest {
        operation: GateOperation::Coordination(CoordinationIdentity::new(local, 1, 2)),
        domain: fixture.domain.clone(),
        relays: Vec::new(),
        targets: fixture.targets.clone(),
        purpose: EntityGatePurpose::ModelAlteration,
        deadline_millis: 5_000,
        reason: "test already-prepared gate".to_string(),
        required_revision: Some(
            future_revision
                .checked_add(1)
                .assured("next revision fits in u64"),
        ),
    };
    let engaged_after = timeout(
        SERVICE_STEP,
        service.engage_requested_entity_gate(
            &next_request,
            EntityGateLease {
                deadline: Instant::now() + Duration::from_secs(5),
                reason: "test already-prepared gate",
            },
        ),
    )
    .await
    .assured("already-prepared server engages subsequent gate immediately");
    assert!(
        engaged_after.is_ok(),
        "already-prepared server engages subsequent gate: {engaged_after:?}"
    );
    fixture.remove();
}
