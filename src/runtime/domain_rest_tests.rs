//! What a domain's pause, its end and a rebuild make of the domain's processor units, and what a node
//! reads while they rest.
//!
//! Layer: test harness.
//!
//! - **Owns.** The course each kind of unit gets at every step of a paused domain's drain, as its node
//!   starts it, once the domain runs on and as its execution leaves the node, the flush a guest is
//!   asked for as it comes to rest, and what a reading at rest counts.
//! - **Depends on.** The production drain steps, the withdrawal of an execution and the runtime's test
//!   fixtures.
//! - **Must not know.** What a unit's processor does on a course, or how a coordinator compares the
//!   readings of the nodes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_models::{DomainStatus, SchemaFingerprint};

use super::*;
use crate::{runtime::test_fixtures::place_test_units, runtime_ack::AckSet};

/// The runtime revision whose application paused the domain.
const PAUSED_AT: u64 = 7;

/// The revision that let the domain run on after that pause.
const RESUMED_AT: u64 = PAUSED_AT + 1;

/// The courses of the three units of a [`PausedNode`].
#[derive(Debug, PartialEq, Eq)]
struct Courses {
    window: UnitCourse,
    guest: UnitCourse,
    reorderer: UnitCourse,
}

impl Courses {
    fn all(course: UnitCourse) -> Self {
        Self {
            window: course,
            guest: course,
            reorderer: course,
        }
    }

    /// The courses of units that rest, of which only a window and a guest have anything to leave.
    fn at_rest() -> Self {
        Self {
            window: UnitCourse::Rests,
            guest: UnitCourse::Rests,
            reorderer: UnitCourse::RunsOn,
        }
    }
}

/// A node that runs a window, a WASM guest and a reorderer of one domain.
struct PausedNode {
    runtime: Runtime,
    domain: DomainName,
    window: NodeRef,
    guest: NodeRef,
    reorderer: NodeRef,
}

impl PausedNode {
    fn new() -> Self {
        let processor = |kind, name| NodeRef::new(kind, named::<ModelName>(name));
        let node = Self {
            runtime: Runtime::default(),
            domain: domain("resting"),
            window: processor(ModelKind::WindowProcessor, "totals"),
            guest: processor(ModelKind::WasmProcessor, "summarizing"),
            reorderer: processor(ModelKind::Reorderer, "ordering"),
        };
        node.install();
        node
    }

    /// Installs the domain's execution with a handle for each unit, as a build of the domain does.
    fn install(&self) {
        install_test_domain_revision(
            &self.runtime,
            &self.domain,
            self.revision_on(&Self::here()),
            DomainRoutingSnapshot::default(),
        );
        let mut execution = self
            .runtime
            .inner
            .executions
            .get_mut(&self.domain)
            .assured("the execution was installed above");
        for processor in self.processors() {
            let (commands, _unanswered) = mpsc::channel(1);
            let ended = nervix_primitives::task::spawn(async {});
            execution.node_tasks.insert(
                Self::unit_of(processor),
                scheduled_unit_without_reads(commands, ended),
            );
        }
    }

    /// The node the tests run on.
    fn here() -> ClusterNodeName {
        named("node-1")
    }

    fn processors(&self) -> [&NodeRef; 3] {
        [&self.window, &self.guest, &self.reorderer]
    }

    fn unit_of(processor: &NodeRef) -> NodeUnitRef {
        NodeUnitRef::new(processor.clone(), Unit::SINGLE)
    }

    /// A revision of the domain that runs every unit on `owner`.
    fn revision_on(&self, owner: &ClusterNodeName) -> Arc<ExecutionRevision> {
        let mut revision = test_execution_revision(&self.domain, Vec::new());
        for processor in self.processors() {
            place_test_units(&mut revision, processor, [Unit::SINGLE], owner);
        }
        revision
    }

    /// Begins `step` of the drain of the pause at `revision`.
    fn begin(&self, revision: u64, step: PausedDrainStep, ending: &[NodeRef]) {
        self.runtime
            .begin_paused_drain_step(&self.domain, revision, step, ending);
    }

    fn courses(&self) -> Courses {
        let execution = self
            .runtime
            .inner
            .executions
            .get(&self.domain)
            .assured("the execution stays installed until the test withdraws it");
        self.courses_in(&execution)
    }

    fn courses_in(&self, execution: &DomainExecution) -> Courses {
        let course_of = |processor: &NodeRef| {
            execution
                .node_tasks
                .get(&Self::unit_of(processor))
                .assured("the execution holds a handle for every unit")
                .current_course()
        };
        Courses {
            window: course_of(&self.window),
            guest: course_of(&self.guest),
            reorderer: course_of(&self.reorderer),
        }
    }

    /// Takes the domain's execution off this node for `desired` and returns what its units were told.
    fn withdraw_for(&self, desired: Option<&ExecutionRevision>) -> Courses {
        let withdrawn = self
            .runtime
            .withdraw_domain_execution(&self.domain, desired, Some(&Self::here()))
            .assured("the node runs the execution the test installed");
        assert!(
            !self.runtime.inner.executions.contains_key(&self.domain),
            "a withdrawn execution is off the node"
        );
        self.courses_in(&withdrawn)
    }

    /// The part one branch of `processor` takes in the domain's force flushes.
    fn flushes_of(&self, processor: &NodeRef) -> DomainForceFlushParticipant {
        let counters = self
            .runtime
            .node_quiesce_counters(&self.domain, processor.clone());
        self.runtime.force_flush_participant(&self.domain, counters)
    }

    fn reading_at_rest(&self) -> DomainRestStatus {
        self.runtime
            .domain_rest_status(&self.domain)
            .rest
            .assured("a reading at rest says what moves in the domain")
    }

    /// Installs the domain in `status`, as the node's application of the cluster's state does.
    fn enter(&self, status: DomainStatus) {
        let mut state = unpaced_domain_state(self.domain.as_str());
        state.status = status;
        self.runtime
            .sync_domains(&BTreeMap::from([(self.domain.clone(), state)]));
    }

    fn starting_courses(&self) -> Courses {
        let starting = |processor: &NodeRef| {
            self.runtime
                .starting_unit_course(&self.domain, processor.kind)
        };
        Courses {
            window: starting(&self.window),
            guest: starting(&self.guest),
            reorderer: starting(&self.reorderer),
        }
    }
}

/// Completes the flush `participant` owes, and answers whether it owed one.
fn flushed(participant: &mut DomainForceFlushParticipant) -> bool {
    let owed = participant
        .pending_completion()
        .assured("the node keeps the domain's flushes for as long as the test runs");
    match owed {
        Some(flush) => flush.complete(),
        None => false,
    }
}

#[nervix_primitives::test]
async fn only_units_that_send_results_in_time_rest_while_a_paused_domain_drains() {
    let node = PausedNode::new();
    node.begin(PAUSED_AT, PausedDrainStep::Release, &[]);
    assert_eq!(node.courses(), Courses::all(UnitCourse::RunsOn));
    node.begin(PAUSED_AT, PausedDrainStep::Rest, &[]);
    assert_eq!(node.courses(), Courses::at_rest());
    // A record that waits for a state can need a window's result, so a drain can go back a step.
    node.begin(PAUSED_AT, PausedDrainStep::Release, &[]);
    assert_eq!(node.courses(), Courses::all(UnitCourse::RunsOn));
}

#[nervix_primitives::test]
async fn units_whose_state_a_change_ends_learn_it_at_every_step_of_the_drain() {
    let node = PausedNode::new();
    let ending = [node.window.clone(), node.reorderer.clone()];
    for (step, guest) in [
        (PausedDrainStep::Release, UnitCourse::RunsOn),
        (PausedDrainStep::Rest, UnitCourse::Rests),
    ] {
        node.begin(PAUSED_AT, step, &ending);
        assert_eq!(
            node.courses(),
            Courses {
                window: UnitCourse::Ends,
                guest,
                reorderer: UnitCourse::Ends,
            },
            "{step:?}"
        );
    }
}

/// The change that paused the domain may never apply, as after a drain that ran out of time. The
/// units it would have ended or replaced go on.
#[nervix_primitives::test]
async fn every_unit_goes_on_once_its_domain_runs_on() {
    let node = PausedNode::new();
    node.begin(
        PAUSED_AT,
        PausedDrainStep::Rest,
        std::slice::from_ref(&node.reorderer),
    );
    node.runtime
        .let_units_run_on(&node.domain, Some(RESUMED_AT));
    assert_eq!(node.courses(), Courses::all(UnitCourse::RunsOn));
}

/// A question can reach its node late, after its coordinator gave up on it. Nothing would let the
/// units run on that it put to rest then, so it leaves them alone, and only a later pause rests them.
#[nervix_primitives::test]
async fn a_question_about_a_pause_that_is_over_leaves_the_units_alone() {
    let node = PausedNode::new();
    let mut guest = node.flushes_of(&node.guest);
    node.runtime
        .let_units_run_on(&node.domain, Some(RESUMED_AT));
    for revision in [PAUSED_AT, RESUMED_AT] {
        node.begin(revision, PausedDrainStep::Rest, &[]);
        assert_eq!(node.courses(), Courses::all(UnitCourse::RunsOn));
        assert!(!flushed(&mut guest), "nothing pauses the guest's domain");
    }
    node.begin(RESUMED_AT + 1, PausedDrainStep::Rest, &[]);
    assert_eq!(node.courses(), Courses::at_rest());
}

#[nervix_primitives::test]
async fn a_unit_starts_at_rest_only_while_its_domain_is_paused() {
    let node = PausedNode::new();
    assert_eq!(
        node.starting_courses(),
        Courses::all(UnitCourse::RunsOn),
        "a domain this node has no state of pauses nothing"
    );
    node.enter(DomainStatus::Paused);
    assert_eq!(node.starting_courses(), Courses::at_rest());
    for status in [DomainStatus::Running, DomainStatus::Stopping] {
        node.enter(status.clone());
        assert_eq!(
            node.starting_courses(),
            Courses::all(UnitCourse::RunsOn),
            "{status:?}"
        );
    }
}

/// A guest can have collected a total that no record waits for, and the rebuild behind the pause ends
/// it. It is asked for its flush as it comes to rest, when what was on its way has reached it, and no
/// round of the same rest asks again, or the rounds would keep each other going.
#[nervix_primitives::test]
async fn a_guest_flushes_once_as_it_comes_to_rest() {
    let node = PausedNode::new();
    let mut guest = node.flushes_of(&node.guest);
    let mut window = node.flushes_of(&node.window);
    let mut reorderer = node.flushes_of(&node.reorderer);
    node.begin(PAUSED_AT, PausedDrainStep::Release, &[]);
    assert!(
        !flushed(&mut guest),
        "a guest that runs on keeps collecting"
    );

    node.begin(PAUSED_AT, PausedDrainStep::Rest, &[]);
    assert_eq!(
        node.reading_at_rest().graph_work,
        1,
        "the drain waits for the flush the guest owes"
    );
    assert!(flushed(&mut guest));
    assert_eq!(node.reading_at_rest().graph_work, 0);
    node.begin(PAUSED_AT, PausedDrainStep::Rest, &[]);
    assert!(!flushed(&mut guest), "the guest rests already");

    node.begin(PAUSED_AT, PausedDrainStep::Release, &[]);
    node.begin(PAUSED_AT, PausedDrainStep::Rest, &[]);
    assert!(flushed(&mut guest), "the guest ran on in between");
    for other in [&mut window, &mut reorderer] {
        assert!(!flushed(other), "only a guest is promised a flush");
    }
}

#[nervix_primitives::test]
async fn a_guest_whose_state_ends_flushes_before_the_change() {
    let node = PausedNode::new();
    let mut guest = node.flushes_of(&node.guest);
    node.begin(
        PAUSED_AT,
        PausedDrainStep::Rest,
        std::slice::from_ref(&node.guest),
    );
    assert_eq!(node.courses().guest, UnitCourse::Ends);
    assert!(flushed(&mut guest));
}

#[nervix_primitives::test]
async fn a_reading_at_rest_tells_work_in_motion_from_records_that_wait() {
    let node = PausedNode::new();
    let still = node.reading_at_rest();
    assert_eq!(
        still,
        DomainRestStatus {
            graph_work: 0,
            unparked_acks: 0,
            relay_admissions: 0,
        }
    );

    let window = node
        .runtime
        .node_quiesce_counters(&node.domain, node.window.clone());
    window.admit(1);
    assert_eq!(node.reading_at_rest().graph_work, 1);
    window.withdraw_admitted(1);
    assert_eq!(node.reading_at_rest(), still);

    let roots = node.runtime.domain_ack_root_tracker(&node.domain);
    let (record, _source) = AckSet::tracked_root(roots);
    assert_eq!(node.reading_at_rest().unparked_acks, 1);
    let waiting_for_a_state = record.park_guard();
    let status = node.runtime.domain_rest_status(&node.domain);
    assert_eq!(status.rest, Some(still), "a parked record moves nothing");
    assert_eq!(
        status.outstanding_acks, 1,
        "the drain still knows that a record waits"
    );
    drop(waiting_for_a_state);
    record.ack_success();
    assert_eq!(node.reading_at_rest(), still);
}

/// The relays end beside the units, and the same node runs every unit on once the rebuild is through.
#[nervix_primitives::test]
async fn a_rebuild_in_place_leaves_what_falls_due_to_the_units_that_follow() {
    let node = PausedNode::new();
    let desired = node.revision_on(&PausedNode::here());
    assert_eq!(
        node.withdraw_for(Some(&desired)),
        Courses::all(UnitCourse::Rests)
    );
}

#[nervix_primitives::test]
async fn a_rebuild_that_moves_the_units_hands_them_over() {
    let node = PausedNode::new();
    let desired = node.revision_on(&named("node-2"));
    assert_eq!(
        node.withdraw_for(Some(&desired)),
        Courses::all(UnitCourse::HandedOver)
    );
}

/// A stop and an orderly end of the node build nothing next, and whoever starts the domain again goes
/// on from the state the units leave.
#[nervix_primitives::test]
async fn an_execution_that_ends_without_a_next_one_leaves_what_falls_due_in_its_state() {
    let node = PausedNode::new();
    assert_eq!(node.withdraw_for(None), Courses::all(UnitCourse::Rests));
}

/// Nobody goes on from the state of a unit that the change drops, or that keeps its state under
/// another identity afterwards, whether the unit moves or not.
#[nervix_primitives::test]
async fn a_rebuild_that_no_state_outlives_ends_the_units() {
    for (owner, kept) in [
        ("node-1", UnitCourse::Rests),
        ("node-2", UnitCourse::HandedOver),
    ] {
        let node = PausedNode::new();
        let mut desired = node.revision_on(&named(owner));
        let altered = Arc::get_mut(&mut desired)
            .assured("the revision was built here and is not shared yet")
            .nodes
            .get_mut(&node.window)
            .assured("the revision places the window");
        altered.schema_fingerprint = SchemaFingerprint::from_digest([8; 32]);
        assert_eq!(
            node.withdraw_for(Some(&desired)),
            Courses {
                window: UnitCourse::Ends,
                guest: kept,
                reorderer: kept,
            },
            "{owner}"
        );
    }
    let node = PausedNode::new();
    let without_the_units = test_execution_revision(&node.domain, Vec::new());
    assert_eq!(
        node.withdraw_for(Some(&without_the_units)),
        Courses::all(UnitCourse::Ends)
    );
}
