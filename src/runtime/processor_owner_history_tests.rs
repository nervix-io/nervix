//! The owner history a processor unit stores its lifecycle in, as that history goes on.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of the lifecycle a unit leaves once its node learned that another node owns
//!   the unit, of a branch that begins there after that, of a unit that starts again under the same
//!   or a later ownership, of the lifecycle a unit leaves once its own ownership went on in a later
//!   history, and of the new owner's lifecycle, which none of them replaces.
//! - **Depends on.** The window fixture of the processor restore tests, the production owner
//!   histories, supervisor loop and state store.
//! - **Must not know.** How a replica compares lifecycles, or how state travels between nodes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::collections::BTreeMap;

use nervix_models::{CheckpointLineage, ClusterSchedule, NodeSchedule, ScheduledDomain};

use super::*;
use crate::{
    registry::PlannedClusterRevision,
    runtime::{
        branch_lifecycle_state::BranchLifecycleCheckpoint,
        test_fixtures::{test_event_relays, window_outputs},
    },
};

/// The owner history the unit's run begins in.
const FIRST_HISTORY: CheckpointLineage = CheckpointLineage::new(10);

/// The owner history that follows [`FIRST_HISTORY`], of the same owner or of another one.
const LATER_HISTORY: CheckpointLineage = CheckpointLineage::new(11);

/// The owner history that follows [`LATER_HISTORY`].
const LATEST_HISTORY: CheckpointLineage = CheckpointLineage::new(12);

/// The node the unit runs on.
const LOCAL: &str = "node-1";

/// Another node of the cluster.
const OTHER: &str = "node-2";

/// What one lifecycle says, and in whose time as owner it was formed.
#[derive(Debug, PartialEq, Eq)]
struct FormedLifecycle {
    history: CheckpointLineage,
    branches: BTreeSet<String>,
}

impl FormedLifecycle {
    fn of(lifecycle: &PersistedRuntimeStateEntry) -> Self {
        Self {
            history: lifecycle.lineage,
            branches: lifecycle_branches(&lifecycle.payload),
        }
    }

    /// The lifecycle formed in `history` that names each of `branches`.
    fn naming(history: CheckpointLineage, branches: &[&Option<BranchKey>]) -> Option<Self> {
        Some(Self {
            history,
            branches: branches
                .iter()
                .map(|branch| {
                    let key = branch.as_ref().expect("the fixture's branches have keys");
                    key.as_str().to_string()
                })
                .collect(),
        })
    }
}

/// The fixture's window processor as a unit `node-1` owns since [`FIRST_HISTORY`], over a state
/// store of its own.
struct OwnedUnit {
    fixture: OpenWindowFixture,
    runtime: Runtime,
    domain: DomainName,
    input: RelayBroadcast<RelayRecordBatch>,
    output: RelayOwnerTask,
    _directory: tempfile::TempDir,
}

impl OwnedUnit {
    fn new() -> Self {
        let fixture = OpenWindowFixture::new();
        let directory = tempfile::tempdir().expect("the state directory opens");
        let (runtime, domain) = fixture.runtime(Executor::default(), &directory);
        let output = fixture.start_output(&runtime, &domain);
        let unit = Self {
            fixture,
            runtime,
            domain,
            input: RelayBroadcast::with_capacity(nonzero_capacity(4)),
            output,
            _directory: directory,
        };
        let schedule = unit.learn_owner(LOCAL, FIRST_HISTORY);
        unit.install_identities(&schedule);
        unit
    }

    /// Makes this node learn that `owner` owns the unit since `history`, as a node does first when
    /// it applies a schedule. A unit the node lost still runs then.
    fn learn_owner(&self, owner: &str, history: CheckpointLineage) -> PlannedClusterRevision {
        let owner = named::<ClusterNodeName>(owner);
        let window = scheduled_model(nervix_models::Model::WindowProcessor(
            nervix_models::CreateWindowProcessor {
                labels: Default::default(),
                memory_request: None,
                name: named(self.fixture.processor.as_str()),
                from: nervix_models::ProcessorInputs::single(self.fixture.input_relay.clone()),
                output_routes: window_outputs(
                    self.fixture.output_relay.as_str(),
                    "SET seq = COUNT(input.seq)",
                ),
                parametrized_by: nervix_models::NodeParametrization::unparametrized(),
                width: messages(3),
                step: messages(3),
                state_limit: nervix_models::WindowStateLimit::Unbounded,
                mode: nervix_models::AckMode::Attached,
                filter_where: None,
                materialized_state: Vec::new(),
                error_arms: nervix_models::ErrorArms::NONE,
            },
        ))
        .placed_on(Some(owner.clone()), vec![owner]);
        let mut nodes: Vec<NodeSchedule> = test_event_relays(&[
            self.fixture.input_relay.as_str(),
            self.fixture.output_relay.as_str(),
        ]);
        nodes.push(window);
        let scheduled = ScheduledDomain::new(self.domain.clone(), nodes, Vec::new());
        let schedule = PlannedClusterRevision::of(&ClusterSchedule::from_iter([scheduled]))
            .expect("the schedule of the fixture's window is complete");
        self.runtime.install_checkpoint_lineages(
            &BTreeMap::from([(self.unit(), history)]),
            &schedule,
            &named(LOCAL),
        );
        schedule
    }

    /// Publishes whose state the unit's is by `schedule`, as a node does once it has stopped what
    /// the schedule takes away from it.
    fn install_identities(&self, schedule: &PlannedClusterRevision) {
        self.runtime.install_state_identities(
            &schedule
                .domains
                .get(&self.domain)
                .expect("the schedule holds the fixture's domain")
                .revision,
        );
    }

    fn unit(&self) -> DomainNodeUnitRef {
        DomainNodeUnitRef::new(
            DomainNodeRef::node_in(
                self.domain.clone(),
                ModelKind::WindowProcessor,
                self.fixture.processor.clone(),
            ),
            Unit::SINGLE,
        )
    }

    fn placement(&self) -> RuntimeStatePlacement {
        branch_lru_placement(&self.runtime, &self.domain, &self.fixture.template)
            .expect("the schedule places the unit's lifecycle")
    }

    fn start(&self) -> RunningProcessor {
        self.fixture
            .start(&self.runtime, &self.domain, &self.input, Vec::new())
    }

    /// Sends one row of `branch` and waits until its window holds it, so the unit runs the branch.
    async fn begin_branch(&self, branch: &Option<BranchKey>) {
        let (acks, completion) = AckSet::root();
        self.input
            .broadcast(self.fixture.input_batch(branch, 10, acks))
            .await
            .expect("the branch's row queues");
        assert_eq!(ack_outcome(completion).await, AckOutcome::Ack);
    }

    /// The lifecycle the node's store holds, which a restarted node goes on from.
    fn stored(&self) -> Option<FormedLifecycle> {
        let stored = self
            .runtime
            .stored_runtime_state_snapshot(&self.placement())
            .expect("the state store reads the lifecycle")?;
        Some(FormedLifecycle::of(&stored))
    }

    /// The lifecycle the node holds in memory, which it compares with its owner's as a replica.
    fn held(&self) -> Option<FormedLifecycle> {
        let held = self.runtime.branch_lifecycle(&self.placement())?.latest()?;
        Some(FormedLifecycle::of(held.snapshot()))
    }

    /// The history the window of `branch` is published in.
    async fn window_history(&self, branch: &Option<BranchKey>) -> CheckpointLineage {
        let placement = self
            .fixture
            .window_placement(&self.runtime, &self.domain, branch);
        self.runtime
            .replicated_window_processor_state(placement)
            .expect("the window state is placed")
            .latest_snapshot(self.runtime.executor())
            .await
            .expect("the published window encodes")
            .lineage
    }

    /// Leaves this node the lifecycle another owner formed in [`LATER_HISTORY`], which names each
    /// of `branches` and is the owner's first, in its store and in memory, as a replica keeps it.
    fn keep_new_owners_lifecycle(&self, branches: &[&Option<BranchKey>]) {
        let entries = branches
            .iter()
            .map(|branch| BranchSnapshotEntry {
                key: (*branch).clone(),
                last_ingestion: Timestamp::from_unix_nanos(1_000),
                incarnation: 1,
                wasm: nervix_models::BranchWasmStates::none(),
                claimed_in: None,
            })
            .collect::<Vec<_>>();
        let lifecycle = PersistedRuntimeStateEntry {
            lineage: LATER_HISTORY,
            lsm: 1,
            payload: encode_branch_lru_snapshot(&entries, None)
                .expect("a current lifecycle encodes"),
        };
        let placement = self.placement();
        self.runtime
            .inner
            .state_store
            .as_ref()
            .expect("the runtime has a state store")
            .persist_captured_snapshot(&placement, &lifecycle)
            .expect("the new owner's lifecycle is stored");
        self.runtime
            .replicated_branch_lifecycle(&placement)
            .install(StdArc::new(BranchLifecycleCheckpoint::new(lifecycle)));
    }

    async fn end(self) {
        self.output
            .stop(TaskStopWait::Finish { report_after: WAIT })
            .await
            .expect("the fixture relay owner stops");
    }
}

fn messages(count: u64) -> nervix_models::WindowBound {
    nervix_models::WindowBound {
        messages: Some(count),
        duration: None,
    }
}

/// A node learns that another node owns the unit while the unit still runs here. Everything the
/// unit stores from then on, its last lifecycle included, belongs to its own time as owner: marked
/// as the new owner's, it would win against the new owner's own lifecycle once this node keeps that
/// one's copy.
#[nervix_primitives::test]
async fn a_unit_another_node_took_over_stores_its_last_lifecycle_in_its_own_history() {
    let unit = OwnedUnit::new();
    let alpha = string_branch_key("tenant", "alpha");
    let gamma = string_branch_key("tenant", "gamma");
    let processor = unit.start();
    unit.begin_branch(&alpha).await;

    unit.learn_owner(OTHER, LATER_HISTORY);
    // Input the unit took before its node stops it may still begin a branch.
    unit.begin_branch(&gamma).await;
    processor.stop().await;

    let expected = FormedLifecycle::naming(FIRST_HISTORY, &[&alpha, &gamma]);
    assert_eq!(unit.stored(), expected);
    assert_eq!(unit.held(), expected);
    unit.end().await;
}

/// The new owner may begin a branch of the same key, whose window is another one. A branch that
/// begins on the unit its node has lost keeps its window in the unit's own time as owner, like the
/// branches the unit had before.
#[nervix_primitives::test]
async fn a_branch_that_begins_on_a_lost_unit_keeps_its_window_in_the_units_history() {
    let unit = OwnedUnit::new();
    let alpha = string_branch_key("tenant", "alpha");
    let gamma = string_branch_key("tenant", "gamma");
    let processor = unit.start();
    unit.begin_branch(&alpha).await;

    unit.learn_owner(OTHER, LATER_HISTORY);
    unit.begin_branch(&gamma).await;

    assert_eq!(unit.window_history(&alpha).await, FIRST_HISTORY);
    assert_eq!(unit.window_history(&gamma).await, FIRST_HISTORY);
    processor.stop().await;
    unit.end().await;
}

/// The checkpoint a unit hands over is its own as well, and so is the lifecycle it leaves behind
/// for a rollback.
#[nervix_primitives::test]
async fn a_unit_that_is_handed_over_leaves_its_lifecycle_in_its_own_history() {
    let unit = OwnedUnit::new();
    let alpha = string_branch_key("tenant", "alpha");
    let processor = unit.start();
    unit.begin_branch(&alpha).await;

    unit.learn_owner(OTHER, LATER_HISTORY);
    processor.handoff().await;

    let expected = FormedLifecycle::naming(FIRST_HISTORY, &[&alpha]);
    assert_eq!(unit.stored(), expected);
    assert_eq!(unit.held(), expected);
    unit.end().await;
}

/// A change can fail on a node after the node learned the unit's new owner. The node then puts back
/// the unit the change had stopped, until it applies the change again. That unit still runs in its
/// own time as owner.
#[nervix_primitives::test]
async fn a_unit_put_back_after_a_failed_change_goes_on_in_its_own_history() {
    let unit = OwnedUnit::new();
    let alpha = string_branch_key("tenant", "alpha");
    let gamma = string_branch_key("tenant", "gamma");
    let processor = unit.start();
    unit.begin_branch(&alpha).await;

    unit.learn_owner(OTHER, LATER_HISTORY);
    processor.stop().await;
    let processor = unit.start();
    unit.begin_branch(&gamma).await;
    unit.learn_owner(OTHER, LATER_HISTORY);
    processor.stop().await;

    let expected = FormedLifecycle::naming(FIRST_HISTORY, &[&alpha, &gamma]);
    assert_eq!(unit.stored(), expected);
    assert_eq!(unit.held(), expected);
    unit.end().await;
}

/// A unit its node owns again, after another node owned it, starts in the history that ownership
/// began with, and not in the one its node left before.
#[nervix_primitives::test]
async fn a_unit_its_node_owns_again_goes_on_in_the_latest_history() {
    let unit = OwnedUnit::new();
    let alpha = string_branch_key("tenant", "alpha");
    let gamma = string_branch_key("tenant", "gamma");
    let processor = unit.start();
    unit.begin_branch(&alpha).await;
    let schedule = unit.learn_owner(OTHER, LATER_HISTORY);
    processor.stop().await;
    unit.install_identities(&schedule);

    let schedule = unit.learn_owner(LOCAL, LATEST_HISTORY);
    unit.install_identities(&schedule);
    let processor = unit.start();
    unit.begin_branch(&gamma).await;
    processor.stop().await;

    let expected = FormedLifecycle::naming(LATEST_HISTORY, &[&alpha, &gamma]);
    assert_eq!(unit.stored(), expected);
    assert_eq!(unit.held(), expected);
    unit.end().await;
}

/// A unit of a stopped domain keeps its owner, whose history can go on meanwhile, as it does when
/// the owner joins the cluster again. The unit starts in that history with its domain.
#[nervix_primitives::test]
async fn a_unit_whose_domain_starts_again_goes_on_in_the_history_that_began_meanwhile() {
    let unit = OwnedUnit::new();
    let alpha = string_branch_key("tenant", "alpha");
    let gamma = string_branch_key("tenant", "gamma");
    let processor = unit.start();
    unit.begin_branch(&alpha).await;
    processor.stop().await;

    let schedule = unit.learn_owner(LOCAL, LATER_HISTORY);
    unit.install_identities(&schedule);
    let processor = unit.start();
    unit.begin_branch(&gamma).await;
    processor.stop().await;

    let expected = FormedLifecycle::naming(LATER_HISTORY, &[&alpha, &gamma]);
    assert_eq!(unit.stored(), expected);
    assert_eq!(unit.held(), expected);
    unit.end().await;
}

/// An owner that stays goes on into a later history of its own with the unit it runs, so whatever
/// it stores from then on belongs to that history.
#[nervix_primitives::test]
async fn a_unit_whose_owner_stays_stores_its_last_lifecycle_in_the_later_history() {
    let unit = OwnedUnit::new();
    let alpha = string_branch_key("tenant", "alpha");
    let gamma = string_branch_key("tenant", "gamma");
    let processor = unit.start();
    unit.begin_branch(&alpha).await;

    unit.learn_owner(LOCAL, LATER_HISTORY);
    unit.begin_branch(&gamma).await;
    processor.stop().await;

    let expected = FormedLifecycle::naming(LATER_HISTORY, &[&alpha, &gamma]);
    assert_eq!(unit.stored(), expected);
    assert_eq!(unit.held(), expected);
    unit.end().await;
}

/// A node that already keeps the new owner's lifecycle keeps it while it ends the unit it lost: the
/// former owner's last lifecycle has a higher number, but its owner's time is over.
#[nervix_primitives::test]
async fn a_units_last_lifecycle_never_replaces_the_new_owners() {
    let unit = OwnedUnit::new();
    let alpha = string_branch_key("tenant", "alpha");
    let beta = string_branch_key("tenant", "beta");
    let gamma = string_branch_key("tenant", "gamma");
    let processor = unit.start();
    unit.begin_branch(&alpha).await;
    unit.begin_branch(&gamma).await;

    unit.learn_owner(OTHER, LATER_HISTORY);
    unit.keep_new_owners_lifecycle(&[&alpha, &beta]);
    processor.stop().await;

    let expected = FormedLifecycle::naming(LATER_HISTORY, &[&alpha, &beta]);
    assert_eq!(unit.stored(), expected);
    assert_eq!(unit.held(), expected);
    unit.end().await;
}
