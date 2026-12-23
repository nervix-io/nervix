//! A window's result that falls due while the unit of its branch moves or is replaced.
//!
//! Layer: test harness.
//!
//! - **Owns.** The delivery invariant of a processor's timer across the end of its branch: exactly
//!   one of the branch a change ends and the branch that continues it sends the result, whatever
//!   moment of the change the time runs out at.
//! - **Depends on.** The production branch loop with its timers and its last flush, the hold, the
//!   drain and the freeze of a planned move, a domain clock the check holds, the open window
//!   fixture and the server Shuttle runner.
//! - **Must not know.** How a copy travels between nodes, or what decides a move.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_interconnect::{EntityDrainRequest, EntityDrainStep, EntityGatePurpose};
use nervix_models::{AckMode, CheckpointLineage, CoordinationIdentity, EntityGateTargets};

use super::*;
use crate::runtime_ack::AckRootTracker;

/// How long the window is in its domain's time, and how long a hold may take to be taken up.
/// Shuttle ends a wait of less than a year at once, so a branch that waits for this window goes on
/// only once the check moves the domain's clock.
const TWO_YEARS: Duration = Duration::from_secs(2 * 365 * 24 * 60 * 60);

/// The lifetime of the one branch, which every branch that continues it keeps.
const INCARNATION: u64 = 5;

/// Room in the relay for more results than any check may see, so no branch waits for a reader.
const RELAY_ROOM: usize = 4;

/// The instant the window's one row came at, as the fixture stamps it.
fn opened_at() -> Timestamp {
    Timestamp::from_unix_nanos(1_000)
}

/// The instant the window's time runs out at.
fn due_at() -> Timestamp {
    opened_at()
        .checked_add(TWO_YEARS)
        .assured("two years after the epoch is a timestamp")
}

fn coordination() -> CoordinationIdentity {
    CoordinationIdentity::new(named("coordinator"), 7, 11)
}

/// The one result of the window: how many rows it counted.
fn one_result() -> Vec<RuntimeValue> {
    vec![RuntimeValue::I64(1)]
}

impl OpenWindowFixture {
    /// The same processor with windows that are `width` long instead of three messages, writing to
    /// the relay `services` serves.
    fn timed(width: Duration, services: Arc<RelayBoundaryServices>) -> Self {
        let mut fixture = Self::new();
        let window = fixture
            .template
            .processors
            .get_mut(&fixture.processor)
            .assured("the fixture's template holds its processor");
        let RelayProcessorOperationTemplate::WindowProcessor {
            width_messages,
            step_messages,
            width_duration,
            step_duration,
            ..
        } = &mut window.operation
        else {
            panic!("the fixture's processor is a window processor");
        };
        *width_messages = None;
        *step_messages = None;
        *width_duration = Some(width);
        *step_duration = Some(width);
        fixture.template.relays.insert(
            fixture.output_relay.clone(),
            RelayProcessorRelayTemplate { services },
        );
        fixture
    }
}

/// How a node ends the branch of a unit that moved away.
#[derive(Clone, Copy, Debug)]
enum Departure {
    /// It swaps the unit out and takes over what the branch had pending.
    Swap,
    /// It ends the whole execution of the domain, to build the domain anew. The move's hold can end
    /// as soon as that execution left the node, whether the branch has ended or not.
    Rebuild,
}

/// A window that one row of acme opened, on the node that runs it while a change ends its branch.
struct ChangedWindow {
    fixture: OpenWindowFixture,
    domain: DomainName,
    acme: Option<BranchKey>,
    node: Runtime,
    branch: ProcessorBranchTask,
    /// The owner of the relay the window writes to. A node that continues the window writes to the
    /// same relay.
    output: RelayOwnerTask,
    results: RelayRuntimeFanIn,
}

impl ChangedWindow {
    async fn open() -> Self {
        let fanout = RelayBoundaryFanout::direct_with_capacity(nonzero_capacity(RELAY_ROOM));
        let results =
            RelayRuntimeFanIn::new(fanout.runtime_consumer_receiver_for_mode(AckMode::Attached));
        let services = RelayBoundaryServices::new(
            fanout,
            1,
            0,
            Vec::new(),
            None,
            RelayPartitioning::Whole,
            Arc::new(AckRootTracker::default()),
        );
        let fixture = OpenWindowFixture::timed(TWO_YEARS, Arc::new(services));
        let domain = domain("changed");
        let acme = string_branch_key("tenant", "acme");
        let node = Self::node_at(&fixture, &domain, opened_at());
        let output = fixture.start_output(&node, &domain);
        let payload = fixture
            .open_window(
                node.executor(),
                &OpenBranch {
                    key: acme.clone(),
                    incarnation: INCARNATION,
                    latency: 7,
                },
            )
            .await;
        let opened = PersistedRuntimeStateEntry {
            lineage: CheckpointLineage::new(0),
            lsm: 1,
            payload,
        };
        node.resumed_window_processor_state(
            fixture.window_placement(&node, &domain, &acme),
            Some(opened),
        )
        .assured("the node places the window it opens");
        let branch = fixture
            .build_branch(
                &node,
                &domain,
                &acme,
                ProcessorBranchLifetime::Restored,
                INCARNATION,
            )
            .await;
        Self {
            fixture,
            domain,
            acme,
            node,
            branch,
            output,
            results,
        }
    }

    /// A node with the domain and its processor, whose domain clock stands at `now` until the check
    /// moves it.
    fn node_at(fixture: &OpenWindowFixture, domain: &DomainName, now: Timestamp) -> Runtime {
        let node = Runtime::default();
        install_unpaced_test_domain(&node, domain);
        publish_state_identity(
            &node,
            domain,
            ModelKind::WindowProcessor,
            fixture.processor.clone(),
        );
        fixture.publish_relay_schemas(&node, domain);
        node.domain_clock_lifecycle(domain)
            .assured("the node installed the domain above")
            .hold(now);
        let read = node
            .bind_domain_clock(domain)
            .assured("the node installed the domain above")
            .snapshot()
            .assured("the held clock is readable");
        assert_eq!(read.now(), now, "the clock stands where the check holds it");
        node
    }

    fn unit(&self) -> &NodeUnitRef {
        &self.fixture.template.owner
    }

    /// The clock of the node that runs the window. Holding it at [`due_at`] runs the window's time
    /// out.
    fn clock(&self) -> DomainClockLifecycle {
        self.node
            .domain_clock_lifecycle(&self.domain)
            .assured("the node has the domain installed")
    }

    /// Holds and freezes the window's unit, as the planned move of any unit in its placement group
    /// does.
    async fn freeze(&self) {
        let deadline = Instant::now()
            .checked_add(TWO_YEARS)
            .assured("the monotonic clock represents the check's instants");
        self.node
            .engage_entity_gate_operation(
                &coordination(),
                &self.domain,
                &[],
                &EntityGateTargets::Units(vec![self.unit().clone()]),
                EntityGatePurpose::OwnershipHandoff,
                EntityGateLease {
                    deadline,
                    reason: "the check moves the window",
                },
            )
            .await
            .assured("the node holds the window's unit");
        let held = self
            .node
            .entity_drain(&EntityDrainRequest {
                coordination: coordination(),
                gate: coordination(),
                domain: self.domain.clone(),
                step: EntityDrainStep::Settle,
            })
            .assured("the node keeps the hold it was asked for");
        let settled = self
            .node
            .drain_held_entity_gate(held, |_, _, _| Ok(()), |_| {})
            .await
            .assured("the check keeps the hold until its drain ended");
        assert!(settled.is_drained(), "an open window holds up no drain");
    }

    /// Copies the frozen window for its next owner, as the move of its unit does.
    async fn copy(&self) -> PersistedRuntimeStateEntry {
        let (response, published) = oneshot::channel();
        self.branch
            .commands
            .send(ProcessorBranchCommand::Checkpoint {
                purpose: ProcessorCheckpointPurpose::OwnershipHandoff,
                response,
            })
            .await
            .assured("the branch runs until the check ends it");
        published
            .await
            .assured("the branch answers its checkpoint")
            .assured("the window publishes its state");
        self.node
            .replicated_window_processor_state(self.fixture.window_placement(
                &self.node,
                &self.domain,
                &self.acme,
            ))
            .assured("the node places the window it runs")
            .latest_snapshot(self.node.executor())
            .await
            .assured("the published window encodes")
    }

    /// Ends the hold, as the end of a move and a move that is called off both do.
    fn release(&self) -> impl Future<Output = ()> + Send + use<> {
        let node = self.node.clone();
        let domain = self.domain.clone();
        async move {
            node.release_entity_gate_operation(&coordination(), &domain)
                .await
                .assured("the node releases the hold it has, if it has one");
        }
    }

    /// Ends the branch once its unit runs on another node.
    async fn depart(&self, departure: Departure) {
        match departure {
            Departure::Swap => self.swap_out().await,
            Departure::Rebuild => {
                let releasing = nervix_primitives::task::spawn(self.release());
                self.end_branch_in(ProcessorBranchStopMode::Detach).await;
                releasing
                    .await
                    .assured("the task that ends the hold runs to its end");
            }
        }
    }

    /// Swaps the unit out, whether it moved away or is replaced in place.
    async fn swap_out(&self) {
        let (response, handoff) = oneshot::channel();
        self.end_branch_in(ProcessorBranchStopMode::Handoff(response))
            .await;
        let handoff = handoff.await.assured("a branch swapped out hands over");
        assert_eq!(handoff.incarnation, INCARNATION);
        assert!(handoff.pending_materialized.is_empty());
    }

    async fn end_branch_in(&self, mode: ProcessorBranchStopMode) {
        self.fixture
            .end_branch(&self.node, &self.domain, &self.acme, &self.branch, mode)
            .await;
    }

    /// Runs the branch that continues the window from `copy` on the node the unit moved to, from
    /// the window's deadline on until that branch ends.
    async fn continue_elsewhere(&self, copy: PersistedRuntimeStateEntry) {
        let destination = Self::node_at(&self.fixture, &self.domain, due_at());
        destination
            .resumed_window_processor_state(
                self.fixture
                    .window_placement(&destination, &self.domain, &self.acme),
                Some(copy),
            )
            .assured("the destination places the window it takes over");
        self.continue_on(&destination).await;
    }

    /// Runs the branch that replaces the ended one on its own node until that branch ends.
    async fn continue_here(&self) {
        self.continue_on(&self.node).await;
    }

    async fn continue_on(&self, node: &Runtime) {
        let successor = self
            .fixture
            .build_branch(
                node,
                &self.domain,
                &self.acme,
                ProcessorBranchLifetime::Restored,
                INCARNATION,
            )
            .await;
        self.fixture
            .end_branch(
                node,
                &self.domain,
                &self.acme,
                &successor,
                ProcessorBranchStopMode::Detach,
            )
            .await;
    }

    /// Every result that reached the window's relay, once no branch can send another. The relay's
    /// owner hands on one batch at a time, so they are taken while it stops.
    async fn results(self) -> Vec<RuntimeValue> {
        self.release().await;
        let Self {
            output,
            mut results,
            ..
        } = self;
        let mut stopping = std::pin::pin!(output.stop(TaskStopWait::Finish {
            report_after: Duration::from_secs(1),
        }));
        let mut counts = Vec::new();
        loop {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::select! {
                biased;
                batch = results.recv() => {
                    let batch = batch.assured("the fixture's template keeps the relay open");
                    counts.append(&mut Self::counted_rows(batch));
                }
                stopped = &mut stopping => {
                    stopped.assured("the relay owner hands on what it holds and stops");
                    break;
                }
            }
        }
        // The owner can hand on its last batch between the two looks above.
        while let RelayTryRecv::Batch(batch) = results.try_recv() {
            counts.append(&mut Self::counted_rows(batch));
        }
        counts
    }

    /// How many rows each result in `batch` counted.
    fn counted_rows(batch: RelayRecordBatch) -> Vec<RuntimeValue> {
        let mut counts = Vec::new();
        for index in 0..batch.record_batch().num_rows() {
            let row = batch.runtime_row(index).assured("the batch has this row");
            counts.push(row_value(&row, "samples").assured("a result counts its rows"));
        }
        batch.ack_success();
        counts
    }
}

/// The time runs out between the copy of the window and the end of its branch. The copy still has
/// the window, so the next owner sends the result, and the branch that moved away leaves it alone,
/// whether its node swaps the unit out or ends the domain's whole execution.
#[nervix_primitives::test]
async fn a_moved_window_leaves_a_result_due_after_its_copy_to_its_next_owner() {
    for departure in [Departure::Swap, Departure::Rebuild] {
        nervix_primitives::task::consume_budget().await;
        let window = ChangedWindow::open().await;
        window.freeze().await;
        let copy = window.copy().await;
        window.clock().hold(due_at());
        window.depart(departure).await;
        window.continue_elsewhere(copy).await;
        assert_eq!(
            window.results().await,
            one_result(),
            "{departure:?}: exactly one of the two nodes sends the result"
        );
    }
}

/// A move that is called off gives the window back to its branch, copy or not: what fell due
/// meanwhile leaves from the branch, and the branch that replaces it later doesn't send it again.
#[nervix_primitives::test]
async fn a_window_whose_move_is_called_off_sends_what_fell_due_meanwhile() {
    let window = ChangedWindow::open().await;
    window.freeze().await;
    drop(window.copy().await);
    window.clock().hold(due_at());
    window.release().await;
    window.swap_out().await;
    window.continue_here().await;
    assert_eq!(window.results().await, one_result());
}

/// The commit that moves the window alters it as well, so its next owner reads another state than
/// the one the move copied. The branch that ends is the last one with the window, and sends what
/// fell due.
#[nervix_primitives::test]
async fn a_moved_window_that_the_same_commit_alters_sends_what_fell_due_after_its_copy() {
    let window = ChangedWindow::open().await;
    window.freeze().await;
    drop(window.copy().await);
    window.clock().hold(due_at());
    window.swap_out().await;
    assert_eq!(window.results().await, one_result());
}

/// The move of another unit freezes this one with its placement group, and the same change replaces
/// this one in place. Nobody copied its window, so the branch that ends sends what fell due while it
/// was frozen, before its replacement starts from what it leaves.
#[nervix_primitives::test]
async fn a_window_frozen_for_another_units_move_sends_what_fell_due_as_it_is_replaced() {
    let window = ChangedWindow::open().await;
    window.freeze().await;
    window.clock().hold(due_at());
    window.swap_out().await;
    window.release().await;
    window.continue_here().await;
    assert_eq!(window.results().await, one_result());
}

#[cfg(feature = "shuttle")]
mod shuttle_checks {
    use nervix_model_harness::shuttle::check_spinning_interleavings;

    use super::*;

    const MODEL_TASK_JOINS: &str =
        "Shuttle fails the execution when a model task panics, so no join observes one";

    /// What happens to the window's unit while the window's time runs out.
    #[derive(Clone, Copy, Debug)]
    enum Change {
        /// The unit moves: its node freezes it, copies its state and then ends it this way.
        Move(Departure),
        /// The move is called off once the state is copied. A later change replaces the unit in
        /// place.
        MoveCalledOff,
        /// A move that takes another unit freezes this one, and the same change replaces it in
        /// place.
        ReplacementInAMove,
        /// A change replaces the unit in place. Nothing freezes it.
        Replacement,
    }

    /// Invariant: the window's result reaches its relay exactly once. The domain's clock reaches the
    /// window's deadline in a task of its own, so in some schedule the time runs out before the
    /// freeze, between the freeze and the copy, between the copy and the end of the branch, inside
    /// its last flush, or after it. A branch that waits for its clock polls its two inputs in an
    /// order it draws at random, which the depth-first search refuses.
    fn one_result_leaves_whenever_the_window_falls_due(change: Change) {
        check_spinning_interleavings(move || shuttle::future::block_on(one_result_leaves(change)));
    }

    async fn one_result_leaves(change: Change) {
        let window = ChangedWindow::open().await;
        let clock = window.clock();
        let time = nervix_primitives::task::spawn(async move { clock.hold(due_at()) });
        let copy = match change {
            Change::Move(departure) => {
                window.freeze().await;
                let copy = window.copy().await;
                window.depart(departure).await;
                Some(copy)
            }
            Change::MoveCalledOff => {
                window.freeze().await;
                drop(window.copy().await);
                window.release().await;
                window.swap_out().await;
                None
            }
            Change::ReplacementInAMove => {
                window.freeze().await;
                window.swap_out().await;
                window.release().await;
                None
            }
            Change::Replacement => {
                window.swap_out().await;
                None
            }
        };
        time.await.assured(MODEL_TASK_JOINS);
        match copy {
            Some(copy) => window.continue_elsewhere(copy).await,
            None => window.continue_here().await,
        }
        assert_eq!(
            window.results().await,
            one_result(),
            "{change:?}: exactly one branch sends the window's result"
        );
    }

    #[test]
    fn shuttle_a_result_due_during_the_move_of_its_unit_leaves_once() {
        one_result_leaves_whenever_the_window_falls_due(Change::Move(Departure::Swap));
    }

    #[test]
    fn shuttle_a_result_due_during_a_move_that_rebuilds_the_domain_leaves_once() {
        one_result_leaves_whenever_the_window_falls_due(Change::Move(Departure::Rebuild));
    }

    #[test]
    fn shuttle_a_result_due_during_a_move_that_is_called_off_leaves_once() {
        one_result_leaves_whenever_the_window_falls_due(Change::MoveCalledOff);
    }

    #[test]
    fn shuttle_a_result_due_during_a_replacement_in_place_leaves_once() {
        one_result_leaves_whenever_the_window_falls_due(Change::Replacement);
    }

    #[test]
    fn shuttle_a_result_due_as_the_move_of_another_unit_replaces_its_unit_leaves_once() {
        one_result_leaves_whenever_the_window_falls_due(Change::ReplacementInAMove);
    }
}
