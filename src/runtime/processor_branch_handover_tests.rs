//! A window's result that falls due while the unit of its branch moves or is replaced.
//!
//! Layer: test harness.
//!
//! - **Owns.** The delivery invariant of a processor's timer across the end of its branch: exactly
//!   one of the branch a change ends and the branch that continues it sends the result, whatever
//!   moment of the change the time runs out at. A branch that its partition removes sends the result
//!   it left for a branch that will never come, and waits at its relay for nothing else.
//! - **Depends on.** The production branch loop with its timers and its last flush, the course its
//!   unit is put on, the hold, the drain and the freeze of a planned move, the drain and the
//!   withdrawal of a rebuilt domain, the step that stops a removed branch, a domain clock the check
//!   holds, the open window fixture and the server Shuttle runner.
//! - **Must not know.** How a copy travels between nodes, or what decides a move or a removal.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::pin::pin;

use futures_util::FutureExt as _;
use nervix_interconnect::{
    BranchDecisionKind, EntityDrainRequest, EntityDrainStep, EntityGatePurpose,
    PartitionReleaseTime, PausedDrainStep,
};
use nervix_models::{
    AckMode, CheckpointLineage, CoordinationIdentity, DomainNodeRef, EntityGateTargets,
    GateOperation, ParametrizerName, PartitionEpochNumber, ResolvedParametrizerPartitions,
};

use super::*;
use crate::{
    registry::ExecutionRevision,
    runtime::{
        RelayPartitioning,
        entity_gate::DomainDrainStatus,
        parametrizer_partition::TestBranchPartition,
        partition_claims::UnitPartitionTransition,
        processor_branch_task::hand_off_processor_branch,
        processor_unit_steps::{ChangingBranch, StepDone, stop_branches},
        test_fixtures::{install_committed_test_domain_revision, place_test_units},
    },
    runtime_ack::AckRootTracker,
};

/// How long the window is in its domain's time, and how long a hold may take to be taken up.
/// Shuttle ends a wait of less than a year at once, so a branch that waits for this window goes on
/// only once the check moves the domain's clock.
pub(super) const TWO_YEARS: Duration = Duration::from_secs(2 * 365 * 24 * 60 * 60);

/// The lifetime of the one branch, which every branch that continues it keeps.
pub(super) const INCARNATION: u64 = 5;

/// Room in the relay for more results than any check may see, so no branch waits for a reader.
const RELAY_ROOM: usize = 4;

/// The runtime revision whose application paused the domain, for a change that rebuilds it.
const PAUSED_AT: u64 = 7;

/// The runtime revision whose application started the domain's stop.
const STOPPING_AT: u64 = 11;

/// The node that runs the window when a check starts.
fn source() -> ClusterNodeName {
    named("node-1")
}

/// The node a move takes the window to.
fn destination() -> ClusterNodeName {
    named("node-2")
}

/// The instant the window's one row came at, as the fixture stamps it.
pub(super) fn opened_at() -> Timestamp {
    Timestamp::from_unix_nanos(1_000)
}

/// The instant the window's time runs out at.
pub(super) fn due_at() -> Timestamp {
    opened_at()
        .checked_add(TWO_YEARS)
        .assured("two years after the epoch is a timestamp")
}

pub(super) fn coordination() -> CoordinationIdentity {
    CoordinationIdentity::new(named("coordinator"), 7, 11)
}

/// The one result of the window: how many rows it counted.
pub(super) fn one_result() -> Vec<RuntimeValue> {
    vec![RuntimeValue::I64(1)]
}

impl OpenWindowFixture {
    /// The same processor with windows that are `width` long instead of three messages.
    pub(super) fn timed(width: Duration) -> Self {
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
        fixture
    }

    /// Builds the relay the window writes to on `node` anew, as a build of the domain does.
    pub(super) fn build_output(&mut self, node: &Runtime, domain: &DomainName) -> WindowOutput {
        let fanout = RelayBoundaryFanout::direct_with_capacity(nonzero_capacity(RELAY_ROOM));
        let results =
            RelayRuntimeFanIn::new(fanout.runtime_consumer_receiver_for_mode(AckMode::Attached));
        node.inner.relay_boundary_fanouts.insert(
            DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, self.output_relay.clone()),
            fanout.clone(),
        );
        let services = RelayBoundaryServices::new(
            fanout,
            1,
            0,
            Vec::new(),
            None,
            RelayPartitioning::Whole,
            Arc::new(AckRootTracker::default()),
        );
        self.template.relays.insert(
            self.output_relay.clone(),
            RelayProcessorRelayTemplate {
                services: Arc::new(services),
            },
        );
        WindowOutput {
            owner: self.start_output(node, domain),
            results,
        }
    }

    /// A revision of `domain` that runs the window's unit on `node`.
    fn revision_on(&self, domain: &DomainName, node: &ClusterNodeName) -> Arc<ExecutionRevision> {
        let unit = &self.template.owner;
        let mut revision = test_execution_revision(domain, Vec::new());
        place_test_units(&mut revision, &unit.node, [unit.unit], node);
        revision
    }

    /// Installs the execution that runs the window's unit on `node`, on `course` from its start, and
    /// builds the unit's branch from the window the node has.
    async fn start_unit(
        &self,
        node: &Runtime,
        domain: &DomainName,
        key: &Option<BranchKey>,
        course: UnitCourse,
    ) -> Arc<ProcessorBranchSlot> {
        let revision = self.revision_on(domain, &source());
        install_committed_test_domain_revision(node, domain, revision, self.routing());
        // The check runs the unit's one branch itself, so nothing answers the unit's commands.
        let (commands, _unanswered) = mpsc::channel(1);
        let unit = scheduled_unit_without_reads(commands, nervix_primitives::task::spawn(async {}));
        unit.put_on_course(course);
        let mut context = ProcessorRuntimeContext::new(node.clone(), domain.clone());
        context.course = unit.course.subscribe();
        node.inner
            .executions
            .get_mut(domain)
            .assured("the execution was installed above")
            .node_tasks
            .insert(self.template.owner.clone(), unit);
        let branch = PreparedProcessorBranch::prepare(
            context,
            &self.template,
            key.clone(),
            ProcessorBranchLifetime::Restored { claimed_copy: None },
            INCARNATION,
            BranchWasmGeneration::Recorded,
            &RetainedStateOpening::OnNodeExecutor,
        )
        .await
        .assured("the node has the window its branch restores");
        Arc::new(ProcessorBranchSlot::Live(Box::new(
            branch.start(VecDeque::new(), None),
        )))
    }
}

/// The relay the window writes to: its owner, and the one consumer that reads the results.
pub(super) struct WindowOutput {
    owner: RelayOwnerTask,
    results: RelayRuntimeFanIn,
}

impl WindowOutput {
    /// Stops the relay and returns every result it handed on until then. The owner hands on one batch
    /// at a time, so they are taken while it stops.
    pub(super) async fn close(self) -> Vec<RuntimeValue> {
        self.close_by_branch()
            .await
            .into_iter()
            .map(|(_, samples)| samples)
            .collect()
    }

    /// Stops the relay and returns every emitted `(branch_key, samples)` pair.
    pub(super) async fn close_by_branch(self) -> Vec<(Option<BranchKey>, RuntimeValue)> {
        let Self { owner, mut results } = self;
        let mut stopping = pin!(owner.stop(TaskStopWait::Finish {
            report_after: Duration::from_secs(1),
        }));
        let mut counts = Vec::new();
        loop {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::select! {
                biased;
                batch = results.recv() => {
                    let batch = batch.assured("the fixture's template keeps the relay open");
                    counts.append(&mut Self::counted_branch_rows(batch));
                }
                stopped = &mut stopping => {
                    stopped.assured("the relay owner hands on what it holds and stops");
                    break;
                }
            }
        }
        // The owner can hand on its last batch between the two looks above.
        while let RelayTryRecv::Batch(batch) = results.try_recv() {
            counts.append(&mut Self::counted_branch_rows(batch));
        }
        counts
    }

    /// How many rows each result in `batch` counted.
    fn counted_rows(batch: RelayRecordBatch) -> Vec<RuntimeValue> {
        Self::counted_branch_rows(batch)
            .into_iter()
            .map(|(_, samples)| samples)
            .collect()
    }

    /// How many rows each result in `batch` counted, paired with its branch key.
    fn counted_branch_rows(batch: RelayRecordBatch) -> Vec<(Option<BranchKey>, RuntimeValue)> {
        let mut counts = Vec::new();
        for index in 0..batch.record_batch().num_rows() {
            let key = batch.branch_keys().get(index).cloned().flatten();
            let row = batch.runtime_row(index).assured("the batch has this row");
            let samples = row_value(&row, "samples").assured("a result counts its rows");
            counts.push((key, samples));
        }
        batch.ack_success();
        counts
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
    /// The place of the window's branch in its unit.
    slot: Arc<ProcessorBranchSlot>,
    /// The relay the window writes to. A node that continues a window that moved writes to the same
    /// relay, and a rebuild of the domain builds another.
    output: WindowOutput,
    /// The results that left the relay so far.
    counts: Vec<RuntimeValue>,
}

impl ChangedWindow {
    async fn open() -> Self {
        Self::open_with_transition(None).await.0
    }

    /// Opens the window in a unit whose parametrizer is growing from four inherited partitions to
    /// eight, with its own partition table initially holding the key at `INCARNATION`.
    async fn open_in_partition_transition() -> (Self, TestBranchPartition) {
        let inherited = |count| {
            RelayPartitioning::of_partitions(ResolvedParametrizerPartitions::Inherited(
                std::num::NonZeroU16::new(count)
                    .assured("the fixture partition counts are positive"),
            ))
        };
        let transition = UnitPartitionTransition {
            parametrizer: named::<ParametrizerName>("by_tenant"),
            epoch: PartitionEpochNumber::FIRST.next(),
            current: inherited(8),
            previous: inherited(4),
            holding: Default::default(),
            unit: Unit::partition(0),
        };
        let (window, partition) = Self::open_with_transition(Some(transition)).await;
        (
            window,
            partition.assured("an open transition installs its partition table"),
        )
    }

    async fn open_with_transition(
        transition: Option<UnitPartitionTransition>,
    ) -> (Self, Option<TestBranchPartition>) {
        let mut fixture = OpenWindowFixture::timed(TWO_YEARS);
        let domain = domain("changed");
        let acme = if transition.is_some() {
            Some(crate::runtime::test_fixtures::inherited_tenant_key(
                "acme",
                0,
                PartitionEpochNumber::FIRST,
            ))
        } else {
            string_branch_key("tenant", "acme")
        };
        if let Some(transition) = transition.clone() {
            fixture.template.owner =
                NodeUnitRef::new(fixture.template.owner.node.clone(), transition.unit);
            fixture.template.parametrizer = Some(transition.parametrizer.clone());
            fixture.template.partition_transition = Some(transition);
        }
        let node = Self::node_at(&fixture, &domain, opened_at());
        let partition = transition.map(|transition| {
            let table = node.install_test_branch_partition_of_epoch(
                &domain,
                &transition.parametrizer,
                transition.unit,
                transition.epoch,
                source(),
            );
            table.replace(
                1,
                Some((
                    acme.clone().assured("the fixture branch has a key"),
                    INCARNATION,
                )),
            );
            table
        });
        let output = fixture.build_output(&node, &domain);
        let lsm = 1;
        let payload = fixture
            .open_window(
                node.executor(),
                lsm,
                &OpenBranch {
                    key: acme.clone(),
                    incarnation: INCARNATION,
                    latency: 7,
                },
            )
            .await;
        let opened = PersistedRuntimeStateEntry {
            lineage: CheckpointLineage::new(0),
            lsm,
            payload,
        };
        node.resumed_window_processor_state(
            fixture.window_placement(&node, &domain, &acme),
            Some(opened),
        )
        .assured("the node places the window it opens");
        let slot = fixture
            .start_unit(&node, &domain, &acme, UnitCourse::RunsOn)
            .await;
        assert_eq!(
            Self::time_on(&node, &domain),
            opened_at(),
            "the window's unit reads the clock the check holds"
        );
        (
            Self {
                fixture,
                domain,
                acme,
                node,
                slot,
                output,
                counts: Vec::new(),
            },
            partition,
        )
    }

    /// A node with the domain and its processor, whose domain clock stands at `now` until the check
    /// moves it.
    fn node_at(fixture: &OpenWindowFixture, domain: &DomainName, now: Timestamp) -> Runtime {
        let node = Runtime::default();
        install_unpaced_test_domain(&node, domain);
        crate::runtime::test_fixtures::publish_unit_state_identity(
            &node,
            DomainNodeUnitRef::new(
                DomainNodeRef::node_in(
                    domain.clone(),
                    ModelKind::WindowProcessor,
                    fixture.processor.clone(),
                ),
                fixture.template.owner.unit,
            ),
        );
        node.domain_clock_lifecycle(domain)
            .assured("the node installed the domain above")
            .hold(now);
        assert_eq!(
            Self::time_on(&node, domain),
            now,
            "the clock stands where the check holds it"
        );
        node
    }

    /// The time of `domain` as its units on `node` read it.
    fn time_on(node: &Runtime, domain: &DomainName) -> Timestamp {
        node.bind_domain_clock(domain)
            .assured("the node installed the domain before")
            .snapshot()
            .assured("the held clock is readable")
            .now()
    }

    /// The same window as its unit continues it from a copy that was published while its branch
    /// still ran, before any list of branches named that branch.
    fn continued_from_a_running_copy(mut self) -> Self {
        let slot = Arc::get_mut(&mut self.slot).assured("no step holds the branch yet");
        let ProcessorBranchSlot::Live(branch) = slot else {
            panic!("the check just started the window's branch");
        };
        branch.continued_copy = Some(ContinuedCopy::window());
        self
    }

    fn unit(&self) -> &NodeUnitRef {
        &self.fixture.template.owner
    }

    fn branch(&self) -> &ProcessorBranchTask {
        self.slot
            .live()
            .assured("the check runs the window's branch until it ends it")
    }

    /// The clock of the node that runs the window. Holding it at [`due_at`] runs the window's time
    /// out.
    fn clock(&self) -> DomainClockLifecycle {
        self.node
            .domain_clock_lifecycle(&self.domain)
            .assured("the node has the domain installed")
    }

    /// Waits until the branch has looked at its clock and at its unit's course again. A branch
    /// answers a command before it looks at either, so only the second answer comes after a look.
    async fn take_a_turn(&self) {
        for _ in 0..2 {
            nervix_primitives::task::consume_budget().await;
            let (response, held) = oneshot::channel();
            self.branch()
                .commands
                .send(ProcessorBranchCommand::Inspect { response })
                .await
                .assured("the branch runs until the check ends it");
            drop(held.await.assured("a branch answers an inspection"));
        }
    }

    /// Runs the window's time out and lets its branch see that.
    async fn fall_due(&self) {
        self.clock().hold(due_at());
        self.take_a_turn().await;
    }

    /// Holds the relay the window writes to until the returned lease is dropped, as a change of its
    /// routes does. A result the window sends meanwhile waits there.
    async fn hold_output(&self) -> RelayDispatchGateLease {
        let relay = self
            .fixture
            .template
            .relays
            .get(&self.fixture.output_relay)
            .assured("the template has the relay its window writes to");
        let deadline = Instant::now()
            .checked_add(WAIT)
            .assured("the monotonic clock represents the check's instants");
        let mut hold = RelayDispatchGateLease::engage(
            relay.services.fanout.dispatch_gate(),
            deadline,
            "the check holds the relay",
        );
        assert!(
            hold.wait_quiescent().await,
            "nothing is on its way into the relay"
        );
        hold
    }

    /// Waits until the branch has begun to send its result, which counts as its unit's work.
    async fn until_it_sends(&self) {
        let work = self
            .node
            .unit_quiesce_counters(&self.domain, self.unit().clone());
        timeout(WAIT, async {
            while work.admitted_work() == 0 {
                nervix_primitives::task::consume_budget().await;
                sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .assured("a branch begins to send the result it owes at once");
    }

    /// Holds and freezes the window's unit, as the planned move of any unit in its placement group
    /// does.
    async fn freeze(&self) {
        let deadline = Instant::now()
            .checked_add(TWO_YEARS)
            .assured("the monotonic clock represents the check's instants");
        self.node
            .engage_entity_gate_operation(
                &GateOperation::Coordination(coordination()),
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
                operation: GateOperation::Coordination(coordination()),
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
        let hand_over =
            OwnershipHandoffFreezeWatch::for_unit(&self.node, self.fixture.unit(&self.domain))
                .begin_hand_over(&GateOperation::Coordination(coordination()))
                .assured("the check copies the window while its move freezes the unit");
        let (response, published) = oneshot::channel();
        self.branch()
            .commands
            .send(ProcessorBranchCommand::Checkpoint {
                purpose: ProcessorCheckpointPurpose::OwnershipHandoff(hand_over),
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
            node.release_entity_gate_operation(
                &GateOperation::Coordination(coordination()),
                &domain,
            )
            .await
            .assured("the node releases the hold it has, if it has one");
        }
    }

    /// Ends the branch once its unit runs on another node.
    async fn depart(&self, departure: Departure) {
        match departure {
            Departure::Swap => self.swap_out(UnitCourse::HandedOver).await,
            Departure::Rebuild => {
                self.withdraw_for(&destination());
                let releasing = nervix_primitives::task::spawn(self.release());
                self.end_branch_in(ProcessorBranchStopMode::Detach).await;
                releasing
                    .await
                    .assured("the task that ends the hold runs to its end");
            }
        }
    }

    /// Takes the domain's execution off the node, which tells the window's unit what becomes of it,
    /// for a rebuild after which `owner` runs the unit.
    fn withdraw_for(&self, owner: &ClusterNodeName) {
        let desired = self.fixture.revision_on(&self.domain, owner);
        self.node
            .withdraw_domain_execution(&self.domain, Some(&desired), Some(&source()))
            .assured("the node runs the execution the check installed");
    }

    /// Puts the window's unit on `course`, as the change does that decides what becomes of it.
    fn put_on_course(&self, course: UnitCourse) {
        self.node
            .inner
            .executions
            .get(&self.domain)
            .assured("the node runs the execution the check installed")
            .node_tasks
            .get(self.unit())
            .assured("the check installed the window's unit")
            .put_on_course(course);
    }

    /// Swaps the unit out, which moved away, is replaced in place or loses its state, as `course`
    /// says.
    async fn swap_out(&self, course: UnitCourse) {
        self.put_on_course(course);
        let (response, handoff) = oneshot::channel();
        self.end_branch_in(ProcessorBranchStopMode::Handoff(response))
            .await;
        let handoff = handoff.await.assured("a branch swapped out hands over");
        assert_eq!(handoff.incarnation, INCARNATION);
        assert!(handoff.pending_materialized.is_empty());
    }

    async fn end_branch_in(&self, mode: ProcessorBranchStopMode) {
        self.fixture
            .end_branch(&self.node, &self.domain, &self.acme, self.branch(), mode)
            .await;
    }

    /// The step in which the unit stops the branch once its partition removed it.
    fn removal(&self) -> impl Future<Output = StepDone> + use<> {
        let course = self
            .node
            .inner
            .executions
            .get(&self.domain)
            .assured("the node runs the execution the check installed")
            .node_tasks
            .get(self.unit())
            .assured("the check installed the window's unit")
            .course
            .subscribe();
        stop_branches(
            self.domain.clone(),
            self.fixture.processor.clone(),
            vec![ChangingBranch {
                key: self.acme.clone(),
                slot: self.slot.clone(),
            }],
            course,
            self.node.graceful_task_stop(),
        )
    }

    /// Has the unit stop the branch, which its partition removed, and waits until it has.
    async fn remove(&self) {
        let removed = timeout(WAIT, self.removal())
            .await
            .assured("no relay holds the branch up");
        Self::assert_stopped(removed);
    }

    fn assert_stopped(removed: StepDone) {
        let StepDone::Stopped(stopped) = removed else {
            panic!("a step that stops branches reports them");
        };
        assert_eq!(stopped.branches.len(), 1, "the step stopped the one branch");
    }

    /// Runs the branch that continues the window from `copy` on the node the unit moved to, from
    /// the window's deadline on until that branch ends.
    async fn continue_elsewhere(&self, copy: PersistedRuntimeStateEntry) {
        let destination = Self::node_at(&self.fixture, &self.domain, due_at());
        destination.inner.domain_routings.insert(
            self.domain.clone(),
            StdArc::new(ArcSwap::from_pointee(self.fixture.routing())),
        );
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
                ProcessorBranchLifetime::Restored { claimed_copy: None },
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

    /// Drains the paused domain while its units rest, as the coordinator of a change that rebuilds
    /// the domain has every node do: until two rounds in a row show nothing left and the same number
    /// of rows that the graph started itself.
    async fn rest(&mut self) {
        self.node.record_applied_runtime_revision(PAUSED_AT, []);
        let mut earlier = None;
        loop {
            nervix_primitives::task::consume_budget().await;
            let new_rows = self.round_of_rest().await;
            if earlier == Some(new_rows) {
                return;
            }
            earlier = Some(new_rows);
        }
    }

    /// Asks the node for one round of rest, while the relay's consumer takes what arrives, and
    /// returns how many rows the graph had started itself by the first reading with nothing left.
    async fn round_of_rest(&mut self) -> u64 {
        let (announced, mut readings) = watch::channel(None);
        let mut question = pin!(self.node.drain_paused_domain(
            &self.domain,
            PAUSED_AT,
            PausedDrainStep::Rest,
            &[],
            |status| {
                announced.send_replace(Some(status));
            },
        ));
        loop {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::select! {
                biased;
                batch = self.output.results.recv() => {
                    let batch = batch.assured("the fixture's template keeps the relay open");
                    self.counts.append(&mut WindowOutput::counted_rows(batch));
                }
                never = &mut question => match never {},
                announced = readings.changed() => {
                    announced.assured("the question keeps its sender for as long as it stands");
                    if let Some(new_rows) = Self::new_rows_at_rest(&readings.borrow_and_update()) {
                        return new_rows;
                    }
                }
            }
        }
    }

    /// How many rows the graph had started itself, if the reading shows nothing left.
    fn new_rows_at_rest(reading: &Option<DomainDrainStatus>) -> Option<u64> {
        let Some(status) = reading else {
            return None;
        };
        let rest = status
            .rest
            .assured("a round of rest announces what the resting units have in hand");
        if status.outstanding_acks != 0 || rest.unit_work != 0 {
            return None;
        }
        Some(rest.new_rows)
    }

    /// Rebuilds the drained domain in place: the relay ends beside the branch, and the domain is still
    /// paused when the unit that continues the window starts.
    async fn rebuild_here(self) -> Self {
        self.withdraw_for(&source());
        let Self {
            mut fixture,
            domain,
            acme,
            node,
            slot,
            output,
            mut counts,
        } = self;
        let closing = nervix_primitives::task::spawn(output.close());
        let branch = slot
            .live()
            .assured("the check runs the window's branch until it ends it");
        fixture
            .end_branch(
                &node,
                &domain,
                &acme,
                branch,
                ProcessorBranchStopMode::Detach,
            )
            .await;
        counts.append(&mut closing.await.assured("the relay's owner runs to its end"));
        let output = fixture.build_output(&node, &domain);
        let slot = fixture
            .start_unit(&node, &domain, &acme, UnitCourse::Rests)
            .await;
        Self {
            fixture,
            domain,
            acme,
            node,
            slot,
            output,
            counts,
        }
    }

    /// Lets the domain run on, as the pass that applies the end of its pause does.
    fn run_on(&self) {
        self.node
            .let_units_run_on(&self.domain, Some(PAUSED_AT + 1));
    }

    /// Marks the domain as stopping at `began_at` while keeping its held clock at `opened_at()`,
    /// before any concurrent timer advance begins.
    fn enter_stopping(&self, began_at: u64) {
        let mut state = unpaced_domain_state(self.domain.as_str());
        state.status = nervix_models::DomainStatus::Stopping;
        let authority = DomainClockAuthority::assigned(
            nervix_models::DomainClockAuthorityRevision::INITIAL,
            nervix_models::ClusterNodeIdentity::new(
                named("test-clock-authority"),
                nervix_models::ClusterNodeIncarnation::new(1),
            ),
        );
        self.node.sync_committed_domains(
            began_at,
            &BTreeMap::from([(self.domain.clone(), state)]),
            &BTreeMap::from([(self.domain.clone(), authority)]),
        );
        self.clock().hold(opened_at());
    }

    /// Runs the production stop-drain confirmation and settle loop until a round rests, consuming
    /// any batch emitted before confirmation so the relay never backpressures the drain.
    async fn drain_stop_until_rest(&mut self, began_at: u64) {
        loop {
            nervix_primitives::task::consume_budget().await;
            self.collect_ready_results();
            let confirming = self.node.confirm_stopping_domain(&self.domain, began_at);
            if confirming.moving() {
                nervix_primitives::task::yield_now().await;
                continue;
            }
            let settled = self.settle_stop().await;
            if settled.rests_since(&confirming) {
                return;
            }
        }
    }

    async fn settle_stop(&mut self) -> nervix_interconnect::domain_stop::StopDrainStatus {
        let mut settling = pin!(self.node.settle_stopping_domain(&self.domain, |_| {}));
        loop {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::select! {
                biased;
                batch = self.output.results.recv() => {
                    let batch = batch.assured("the fixture's template keeps the relay open");
                    self.counts.append(&mut WindowOutput::counted_rows(batch));
                }
                settled = &mut settling => return settled,
            }
        }
    }

    /// Runs the production local-save drain until it rests, consuming any batch emitted before
    /// confirmation.
    async fn drain_save_until_rest(&mut self) {
        let mut drain = crate::runtime::local_save::TestSaveDrain::new();
        loop {
            nervix_primitives::task::consume_budget().await;
            self.collect_ready_results();
            if drain.advance(&self.node, &self.domain) {
                return;
            }
            nervix_primitives::task::yield_now().await;
        }
    }

    fn collect_ready_results(&mut self) {
        while let RelayTryRecv::Batch(batch) = self.output.results.try_recv() {
            self.counts.append(&mut WindowOutput::counted_rows(batch));
        }
    }

    /// Tears the stopped or saved domain execution down, closing the old relay beside the branch
    /// and leaving a fresh relay ready for `START` / restart.
    async fn end_and_reopen_output(self) -> Self {
        self.node
            .withdraw_domain_execution(&self.domain, None, Some(&source()))
            .assured("the node runs the execution the check installed");
        let Self {
            mut fixture,
            domain,
            acme,
            node,
            slot,
            output,
            mut counts,
        } = self;
        let closing = nervix_primitives::task::spawn(output.close());
        let branch = slot
            .live()
            .assured("the check runs the window's branch until it ends it");
        fixture
            .end_branch(
                &node,
                &domain,
                &acme,
                branch,
                ProcessorBranchStopMode::Detach,
            )
            .await;
        counts.append(&mut closing.await.assured("the relay's owner runs to its end"));
        let output = fixture.build_output(&node, &domain);
        Self {
            fixture,
            domain,
            acme,
            node,
            slot,
            output,
            counts,
        }
    }

    /// Every result that reached a relay of the window, once no branch can send another.
    async fn results(self) -> Vec<RuntimeValue> {
        self.release().await;
        let mut counts = self.counts;
        counts.append(&mut self.output.close().await);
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
/// meanwhile leaves from the branch, or from the one that replaces it right afterwards.
#[nervix_primitives::test]
async fn a_window_whose_move_is_called_off_sends_what_fell_due_meanwhile() {
    let window = ChangedWindow::open().await;
    window.freeze().await;
    drop(window.copy().await);
    window.clock().hold(due_at());
    window.release().await;
    window.swap_out(UnitCourse::Replaced).await;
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
    window.swap_out(UnitCourse::Ends).await;
    assert_eq!(window.results().await, one_result());
}

/// The move of another unit freezes this one with its placement group, and the same change replaces
/// this one in place. The branch that ends leaves what fell due while it was frozen in its window,
/// and the replacement, which starts from that window, sends it.
#[nervix_primitives::test]
async fn a_window_frozen_for_another_units_move_leaves_what_fell_due_to_its_replacement() {
    let window = ChangedWindow::open().await;
    window.freeze().await;
    window.clock().hold(due_at());
    window.swap_out(UnitCourse::Replaced).await;
    window.release().await;
    window.continue_here().await;
    assert_eq!(window.results().await, one_result());
}

/// A change that rebuilds the domain in place ends the window's relay beside its branch. What falls
/// due while the domain rests stays in the window through the rebuild, and the unit that continues it
/// sends it by itself, but only once the domain runs on: another node can still run the old relays.
#[nervix_primitives::test]
async fn a_window_rebuilt_in_place_sends_what_fell_due_once_its_domain_runs_on() {
    let mut window = ChangedWindow::open().await;
    window.rest().await;
    window.clock().hold(due_at());
    window.rest().await;
    assert_eq!(window.counts, Vec::new(), "a resting window sends nothing");
    let mut window = window.rebuild_here().await;
    window.rest().await;
    assert_eq!(
        window.counts,
        Vec::new(),
        "the unit that continues the window rests until the domain runs on"
    );
    window.run_on();
    let batch = window
        .output
        .results
        .recv()
        .await
        .assured("the fixture's template keeps the relay open");
    assert_eq!(WindowOutput::counted_rows(batch), one_result());
    window.end_branch_in(ProcessorBranchStopMode::Detach).await;
    assert_eq!(window.results().await, Vec::new());
}

/// A window falls due while its domain rests, and its branch is removed before the domain runs on.
/// The branch left the result to whoever goes on from its window, which nobody does any more. So it
/// sends the result itself, whether its unit was rebuilt meanwhile or not.
#[nervix_primitives::test]
async fn a_branch_removed_while_its_unit_rests_sends_the_result_it_left() {
    for rebuilt in [false, true] {
        nervix_primitives::task::consume_budget().await;
        let mut window = ChangedWindow::open().await;
        window.rest().await;
        window.fall_due().await;
        if rebuilt {
            window = window.rebuild_here().await;
            window.take_a_turn().await;
        }
        window.rest().await;
        assert_eq!(
            window.counts,
            Vec::new(),
            "a resting window sends nothing, rebuilt: {rebuilt}"
        );
        window.remove().await;
        assert_eq!(window.results().await, one_result(), "rebuilt: {rebuilt}");
    }
}

/// The unit of a branch that left a result goes on to another course before the branch is removed.
/// The branch still owes the result, unless the unit was handed over: then the node that has the
/// copy of its state sends it.
#[nervix_primitives::test]
async fn a_removed_branch_owes_what_it_left_until_another_node_has_its_state() {
    for (course, results) in [
        (UnitCourse::RunsOn, one_result()),
        (UnitCourse::Replaced, one_result()),
        (UnitCourse::Ends, one_result()),
        (UnitCourse::HandedOver, Vec::new()),
    ] {
        nervix_primitives::task::consume_budget().await;
        let mut window = ChangedWindow::open().await;
        window.rest().await;
        window.fall_due().await;
        window.put_on_course(course);
        window.remove().await;
        assert_eq!(window.results().await, results, "{course:?}");
    }
}

/// A move froze the unit and copied its state when the removal of a branch reaches it. The next
/// owner goes on from the copy, so the branch that is removed here leaves what fell due to it.
#[nervix_primitives::test]
async fn a_branch_removed_after_its_unit_was_copied_leaves_its_result_to_the_copy() {
    let window = ChangedWindow::open().await;
    window.freeze().await;
    let copy = window.copy().await;
    window.fall_due().await;
    window.remove().await;
    window.continue_elsewhere(copy).await;
    assert_eq!(
        window.results().await,
        one_result(),
        "the node that has the copy sends the result"
    );
}

/// The key a branch leaves to another unit, or that its unit no longer has, ends here without a
/// result: whoever has the key now sends it.
#[nervix_primitives::test]
async fn a_forgotten_branch_sends_nothing_it_left() {
    let mut window = ChangedWindow::open().await;
    window.rest().await;
    window.fall_due().await;
    window.end_branch_in(ProcessorBranchStopMode::Forget).await;
    assert_eq!(window.results().await, Vec::new());
}

/// After a crash, a window can continue from a copy whose branch the partition had already removed.
/// Only the partition's list tells, so until it named the branch, a removal lets nothing of that copy
/// leave.
#[nervix_primitives::test]
async fn a_removed_branch_that_no_list_named_sends_nothing_of_the_copy_it_continued_from() {
    let mut window = ChangedWindow::open().await.continued_from_a_running_copy();
    window.rest().await;
    window.fall_due().await;
    window.remove().await;
    assert_eq!(window.results().await, Vec::new());
}

/// A window falls due while its unit runs on, and its relay takes nothing. A removed branch drops
/// what it still holds, as at any other moment, so the removal ends the delivery where it waits.
#[nervix_primitives::test]
async fn a_removal_waits_at_no_relay_for_a_window_that_runs_on() {
    let window = ChangedWindow::open().await;
    window.take_a_turn().await;
    let hold = window.hold_output().await;
    window.clock().hold(due_at());
    window.until_it_sends().await;
    window.remove().await;
    drop(hold);
    assert_eq!(window.results().await, Vec::new());
}

/// A result a removed branch owes waits for its relay like any other, and so does the removal.
#[nervix_primitives::test]
async fn a_removal_waits_until_the_relay_takes_the_result_a_branch_owes() {
    let mut window = ChangedWindow::open().await;
    window.rest().await;
    window.fall_due().await;
    let hold = window.hold_output().await;
    let mut removal = pin!(window.removal());
    assert!(removal.as_mut().now_or_never().is_none());
    window.until_it_sends().await;
    assert!(
        removal.as_mut().now_or_never().is_none(),
        "the branch waits for its relay"
    );
    drop(hold);
    let removed = timeout(WAIT, removal)
        .await
        .assured("the branch ends once its relay took the result");
    ChangedWindow::assert_stopped(removed);
    assert_eq!(window.results().await, one_result());
}

/// A drop finds the unit stopping a removed branch, whose result waits at a relay that takes
/// nothing. A drop waits for no result, so the step ends at once and the result goes with everything
/// else the processor held.
#[nervix_primitives::test]
async fn a_drop_ends_the_wait_for_the_result_a_removed_branch_owes() {
    let mut window = ChangedWindow::open().await;
    window.rest().await;
    window.fall_due().await;
    let hold = window.hold_output().await;
    let mut removal = pin!(window.removal());
    assert!(removal.as_mut().now_or_never().is_none());
    window.until_it_sends().await;
    assert!(
        removal.as_mut().now_or_never().is_none(),
        "the branch waits for its relay"
    );
    window.put_on_course(UnitCourse::Dropped);
    let removed = timeout(WAIT, removal)
        .await
        .assured("nothing waits at a relay for a dropped processor");
    ChangedWindow::assert_stopped(removed);
    drop(hold);
    assert_eq!(window.results().await, Vec::new());
}

/// A window falls due after a STOP confirmed and rested it, before teardown ends its branch. The
/// branch leaves the due result in saved state, and START sends it exactly once.
#[nervix_primitives::test]
async fn a_stopped_window_keeps_a_result_due_after_confirmation_for_start() {
    let mut window = ChangedWindow::open().await;
    window.enter_stopping(STOPPING_AT);
    window.drain_stop_until_rest(STOPPING_AT).await;
    window.fall_due().await;
    assert_eq!(
        window.counts,
        Vec::new(),
        "a resting window sends nothing during stop teardown"
    );
    let window = window.end_and_reopen_output().await;
    window.continue_here().await;
    assert_eq!(window.results().await, one_result());
}

/// A STOP confirms and rests a window, the window falls due while resting, and then the STOP is
/// cancelled. The window wakes up and sends the due result once, and a late confirm of the
/// cancelled stop leaves it alone.
#[nervix_primitives::test]
async fn a_cancelled_stop_wakes_a_resting_window_to_send_what_fell_due() {
    let mut window = ChangedWindow::open().await;
    window.enter_stopping(STOPPING_AT);
    window.drain_stop_until_rest(STOPPING_AT).await;
    window.fall_due().await;
    assert_eq!(window.counts, Vec::new());
    window
        .node
        .let_units_run_on(&window.domain, Some(STOPPING_AT + 1));
    window
        .node
        .confirm_stopping_domain(&window.domain, STOPPING_AT);
    window.take_a_turn().await;
    window.end_branch_in(ProcessorBranchStopMode::Detach).await;
    assert_eq!(window.results().await, one_result());
}

/// An orderly node save confirms and rests timed windows before tearing the domain down, so a
/// window that falls due after confirmation stays in saved state and emits once after restart.
#[nervix_primitives::test]
async fn a_saved_window_keeps_a_result_due_after_confirmation_for_restart() {
    let mut window = ChangedWindow::open().await;
    window.node.close_local_intake();
    window
        .node
        .mark_node_saving(crate::runtime::local_save::DomainsElsewhere::Every);
    window.drain_save_until_rest().await;
    window.fall_due().await;
    assert_eq!(
        window.counts,
        Vec::new(),
        "a resting window sends nothing during orderly node save teardown"
    );
    let window = window.end_and_reopen_output().await;
    window.continue_here().await;
    assert_eq!(window.results().await, one_result());
}

/// A window resting for a partition-move release keeps a result that falls due until the claimant
/// unit continues from its state and emits it once.
#[nervix_primitives::test]
async fn a_window_released_for_a_partition_move_leaves_once() {
    let (mut window, partition) = ChangedWindow::open_in_partition_transition().await;
    let key = window.acme.clone().assured("the released branch has a key");
    partition.publish(2, [(key, INCARNATION, BranchDecisionKind::Release)]);
    window.branch().set_resting(true);
    window.fall_due().await;
    assert_eq!(
        window.counts,
        Vec::new(),
        "a resting moved branch emits nothing while its unit still runs on"
    );
    let handoff = hand_off_processor_branch(
        &window.domain,
        window.fixture.processor.clone(),
        &window.acme,
        window.branch(),
        PartitionReleaseTime::WorkFinished,
        window.node.graceful_task_stop(),
    )
    .await
    .assured("releasing a branch hands off its lifetime");
    assert_eq!(handoff.incarnation, INCARNATION);
    let copy = window
        .node
        .replicated_window_processor_state(window.fixture.window_placement(
            &window.node,
            &window.domain,
            &window.acme,
        ))
        .assured("the node places the window it ran")
        .latest_snapshot(window.node.executor())
        .await
        .assured("the released window encodes");
    window.fixture.template.partition_transition = None;
    window.continue_elsewhere(copy).await;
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
        /// A change pauses the domain, drains it while its units rest and rebuilds it in place.
        Rebuild,
        /// A pause lets the units rest until the window's time ran out. The partition removes the
        /// branch just as the domain runs on.
        RemovalAfterARest,
        /// A domain STOP confirms that nothing moves, tears the domain down, and START restores it.
        Stop,
        /// A domain STOP confirms that nothing moves, then is called off while a stale confirm
        /// races the resume.
        CancelledStop,
        /// An orderly node save confirms that nothing moves, tears the domain down, and restart
        /// restores it.
        LocalSave,
        /// The branch's own partition gives the key away during a partition-count change while the
        /// unit itself stays on `RunsOn`, the branch rests and hands off via
        /// `hand_off_processor_branch`, and the new partition's unit continues from its state.
        PartitionRelease,
    }

    /// Invariant: the window's result reaches its relay exactly once. The domain's clock reaches the
    /// window's deadline in a task of its own, so in some schedule the time runs out before the
    /// freeze or the rest, between the freeze and the copy, between the copy and the end of the
    /// branch, inside its last flush, or after it. A branch that waits for its clock polls its two
    /// inputs in an order it draws at random, which the depth-first search refuses.
    fn one_result_leaves_whenever_the_window_falls_due(change: Change) {
        check_spinning_interleavings(move || shuttle::future::block_on(one_result_leaves(change)));
    }

    async fn one_result_leaves(change: Change) {
        let (mut window, partition) = match change {
            Change::PartitionRelease => {
                let (window, partition) = ChangedWindow::open_in_partition_transition().await;
                (window, Some(partition))
            }
            _ => (ChangedWindow::open().await, None),
        };
        match change {
            Change::Stop | Change::CancelledStop => window.enter_stopping(STOPPING_AT),
            Change::LocalSave => {
                window.node.close_local_intake();
                window
                    .node
                    .mark_node_saving(crate::runtime::local_save::DomainsElsewhere::Every);
            }
            Change::Move(_)
            | Change::MoveCalledOff
            | Change::ReplacementInAMove
            | Change::Replacement
            | Change::Rebuild
            | Change::RemovalAfterARest
            | Change::PartitionRelease => {}
        }
        let clock = window.clock();
        let time = nervix_primitives::task::spawn(async move { clock.hold(due_at()) });
        match change {
            Change::Move(departure) => {
                window.freeze().await;
                let copy = window.copy().await;
                window.depart(departure).await;
                time.await.assured(MODEL_TASK_JOINS);
                window.continue_elsewhere(copy).await;
            }
            Change::MoveCalledOff => {
                window.freeze().await;
                drop(window.copy().await);
                window.release().await;
                window.swap_out(UnitCourse::Replaced).await;
                time.await.assured(MODEL_TASK_JOINS);
                window.continue_here().await;
            }
            Change::ReplacementInAMove => {
                window.freeze().await;
                window.swap_out(UnitCourse::Replaced).await;
                window.release().await;
                time.await.assured(MODEL_TASK_JOINS);
                window.continue_here().await;
            }
            Change::Replacement => {
                window.swap_out(UnitCourse::Replaced).await;
                time.await.assured(MODEL_TASK_JOINS);
                window.continue_here().await;
            }
            Change::Rebuild => {
                window.rest().await;
                window = window.rebuild_here().await;
                window.run_on();
                time.await.assured(MODEL_TASK_JOINS);
                window.end_branch_in(ProcessorBranchStopMode::Detach).await;
            }
            Change::RemovalAfterARest => {
                window.rest().await;
                time.await.assured(MODEL_TASK_JOINS);
                window.take_a_turn().await;
                let node = window.node.clone();
                let domain = window.domain.clone();
                let running_on = nervix_primitives::task::spawn(async move {
                    node.let_units_run_on(&domain, Some(PAUSED_AT + 1));
                });
                ChangedWindow::assert_stopped(window.removal().await);
                running_on.await.assured(MODEL_TASK_JOINS);
            }
            Change::Stop => {
                window.drain_stop_until_rest(STOPPING_AT).await;
                window = window.end_and_reopen_output().await;
                time.await.assured(MODEL_TASK_JOINS);
                window.continue_here().await;
            }
            Change::CancelledStop => {
                window.drain_stop_until_rest(STOPPING_AT).await;
                window
                    .node
                    .let_units_run_on(&window.domain, Some(STOPPING_AT + 1));
                window
                    .node
                    .confirm_stopping_domain(&window.domain, STOPPING_AT);
                time.await.assured(MODEL_TASK_JOINS);
                window.take_a_turn().await;
                window.end_branch_in(ProcessorBranchStopMode::Detach).await;
            }
            Change::LocalSave => {
                window.drain_save_until_rest().await;
                window = window.end_and_reopen_output().await;
                time.await.assured(MODEL_TASK_JOINS);
                window.continue_here().await;
            }
            Change::PartitionRelease => {
                let partition =
                    partition.assured("partition release opens inside a partition transition");
                let key = window.acme.clone().assured("the released branch has a key");
                partition.publish(2, [(key, INCARNATION, BranchDecisionKind::Release)]);
                window.branch().set_resting(true);
                let handoff = hand_off_processor_branch(
                    &window.domain,
                    window.fixture.processor.clone(),
                    &window.acme,
                    window.branch(),
                    PartitionReleaseTime::WorkFinished,
                    window.node.graceful_task_stop(),
                )
                .await
                .assured("releasing a branch hands off its lifetime");
                assert_eq!(handoff.incarnation, INCARNATION);
                let copy = window
                    .node
                    .replicated_window_processor_state(window.fixture.window_placement(
                        &window.node,
                        &window.domain,
                        &window.acme,
                    ))
                    .assured("the node places the window it ran")
                    .latest_snapshot(window.node.executor())
                    .await
                    .assured("the released window encodes");
                window.fixture.template.partition_transition = None;
                time.await.assured(MODEL_TASK_JOINS);
                window.continue_elsewhere(copy).await;
            }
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

    #[test]
    fn shuttle_a_result_due_while_its_domain_is_drained_and_rebuilt_in_place_leaves_once() {
        one_result_leaves_whenever_the_window_falls_due(Change::Rebuild);
    }

    #[test]
    fn shuttle_a_result_due_at_rest_leaves_once_from_a_branch_removed_as_its_domain_runs_on() {
        one_result_leaves_whenever_the_window_falls_due(Change::RemovalAfterARest);
    }

    #[test]
    fn shuttle_a_result_due_while_a_stop_confirms_and_ends_the_domain_leaves_once() {
        one_result_leaves_whenever_the_window_falls_due(Change::Stop);
    }

    #[test]
    fn shuttle_a_result_due_during_a_cancelled_stop_leaves_once() {
        one_result_leaves_whenever_the_window_falls_due(Change::CancelledStop);
    }

    #[test]
    fn shuttle_a_result_due_while_a_saving_node_confirms_and_stops_leaves_once() {
        one_result_leaves_whenever_the_window_falls_due(Change::LocalSave);
    }

    #[test]
    fn shuttle_a_result_due_while_its_branch_is_released_for_a_partition_move_leaves_once() {
        one_result_leaves_whenever_the_window_falls_due(Change::PartitionRelease);
    }
}
