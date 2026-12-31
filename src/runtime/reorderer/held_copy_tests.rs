//! What a reorderer's branch publishes of the rows it holds, and what the next branch of its key
//! continues with.
//!
//! Layer: harness.
//! - **Owns.** A node with one reorderer whose branches a test builds, feeds and ends one after
//!   another, as restores, evictions and planned moves do.
//! - **Depends on.** The production branch template, branch runtime and replicated held rows, and
//!   the domain's clock and root tracker.
//! - **Must not know.** How a copy is encoded or stored, or which unit runs a branch.

use std::time::Duration;

use nervix_models::{
    CheckpointLineage, ClusterSchedule, CommandExecutionReference, DomainNodeRef,
    DomainNodeUnitRef, DomainStatus, DomainStop, DomainStopCause, DomainStopEnding,
    DomainStopReport, StopEnding, StopRequestId, Unit,
};
use nervix_primitives::sync::{CancellationToken, mpsc, oneshot, watch};

use super::*;
use crate::{
    registry::PlannedClusterRevision,
    runtime::{
        BranchTemplate, ProcessorCheckpointPurpose, ProcessorRuntimeContext, RelayProcessorNode,
        RelayProcessorOperationNode, RelayProcessorOperationTemplate, RelayProcessorOutputTemplate,
        RelayProcessorOutputsTemplate, RetainedStateOpening, RuntimeFlushPolicy, UnitCourse,
        branch_listing::ContinuedCopy,
        checked_add_duration_to_timestamp, compile_reorderer_program, domain,
        install_unpaced_test_domain, junction_branch_template, named,
        processor_branch_events::BranchCommands,
        processor_branch_task::{
            BranchIntake, BranchTaskChannels, PreparedProcessorBranch, ProcessorBranchCommand,
            ProcessorBranchLifetime, ProcessorBranchRunIdentity, ProcessorSnapshotTask,
            run_processor_branch_task,
        },
        processors::ReordererOutputBuffer,
        publish_state_identity,
        published_generation::Generation,
        string_branch_key,
        test_fixtures::TestUnitFreeze,
        test_inherited_key_plan, test_schema, unpaced_domain_state,
    },
    runtime_schema::{CompiledSchema, RuntimeValue},
};

const HOUR: Duration = Duration::from_secs(3600);
/// A bound that passed before the next branch of a key opens.
const OVERDUE: Duration = Duration::from_nanos(1);
pub(super) const LIFETIME: u64 = 41;

/// The reorderer every node of these tests runs. It orders the rows of relay `incoming` by `rank`.
pub(in crate::runtime) fn by_rank() -> ModelName {
    named("by_rank")
}

pub(in crate::runtime) fn row_schema() -> Arc<CompiledSchema> {
    test_schema(&[("id", ParseAsType::I64), ("rank", ParseAsType::I64)])
}

/// One row: which it is, and what orders it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Row {
    pub(super) id: i64,
    pub(super) rank: i64,
}

impl Row {
    /// Rows numbered from `first`, each ordered by the next of `ranks`.
    pub(super) fn numbered(first: i64, ranks: &[i64]) -> Vec<Self> {
        let mut rows = Vec::with_capacity(ranks.len());
        for (id, rank) in (first..).zip(ranks) {
            rows.push(Self { id, rank: *rank });
        }
        rows
    }
}

/// An output route: its relay, and how long after its first row its flush releases what it holds.
#[derive(Debug, Clone, Copy)]
pub(super) struct Route {
    relay: &'static str,
    flush: Duration,
}

pub(super) const LATE: Route = Route {
    relay: "late",
    flush: HOUR,
};
pub(super) const AUDIT: Route = Route {
    relay: "audit",
    flush: Duration::from_secs(7200),
};

/// The reorderer with one route, for a unit that a check runs itself. It holds each row for `hold`.
#[cfg(feature = "shuttle")]
pub(in crate::runtime) fn holding_rows_for(hold: Duration) -> BranchTemplate {
    let route = Route {
        flush: hold,
        ..LATE
    };
    ReordererNode::template(&[route], hold, row_schema())
}

pub(super) struct ReordererNode {
    runtime: Runtime,
    domain: DomainName,
    template: BranchTemplate,
}

impl ReordererNode {
    pub(super) fn new(routes: &[Route]) -> Self {
        let runtime = Runtime::default();
        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        publish_state_identity(&runtime, &domain, ModelKind::Reorderer, by_rank());
        Self {
            runtime,
            domain,
            template: Self::template(routes, HOUR, row_schema()),
        }
    }

    /// The same node once its reorderer sends to `routes` and holds a row for `max_time`.
    fn altered(self, routes: &[Route], max_time: Duration) -> Self {
        Self {
            template: Self::template(routes, max_time, row_schema()),
            ..self
        }
    }

    fn template(
        routes: &[Route],
        max_time: Duration,
        input: Arc<CompiledSchema>,
    ) -> BranchTemplate {
        let order_by = test_inherited_key_plan("rank", ParseAsType::I64);
        let program = compile_reorderer_program(
            &by_rank(),
            &order_by,
            &input,
            None,
            nervix_vm::VmSettings::default(),
        )
        .assured("the order key compiles");
        let mut outputs = Vec::with_capacity(routes.len());
        for route in routes {
            outputs.push(RelayProcessorOutputTemplate {
                output_relay: named(route.relay),
                construction: nervix_models::RouteConstruction::default(),
                flush_policy: Some(RuntimeFlushPolicy::Each {
                    interval: route.flush,
                    max_batch_size: 1024 * 1024,
                }),
                compiled_program: None,
            });
        }
        let mut template = junction_branch_template(by_rank().as_str(), "incoming");
        template.owner.node.kind = ModelKind::Reorderer;
        let processor = template
            .processors
            .get_mut(&by_rank())
            .assured("the fixture declares its one processor");
        processor.kind = ModelKind::Reorderer;
        processor.operation = RelayProcessorOperationTemplate::Reorderer {
            output_routes: RelayProcessorOutputsTemplate { routes: outputs },
            held_schemas: Arc::new(HeldRowSchemas::new(input, &order_by)),
            order_by,
            max_time,
            compiled_program: Some(program),
        };
        template
    }

    /// The branch of `key` a unit builds as it restores the branches of its last list.
    async fn restored(&self, key: &Option<BranchKey>, incarnation: u64) -> HeldBranch {
        let mut branch = self
            .template
            .instantiate(
                &self.runtime,
                &self.domain,
                key.clone(),
                incarnation,
                crate::runtime::processor_template::BranchWasmGeneration::Recorded,
                &RetainedStateOpening::OnNodeExecutor,
            )
            .await
            .assured("the branch builds on the test domain")
            .into_inner();
        branch
            .refresh_domain_routing()
            .assured("the test domain publishes its routing");
        HeldBranch { branch }
    }

    /// The branch of `key` a unit builds for a record of a key it runs no branch for.
    pub(super) async fn appeared(&self, key: &Option<BranchKey>, incarnation: u64) -> HeldBranch {
        let mut branch = self.restored(key, incarnation).await;
        branch
            .node()
            .begin_branch_state(self.runtime.executor())
            .assured("a reorderer's branch begins without a window to open");
        branch
    }

    /// How many rows a pause or a backup of the domain waits for.
    fn rows_in_motion(&self) -> usize {
        self.runtime
            .domain_ack_root_tracker(&self.domain)
            .outstanding()
    }

    /// Makes the node learn that `history` of the reorderer's unit began at another node. The first
    /// history a node learns is also the one its own run of the unit forms its state in.
    fn learn_history(&self, history: CheckpointLineage) {
        let elsewhere = PlannedClusterRevision::of(&ClusterSchedule::default())
            .assured("a schedule without a domain is complete");
        let unit = DomainNodeUnitRef::new(
            DomainNodeRef::node_in(self.domain.clone(), ModelKind::Reorderer, by_rank()),
            Unit::SINGLE,
        );
        self.runtime.install_checkpoint_lineages(
            &BTreeMap::from([(unit, history)]),
            &elsewhere,
            &named("node-1"),
        );
    }

    /// Installs the committed record of a stop that ended as `ended`.
    fn stop(&self, ended: DomainStopEnding) {
        let mut state = unpaced_domain_state(self.domain.as_str());
        state.status = DomainStatus::Stopped;
        state.stop = Some(DomainStop::Ended(ended));
        self.runtime
            .sync_domains(&BTreeMap::from([(self.domain.clone(), state)]));
    }

    /// Installs the domain's next start, whose clock is one of its own.
    fn start_again(&self) {
        let mut state = unpaced_domain_state(self.domain.as_str());
        state.start_version = 1;
        self.runtime
            .sync_domains(&BTreeMap::from([(self.domain.clone(), state)]));
    }

    /// Holds the domain's clock at `instant`.
    fn hold_clock(&self, instant: Timestamp) {
        self.runtime
            .inner
            .domains
            .get(&self.domain)
            .assured("the fixture installed its domain")
            .clock
            .hold(instant);
    }
}

pub(super) struct HeldBranch {
    pub(super) branch: BranchRuntime,
}

impl HeldBranch {
    fn node(&mut self) -> &mut RelayProcessorNode {
        self.branch
            .processors
            .get_mut(&by_rank())
            .assured("the branch runs its one processor")
    }

    pub(super) fn copy(&mut self) -> &mut HeldRowsCopy {
        let RelayProcessorOperationNode::Reorderer { held_copy, .. } = &mut self.node().operation
        else {
            panic!("the fixture runs a reorderer");
        };
        held_copy
    }

    fn buffers(&mut self) -> &mut [ReordererOutputBuffer] {
        let RelayProcessorOperationNode::Reorderer { output_buffers, .. } =
            &mut self.node().operation
        else {
            panic!("the fixture runs a reorderer");
        };
        output_buffers
    }

    /// Hands the branch `rows` in one batch, which no source waits for.
    pub(super) async fn hand(&mut self, rows: &[Row]) {
        self.hand_with(rows, vec![AckSet::empty(); rows.len()])
            .await;
    }

    /// Hands the branch `rows` in one batch, each with its acknowledgement of `acks`.
    pub(super) async fn hand_with(&mut self, rows: &[Row], acks: Vec<AckSet>) {
        let schema = row_schema();
        let mut values = Vec::with_capacity(rows.len());
        for row in rows {
            values.push(vec![
                ("id".to_string(), RuntimeValue::I64(row.id)),
                ("rank".to_string(), RuntimeValue::I64(row.rank)),
            ]);
        }
        let batch = schema
            .batch_from_test_rows(values)
            .assured("the rows follow the test schema");
        let batch = RelayRecordBatch::from_runtime_batch(
            schema,
            self.branch.key.clone(),
            batch,
            RecordMetadataColumns::from_ingestion_nanos(vec![7; rows.len()]),
            acks,
        )
        .assured("every row has its watermark and acknowledgement");
        self.branch
            .execute_processor_input(&by_rank(), &named("incoming"), batch)
            .await;
    }

    /// Publishes what the branch holds, as the snapshot task asks it to.
    fn publish(&mut self) {
        self.branch
            .snapshot_processor_live_state(&by_rank())
            .assured("the test domain's clock runs");
    }

    /// Publishes the last state of the branch, as its task does once it stops.
    fn end(&mut self) {
        self.branch
            .publish_final_processor_state(&by_rank())
            .assured("a branch cuts its rows without a clock");
    }

    /// Freezes the branch's unit, as a planned move does.
    fn freeze(&self) -> TestUnitFreeze {
        let unit = DomainNodeUnitRef::new(
            self.branch.owner.node.in_domain(&self.branch.domain),
            self.branch.owner.unit,
        );
        TestUnitFreeze::of(&self.branch.runtime, unit)
    }

    /// Runs the checkpoint a planned move takes of a frozen branch, and ends the move.
    async fn hand_over(&mut self) {
        let freeze = self.freeze();
        let now = self.now();
        let mut node = self
            .branch
            .processors
            .remove(&by_rank())
            .assured("the branch runs its one processor");
        node.checkpoint_live_state(
            &mut self.branch,
            now,
            ProcessorCheckpointPurpose::OwnershipHandoff(freeze.begin_hand_over()),
        )
        .await
        .assured("a reorderer hands over without an effect that can fail");
        self.branch.processors.insert(by_rank(), node);
        freeze.lift();
    }

    fn now(&self) -> Timestamp {
        self.clock().now()
    }

    fn clock(&self) -> DomainExecutionSnapshot {
        self.branch
            .domain_clock
            .snapshot()
            .assured("the test domain runs")
    }

    async fn tick(&mut self) {
        let snapshot = self.clock();
        self.branch.tick(UnitCourse::RunsOn, &snapshot).await;
    }

    async fn flush(&mut self, course: UnitCourse) {
        let snapshot = self.clock();
        self.branch.force_flush(course, &snapshot).await;
    }

    fn published(&mut self) -> StdArc<Generation<Option<ReordererGeneration>>> {
        self.copy().publication().generations.load()
    }

    /// Whether the snapshot task still asks the branch for a publication.
    fn is_changed(&mut self) -> bool {
        self.copy().publication().generations.is_live_dirty()
    }

    /// The rows each route holds, in the order they arrived.
    fn held(&mut self) -> Vec<Vec<HeldRow>> {
        let mut routes = Vec::new();
        for buffer in self.buffers() {
            let mut rows = Vec::new();
            for batch in buffer.held_snapshot().entries() {
                for (index, order) in batch.row_order.iter().enumerate() {
                    rows.push(HeldRow {
                        row: row_of(&batch.batch, index),
                        arrival_sequence: order.arrival_sequence,
                        received_at: batch.received_at,
                    });
                }
            }
            routes.push(rows);
        }
        routes
    }

    /// The identities of the rows each route holds, in the order they arrived.
    pub(super) fn held_ids(&mut self) -> Vec<Vec<i64>> {
        let mut routes = Vec::new();
        for rows in self.held() {
            routes.push(rows.iter().map(|held| held.row.id).collect());
        }
        routes
    }

    /// Releases what the route at `index` holds, and returns its rows in the order they leave.
    pub(super) fn release(&mut self, index: usize) -> Vec<i64> {
        self.copy().mark_changed();
        let released = self.buffers()[index]
            .take_ordered_batch()
            .assured("the route holds rows");
        let mut ids = Vec::new();
        for row in 0..released.record_batch().num_rows() {
            ids.push(row_of(&released.batch, row).id);
        }
        ids
    }

    /// When the flush of each route releases what it holds.
    fn flushes(&mut self) -> Vec<Option<Timestamp>> {
        let now = self.now();
        let routes = &self.node().operation.output_routes().routes;
        let mut flushes = Vec::with_capacity(routes.len());
        for route in routes {
            flushes.push(RouteFlush::of(route).due_at(now));
        }
        flushes
    }
}

/// One row as a route holds it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct HeldRow {
    row: Row,
    arrival_sequence: u64,
    received_at: Timestamp,
}

pub(super) fn row_of(batch: &RuntimeRecordBatch, index: usize) -> Row {
    let value = |field: &str| {
        let value = batch
            .value(index, field)
            .assured("every row holds the test schema's fields");
        let Some(RuntimeValue::I64(value)) = value else {
            panic!("the test schema's fields are required numbers");
        };
        value
    };
    Row {
        id: value("id"),
        rank: value("rank"),
    }
}

/// A planned move has the branch publish a copy without its rows. Whoever waited until the move was
/// given up asks for the branch's state at once, before the branch itself noticed the end of the
/// move. The answer holds the rows all the same, because the branch goes on with them.
#[nervix_primitives::test]
async fn a_branch_asked_right_after_its_move_was_given_up_publishes_its_rows() {
    let node = ReordererNode::new(&[LATE]);
    let mut held = node.appeared(&None, LIFETIME).await;
    held.hand(&Row::numbered(0, &[2, 1])).await;
    let publication = held.copy().publication().clone();
    let freeze = held.freeze();
    let HeldBranch { branch } = held;
    let counters = node
        .runtime
        .unit_quiesce_counters(&node.domain, branch.owner.clone());
    let context = ProcessorRuntimeContext::new(node.runtime.clone(), node.domain.clone());
    let identity = ProcessorBranchRunIdentity {
        processor: by_rank(),
        incarnation: LIFETIME,
        claimed_copy: None,
    };
    let clock = node
        .runtime
        .bind_domain_clock(&node.domain)
        .expect("the test domain has a clock");
    let intake = BranchIntake::new(clock, LIFETIME, counters.clone());
    let (commands, command_rx) = mpsc::channel(1);
    let (requests, request_rx) = mpsc::channel(1);
    let (shutdown_tx, _) = watch::channel(false);
    let taken = BranchCommands::new(
        &context,
        &identity,
        &branch,
        command_rx,
        CancellationToken::new(),
    );
    let running = nervix_primitives::task::spawn(run_processor_branch_task(
        context,
        identity,
        branch,
        BranchTaskChannels {
            intake,
            commands: taken,
            claim_rest: None,
        },
        counters,
        ProcessorSnapshotTask {
            shutdown_tx,
            task: None,
            requests: Some(request_rx),
        },
        None,
    ));
    let (response, handed_over) = oneshot::channel();
    commands
        .send(ProcessorBranchCommand::Checkpoint {
            purpose: ProcessorCheckpointPurpose::OwnershipHandoff(freeze.begin_hand_over()),
            response,
        })
        .await
        .assured("the branch runs");
    handed_over
        .await
        .assured("the branch answers the move")
        .assured("a reorderer hands over without an effect that can fail");
    assert!(
        publication.generations.load().value.is_none(),
        "the move takes along no row"
    );

    // The branch sleeps as a frozen one. Nothing here gives it a turn before both are there: the
    // end of the move, and the request.
    freeze.lift();
    let (response, published) = oneshot::channel();
    requests
        .try_send(response)
        .assured("the branch has answered every request before this one");
    published
        .await
        .assured("the branch answers the request")
        .assured("the test domain's clock runs");
    let published = publication.generations.load();
    let kept = published
        .value
        .as_ref()
        .assured("the branch goes on with its rows");
    assert_eq!(kept.batches.len(), 1);
    drop(commands);
    running
        .await
        .assured("the branch ends once nobody commands it");
}

/// A branch that never held a row publishes nothing. One that holds rows publishes them once for
/// every change, with each route's flush, and one whose rows all left publishes that once too.
#[nervix_primitives::test]
async fn a_branch_publishes_what_it_holds_and_then_once_that_it_holds_nothing() {
    let node = ReordererNode::new(&[LATE, AUDIT]);
    let mut branch = node.appeared(&None, LIFETIME).await;
    branch.publish();
    assert_eq!(branch.published().revision, 0);
    assert!(branch.published().value.is_none());

    branch.hand(&Row::numbered(0, &[30, 10])).await;
    branch.hand(&Row::numbered(2, &[20])).await;
    assert!(branch.is_changed());
    branch.publish();
    assert!(!branch.is_changed());
    let flushes = branch.flushes();
    let published = branch.published();
    let held = published.value.as_ref().assured("the branch holds rows");
    assert_eq!(held.incarnation, LIFETIME);
    assert_eq!(held.next_arrival_sequence, 3);
    assert_eq!(held.batches.len(), 2);
    let mut expected = Vec::new();
    for (route, flush_at) in [LATE, AUDIT].into_iter().zip(flushes) {
        assert!(flush_at.is_some(), "the route's flush is armed");
        expected.push(HeldRoute {
            relay: named(route.relay),
            batches: 2,
            rows: 3,
            flush_at,
        });
    }
    assert_eq!(held.routes, expected);

    branch.flush(UnitCourse::Ends).await;
    assert_eq!(branch.held_ids(), [Vec::<i64>::new(), Vec::new()]);
    assert!(branch.is_changed());
    branch.publish();
    let published = branch.published();
    let held = published
        .value
        .as_ref()
        .assured("the branch goes on without a row");
    assert!(!held.holds_rows());
    assert_eq!(held.next_arrival_sequence, 3);

    branch.copy().mark_changed();
    branch.publish();
    assert_eq!(
        branch.published().revision,
        published.revision,
        "nothing is left to say"
    );
    assert!(!branch.is_changed());
}

/// The next branch of a key holds, in each route, the rows the route held at the last publication,
/// received when they were and flushed when they would have been. A row that arrives later orders
/// after the restored rows of its rank.
#[nervix_primitives::test]
async fn the_next_branch_of_a_key_continues_every_route_with_the_rows_it_held() {
    let node = ReordererNode::new(&[LATE, AUDIT]);
    let mut branch = node.appeared(&None, LIFETIME).await;
    branch.hand(&Row::numbered(0, &[30, 10])).await;
    assert_eq!(branch.release(0), [1, 0]);
    branch.hand(&Row::numbered(2, &[20, 10])).await;
    branch.publish();
    let held = branch.held();
    let flushes = branch.flushes();
    // Rows a branch takes in after its last publication end with it.
    branch.hand(&Row::numbered(4, &[1])).await;
    drop(branch);

    let mut next = node.restored(&None, LIFETIME).await;
    assert_eq!(next.held_ids(), [vec![2, 3], vec![0, 1, 2, 3]]);
    assert_eq!(next.held(), held);
    assert_eq!(next.flushes(), flushes);
    assert!(!next.is_changed(), "the branch holds what is published");
    next.hand(&Row::numbered(5, &[10])).await;
    assert_eq!(next.release(0), [3, 5, 2]);
    assert_eq!(next.release(1), [1, 3, 5, 2, 0]);
}

/// A node learns that another node owns a unit while the unit still runs here, and a branch can
/// begin on it then. Its rows stay in the unit's own time as owner: marked as the new owner's, they
/// would pass for the rows of that owner's branch of the key.
#[nervix_primitives::test]
async fn a_branch_that_begins_on_a_lost_unit_keeps_its_rows_in_the_units_history() {
    let first = CheckpointLineage::new(10);
    let node = ReordererNode::new(&[LATE]);
    node.learn_history(first);
    node.learn_history(CheckpointLineage::new(11));

    let key = string_branch_key("tenant", "acme");
    let mut branch = node.appeared(&key, LIFETIME).await;
    let placement = &branch.copy().publication().placement;
    assert_eq!(placement.checkpoint_lineage.current(), first);
}

/// Every restored row is work in motion again, once however many routes hold it, until the last of
/// them has passed it on.
#[nervix_primitives::test]
async fn a_restored_row_is_in_motion_until_every_route_released_it() {
    let node = ReordererNode::new(&[LATE, AUDIT]);
    let mut branch = node.appeared(&None, LIFETIME).await;
    branch.hand(&Row::numbered(0, &[2, 1, 3])).await;
    branch.publish();
    drop(branch);
    assert_eq!(node.rows_in_motion(), 0, "no source waits for the rows");

    let mut next = node.restored(&None, LIFETIME).await;
    assert_eq!(node.rows_in_motion(), 3);
    next.release(0);
    assert_eq!(node.rows_in_motion(), 3);
    next.release(1);
    assert_eq!(node.rows_in_motion(), 0);
}

/// The rows a branch continues with keep it from expiring, like rows a source sent, until every
/// route has passed them on. A node that starts restores its branches when it knows its partitions
/// and does not run the domain's schedule yet.
#[nervix_primitives::test]
async fn a_branch_counts_the_rows_it_continued_with_until_they_are_through() {
    let key = string_branch_key("tenant", "acme");
    let acme = key.clone().assured("one string field forms a branch key");
    let by_tenant: ParametrizerName = named("by_tenant");
    let mut node = ReordererNode::new(&[LATE, AUDIT]);
    node.template.parametrizer = Some(by_tenant.clone());
    node.runtime.install_test_branch_partition(
        &node.domain,
        &by_tenant,
        Unit::SINGLE,
        named("node-1"),
        [(acme.clone(), LIFETIME)],
    );
    let mut branch = node.appeared(&key, LIFETIME).await;
    branch.hand(&Row::numbered(0, &[2, 1])).await;
    branch.publish();
    drop(branch);

    let mut next = node.restored(&key, LIFETIME).await;
    let count = node
        .runtime
        .branch_work_of_part(&node.domain, &by_tenant, &acme, LIFETIME)
        .assured("the node's partition decides about the key");
    assert!(count.read().accepted);
    next.release(0);
    assert!(
        count.read().accepted,
        "the other route still holds the rows"
    );
    next.release(1);
    assert!(!count.read().accepted);
}

/// A branch of a key passes on nothing of a copy before its partition is known to list the branch,
/// however long the rows are overdue and whatever asks for them. Once it is, they are due at once.
#[nervix_primitives::test]
async fn a_restored_branch_of_a_key_holds_its_rows_until_its_partition_lists_it() {
    let key = string_branch_key("tenant", "acme");
    let node = ReordererNode::new(&[LATE]);
    let mut branch = node.appeared(&key, LIFETIME).await;
    branch.hand(&Row::numbered(0, &[2, 1])).await;
    branch.publish();
    drop(branch);

    let node = node.altered(&[LATE], OVERDUE);
    let mut next = node.restored(&key, LIFETIME).await;
    let listing = next
        .branch
        .awaited_listing(&by_rank())
        .assured("the branch continued with rows");
    assert!(!listing.is_confirmed());
    assert_eq!(next.branch.next_deadline(UnitCourse::RunsOn), None);
    assert!(next.branch.buffer_deadlines().is_empty());
    let takes_flush = |branch: &BranchRuntime, course| {
        branch.processor_takes_force_flush(&by_rank(), false, course)
    };
    assert!(takes_flush(&next.branch, UnitCourse::RunsOn));
    assert!(!takes_flush(&next.branch, UnitCourse::Ends));
    next.tick().await;
    next.flush(UnitCourse::RunsOn).await;
    next.flush(UnitCourse::Ends).await;
    assert_eq!(next.held_ids(), [[0, 1]]);

    next.branch.open_held_rows(&by_rank());
    assert!(listing.is_confirmed());
    assert!(next.branch.awaited_listing(&by_rank()).is_none());
    assert!(takes_flush(&next.branch, UnitCourse::Ends));
    let due = next
        .branch
        .next_deadline(UnitCourse::RunsOn)
        .assured("the rows may leave now");
    assert!(due <= next.now(), "the rows are overdue");
    next.tick().await;
    assert_eq!(next.held_ids(), [Vec::<i64>::new()]);
}

/// A unit that hands its branches over tells them what the list says and asks for their rows in
/// one step. The rows leave under the key that ends, before the branch took the signal up.
#[nervix_primitives::test]
async fn a_listed_branch_releases_its_rows_to_the_end_of_their_key_at_once() {
    let key = string_branch_key("tenant", "acme");
    let node = ReordererNode::new(&[LATE]);
    let mut branch = node.appeared(&key, LIFETIME).await;
    branch.hand(&Row::numbered(0, &[2, 1])).await;
    branch.publish();
    drop(branch);

    let mut next = node.restored(&key, LIFETIME).await;
    let listing = next
        .branch
        .awaited_listing(&by_rank())
        .assured("the branch continued with rows");
    listing.confirm();
    next.flush(UnitCourse::Ends).await;
    assert_eq!(next.held_ids(), [Vec::<i64>::new()]);
}

/// The key of a restored branch's rows can end before its unit has found the branch in its
/// partition's list. The branch still passes on none of them, and all of them once the list names
/// it, although nothing else asks for them then.
#[nervix_primitives::test]
async fn rows_whose_key_ended_leave_once_their_partition_lists_the_branch() {
    let key = string_branch_key("tenant", "acme");
    let node = ReordererNode::new(&[LATE]);
    let mut branch = node.appeared(&key, LIFETIME).await;
    branch.hand(&Row::numbered(0, &[2, 1])).await;
    branch.publish();
    drop(branch);

    let (unit, course) = watch::channel(UnitCourse::RunsOn);
    let mut context = ProcessorRuntimeContext::new(node.runtime.clone(), node.domain.clone());
    context.course = course;
    let next = PreparedProcessorBranch::prepare(
        context,
        &node.template,
        key,
        ProcessorBranchLifetime::Restored { claimed_copy: None },
        LIFETIME,
        crate::runtime::processor_template::BranchWasmGeneration::Recorded,
        &RetainedStateOpening::OnNodeExecutor,
    )
    .await
    .assured("the branch restores on the test domain")
    .start(VecDeque::new(), None);
    let Some(ContinuedCopy::HeldRows(listing)) = &next.continued_copy else {
        panic!("the branch continued with rows and awaits its listing");
    };
    let held = async || {
        next.inspected()
            .await
            .assured("the running branch answers its unit")
            .rows()
    };

    UnitCourse::Ends.publish(&unit);
    // The branch takes the end up between its two answers.
    assert_eq!(held().await, 2);
    assert_eq!(held().await, 2);
    listing.confirm();
    nervix_primitives::time::timeout(Duration::from_secs(10), async {
        while held().await > 0 {
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .assured("the rows leave as soon as the list names their branch");
}

/// A domain can start again at an earlier time than it stopped at. A row restored from the later
/// time counts as received when the branch continues, and its route flushes no later than a flush
/// armed then, so the rows that arrive behind it wait no longer than the reorderer lets them.
#[nervix_primitives::test]
async fn rows_of_a_later_time_hold_nothing_back_after_a_start_at_an_earlier_one() {
    let node = ReordererNode::new(&[LATE, AUDIT]);
    let mut branch = node.appeared(&None, LIFETIME).await;
    branch.hand(&Row::numbered(0, &[2, 1])).await;
    branch.publish();
    let received = branch.now();
    drop(branch);

    node.start_again();
    let earlier = Timestamp::from_unix_nanos(1_000_000_000_000_000_000);
    assert!(earlier < received, "the domain starts long before");
    node.hold_clock(earlier);
    let mut next = node.restored(&None, LIFETIME).await;
    assert_eq!(next.held_ids(), [[0, 1], [0, 1]]);
    for route in next.held() {
        for held in route {
            assert_eq!(held.received_at, earlier);
        }
    }
    let mut flushes = Vec::new();
    for route in [LATE, AUDIT] {
        flushes.push(Some(checked_add_duration_to_timestamp(
            earlier,
            route.flush,
        )));
    }
    assert_eq!(next.flushes(), flushes);

    next.hand(&Row::numbered(2, &[0])).await;
    let due = checked_add_duration_to_timestamp(earlier, HOUR);
    assert_eq!(next.branch.next_deadline(UnitCourse::RunsOn), Some(due));
    node.hold_clock(due);
    next.tick().await;
    assert_eq!(next.held_ids(), [Vec::<i64>::new(), Vec::new()]);
}

/// A record reaches a branch through the list that names it, so input releases a restored branch
/// too, and only a branch that continued with rows waits at all.
#[nervix_primitives::test]
async fn only_a_restored_branch_with_rows_waits_and_input_ends_the_wait() {
    let key = string_branch_key("tenant", "acme");
    let node = ReordererNode::new(&[LATE]);
    let mut branch = node.appeared(&key, LIFETIME).await;
    assert!(branch.branch.awaited_listing(&by_rank()).is_none());
    branch.hand(&Row::numbered(0, &[2])).await;
    branch.publish();
    drop(branch);

    let mut next = node.restored(&key, LIFETIME).await;
    let listing = next
        .branch
        .awaited_listing(&by_rank())
        .assured("the branch continued with rows");
    next.hand(&Row::numbered(1, &[1])).await;
    assert!(listing.is_confirmed());
    assert!(next.branch.next_deadline(UnitCourse::RunsOn).is_some());
    assert_eq!(next.release(0), [1, 0]);
    next.publish();
    drop(next);

    let empty = node.restored(&key, LIFETIME).await;
    assert!(
        empty.branch.awaited_listing(&by_rank()).is_none(),
        "a branch without a row has nothing to hold back"
    );
    let unparametrized = ReordererNode::new(&[LATE]);
    let mut branch = unparametrized.appeared(&None, LIFETIME).await;
    branch.hand(&Row::numbered(0, &[2])).await;
    branch.publish();
    drop(branch);
    let mut next = unparametrized.restored(&None, LIFETIME).await;
    assert_eq!(next.held_ids(), [[0]]);
    assert!(
        next.branch.awaited_listing(&by_rank()).is_none(),
        "nothing removes the one branch of unparametrized work"
    );
}

/// How a branch ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ending {
    /// Its unit stops, and the rows it holds are refused to their sources.
    Stop,
    /// Its partition removes it.
    Eviction,
    /// A planned move takes its unit to another node.
    Move,
}

impl Ending {
    const ALL: [Self; 3] = [Self::Stop, Self::Eviction, Self::Move];

    async fn end(self, branch: &mut HeldBranch) {
        match self {
            Self::Stop => {}
            Self::Eviction => branch.branch.evict().await,
            Self::Move => branch.hand_over().await,
        }
        branch.end();
    }
}

/// However a branch ends, the rows it still holds are not in its last copy, and nothing it does
/// afterwards publishes them.
#[nervix_primitives::test]
async fn a_branch_that_ends_leaves_no_row_behind() {
    let key = string_branch_key("tenant", "acme");
    for ending in Ending::ALL {
        nervix_primitives::task::consume_budget().await;
        let node = ReordererNode::new(&[LATE]);
        let mut branch = node.appeared(&key, LIFETIME).await;
        branch.hand(&Row::numbered(0, &[2, 1])).await;
        branch.publish();
        branch.hand(&Row::numbered(2, &[3])).await;
        ending.end(&mut branch).await;
        let last = branch.published();
        assert!(last.value.is_none(), "{ending:?}");
        assert!(!branch.is_changed(), "{ending:?}");

        branch.copy().mark_changed();
        branch.publish();
        assert_eq!(branch.published().revision, last.revision, "{ending:?}");
        drop(branch);
        let mut next = node.restored(&key, LIFETIME).await;
        assert_eq!(next.held_ids(), [Vec::<i64>::new()], "{ending:?}");
    }
}

/// A stop whose domain ended a branch that still held rows, and the rows the next one holds.
struct StoppedBranch {
    ending: StopEnding,
    report: Option<DomainStopReport>,
    left: Vec<i64>,
}

/// A completed stop cuts what a branch still holds, and its last copy holds nothing. An enforced one
/// leaves the last copy as it was, also on a node that learns of the stop only after every report
/// was committed, and the branch continues with its rows once the domain starts again.
#[nervix_primitives::test]
async fn only_an_enforced_stop_leaves_the_rows_of_the_last_copy() {
    let request = StopRequestId::Operator(
        CommandExecutionReference::parse("operator-stop").assured("the reference is valid"),
    );
    let enforced = StopEnding::Enforced {
        by: request.clone(),
    };
    let stops = [
        StoppedBranch {
            ending: StopEnding::Completed,
            report: None,
            left: Vec::new(),
        },
        StoppedBranch {
            ending: enforced.clone(),
            report: None,
            left: vec![0, 1],
        },
        StoppedBranch {
            ending: enforced,
            report: Some(DomainStopReport::default()),
            left: vec![0, 1],
        },
    ];
    for stop in stops {
        nervix_primitives::task::consume_budget().await;
        let case = format!("{:?}, reported: {}", stop.ending, stop.report.is_some());
        let node = ReordererNode::new(&[LATE]);
        let mut branch = node.appeared(&None, LIFETIME).await;
        branch.hand(&Row::numbered(0, &[2, 1])).await;
        branch.publish();
        // A row taken in after the last copy ends with the branch, however the domain stopped.
        branch.hand(&Row::numbered(2, &[3])).await;
        node.stop(DomainStopEnding {
            cause: DomainStopCause::Operator,
            ending: stop.ending,
            resolved: vec![request.clone()],
            report: stop.report,
        });
        branch.end();
        assert!(!branch.is_changed(), "{case}");
        drop(branch);

        node.start_again();
        let mut next = node.restored(&None, LIFETIME).await;
        assert_eq!(next.held_ids(), [stop.left], "{case}");
    }
}

/// A planned move carries an empty copy, because the branch cuts its rows once the move is
/// committed, and nothing publishes them while the unit is frozen. A unit that takes work again
/// kept its rows, and publishes them again.
#[nervix_primitives::test]
async fn a_planned_move_carries_no_row_and_an_abandoned_one_loses_none() {
    let node = ReordererNode::new(&[LATE]);
    let mut branch = node.appeared(&None, LIFETIME).await;
    branch.hand(&Row::numbered(0, &[2, 1])).await;
    branch.publish();
    branch.hand_over().await;
    let handed_over = branch.published();
    assert!(handed_over.value.is_none());
    branch.publish();
    assert_eq!(branch.published().revision, handed_over.revision);
    assert!(branch.is_changed(), "the branch still holds rows");
    assert_eq!(branch.held_ids(), [[0, 1]]);

    branch.branch.take_back_held_rows(&by_rank());
    branch.publish();
    assert!(!branch.is_changed());
    drop(branch);
    let mut next = node.restored(&None, LIFETIME).await;
    assert_eq!(next.held_ids(), [[0, 1]]);
}

/// A returning key never passes on the rows its predecessor held, and a unit restored from a list
/// older than the key's present branch never takes, or ends, the rows of that branch.
#[nervix_primitives::test]
async fn rows_belong_to_one_lifetime_of_their_key() {
    let key = string_branch_key("tenant", "acme");
    let holding = |lifetime: u64| {
        let key = key.clone();
        async move {
            let node = ReordererNode::new(&[LATE]);
            let mut branch = node.appeared(&key, lifetime).await;
            branch.hand(&Row::numbered(0, &[2, 1])).await;
            branch.publish();
            node
        }
    };

    let node = holding(LIFETIME).await;
    let mut later = node.restored(&key, LIFETIME + 1).await;
    assert_eq!(later.held_ids(), [Vec::<i64>::new()]);
    assert!(later.published().value.is_none(), "the rows are withdrawn");

    for ending in Ending::ALL {
        nervix_primitives::task::consume_budget().await;
        let node = holding(LIFETIME + 1).await;
        let mut earlier = node.restored(&key, LIFETIME).await;
        assert_eq!(earlier.held_ids(), [Vec::<i64>::new()]);
        ending.end(&mut earlier).await;
        drop(earlier);
        let mut present = node.restored(&key, LIFETIME + 1).await;
        assert_eq!(present.held_ids(), [[0, 1]], "{ending:?}");
    }

    let node = holding(LIFETIME + 1).await;
    let mut created = node.appeared(&key, LIFETIME).await;
    assert_eq!(created.held_ids(), [Vec::<i64>::new()]);
    assert!(
        created.published().value.is_none(),
        "a branch created for its key replaces every other lifetime"
    );
}

/// A route takes back the rows held for its relay, in the order routes name one relay. A new route
/// starts empty, and rows only a removed route held end with it.
#[nervix_primitives::test]
async fn an_altered_reorderer_continues_the_routes_it_kept() {
    let fresh = Route {
        relay: "fresh",
        flush: HOUR,
    };
    let node = ReordererNode::new(&[AUDIT, LATE, LATE]);
    let mut branch = node.appeared(&None, LIFETIME).await;
    branch.hand(&Row::numbered(0, &[3])).await;
    branch.release(1);
    branch.hand(&Row::numbered(1, &[2])).await;
    branch.release(2);
    branch.hand(&Row::numbered(2, &[1])).await;
    assert_eq!(branch.held_ids(), [vec![0, 1, 2], vec![1, 2], vec![2]]);
    branch.publish();
    drop(branch);

    let node = node.altered(&[LATE, fresh, LATE], HOUR);
    let mut next = node.restored(&None, LIFETIME).await;
    assert_eq!(next.held_ids(), [vec![1, 2], vec![], vec![2]]);
    assert_eq!(
        node.rows_in_motion(),
        2,
        "the row only the removed route held is gone"
    );
}

/// Rows laid out for another input schema are refused, whatever identity led to them.
#[nervix_primitives::test]
async fn a_copy_of_another_layout_fails_its_branch() {
    let node = ReordererNode::new(&[LATE]);
    let mut branch = node.appeared(&None, LIFETIME).await;
    branch.hand(&Row::numbered(0, &[1])).await;
    branch.publish();
    drop(branch);

    let other = ReordererNode {
        template: ReordererNode::template(
            &[LATE],
            HOUR,
            test_schema(&[("rank", ParseAsType::I64)]),
        ),
        ..node
    };
    let Err(refused) = other
        .template
        .instantiate(
            &other.runtime,
            &other.domain,
            None,
            LIFETIME,
            crate::runtime::processor_template::BranchWasmGeneration::Recorded,
            &RetainedStateOpening::OnNodeExecutor,
        )
        .await
    else {
        panic!("the branch cannot hold rows of another schema");
    };
    assert_eq!(
        refused.downcast_ref::<HeldRowsResumeError>(),
        Some(&HeldRowsResumeError::Layout)
    );
}
