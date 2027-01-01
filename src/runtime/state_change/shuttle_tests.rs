//! What a statement says it changed, whatever else happens to the same branches meanwhile, explored
//! under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariants a change of a branch's state is held to while the branch takes
//!   records and publishes, ends, is removed by its partition or moves with its unit, and while a
//!   commit or the statement's own end cuts the change short: every row is changed at most once,
//!   the statement counts exactly the rows it changed, a newer record always stays, and no record
//!   is refused.
//! - **Depends on.** The branch task, the unit's supervisor, the relay's state task, the entity
//!   gate's drain and the pages of a change, each as the product runs it, and the model harness's
//!   Shuttle runner.
//! - **Must not know.** The text of a statement, its reply, or how its nodes reach each other.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use arch_into::ArchInto as _;
use arrow_buffer::BooleanBuffer;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::Executor;
use nervix_interconnect::{
    BranchDecisionKind, EntityDrainRequest, EntityGatePurpose, PartitionCatalogKey,
    PartitionClaimOutcome, PartitionClaimSubject, ReleasedKey,
};
use nervix_model_harness::shuttle::{check_interleavings, check_pct, check_random};
use nervix_models::{
    Assignment, AssignmentTarget, AssignmentTargetScope, BinaryOperator, CreateParametrizer,
    DataPlaneSettingOverrides, DataPlaneSettings, DomainStatus, EntityGateTargets, Expression,
    FieldScope, KeyVisit, Literal, Model, ModelKind, ModelName, ParametrizerPartitions,
    ParseAsType, PartitionEpochNumber, ResolvedParametrizerPartitions, SchemaField,
    SchemaFingerprint, StateAssignments, Timestamp,
};
use nervix_primitives::{
    sync::{oneshot, watch},
    task::{JoinHandle, consume_budget, spawn, yield_now},
    time::Instant,
};
use nervix_recovery::Discarded as _;
use nervix_roto::UdfExecutor;
use nervix_vm::VmSettings;
use nonzero_ext::nonzero;

use super::{
    branch::{BranchStateChange, ChangeEnd, ForgottenKeys, SelectedKeys, change_ticket},
    judge::tests::{binary, column, field},
    *,
};
use crate::{
    runtime::{
        BranchKey, DomainRoutingSnapshot, ProcessorBranchHandoff, ProcessorRuntimeContext,
        RelayBroadcast, RelayPartitioning, RelayRecordBatch, RelayRuntimeFanIn, RuntimeEnvironment,
        RuntimeSettings, RuntimeState, RuntimeStatePlacement, TaskStopWait, UnitCheckpointPurpose,
        WasmCompiledBranchProcessor,
        entity_gate::shuttle_tests::held_drain,
        materialized_partition_moves::{RowHolderRequest, RowHolderStep},
        materialized_state::{MaterializedRelayStateOriginator, MaterializedRelayStateRead},
        parametrizer_partition::{BranchTableView, TestBranchPartition},
        partition_holdings::ask_holder,
        processor_branch_task::{
            ProcessorBranchCommand, ProcessorBranchStopMode,
            spawn_processor_node_runtime_with_handoffs,
        },
        processor_unit_steps::deduplicator_branch_removal_tests::{
            DeduplicatorUnit, deduplicator, unique_users, user_schema, users,
        },
        processors::{
            RelayProcessorOperationTemplate, RelayProcessorOutputTemplate,
            RelayProcessorOutputsTemplate, RelayProcessorRelayTemplate,
        },
        relay_state_task::{RelayStateTask, RelayStateTaskSpec},
        scheduled_node::ScheduledNodeTask,
        state_memory,
        state_row_update::{CompiledStateRowUpdate, StateRowColumns},
        state_table_filter::{CompiledStateTableFilter, StateTableScopes},
        test_fixtures::{
            apply_test_domain_status, counting_guest::compiled_wasm_guest, domain,
            install_test_domain_execution, install_unpaced_test_domain, junction_branch_template,
            named, nonzero_capacity, publish_state_identity, scheduled_model, string_branch_key,
            test_relay_boundary_services, test_schema,
        },
    },
    runtime_ack::{AckCompletion, AckOutcome, AckSet},
    runtime_schema::{CompiledSchema, RuntimeRow, RuntimeValue, test_runtime_row},
};

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the whole execution when a model task panics, so no join observes one";
/// The user whose key the statement deletes.
const CHOSEN: i64 = 10;
/// A user the same branch remembers, whom the statement does not select.
const KEPT: i64 = 11;
/// A user whose first record reaches the branch beside the statement.
const ARRIVING: i64 = 12;
/// The value of the records the statement changes.
const WRONG: i64 = 1;
/// The value of the records it leaves alone.
const RIGHT: i64 = 2;
/// The value of a record that arrives beside a statement and is newer than every other one.
const NEWER: i64 = 3;
/// What an update adds to the value of each record it corrects.
const CORRECTION: i64 = 10;
/// How often a check looks whether a statement that must wait began anything.
const LOOKS: usize = 4;
/// Ten years. Shuttle ends every wait of less than a year at once, so a unit whose maintenance fell
/// due any sooner would do nothing but maintenance.
const NEVER: Duration = Duration::from_secs(10 * 365 * 86_400);

/// The runtime of a check. None of its periodic work falls due.
fn runtime() -> Runtime {
    let mut settings = RuntimeSettings::resolve(Some(NEVER), None)
        .assured("a snapshot interval of ten years is a positive duration");
    settings.data_plane = DataPlaneSettings::resolve(DataPlaneSettingOverrides {
        branch_expiration_scan: Some(NEVER),
        ..Default::default()
    })
    .assured("a scan every ten years is a positive duration");
    Runtime::with_environment(RuntimeEnvironment::transient(Executor::default()), settings)
        .verified("a runtime without a state store opens nothing that can fail")
}

/// A deadline no check reaches, so only its release ends a hold.
fn no_deadline() -> Instant {
    Instant::now()
        .checked_add(NEVER)
        .assured("the monotonic clock represents ten years past the check's start")
}

/// Explores a check that runs a whole unit: 1,000 random schedules and 1,000 PCT schedules of depth
/// three.
fn explore_unit(check: impl Fn() + Send + Sync + Clone + 'static) {
    check_random(check.clone(), 1_000);
    check_pct(check, 1_000, 3);
}

fn acme() -> Option<BranchKey> {
    string_branch_key("tenant", "acme")
}

fn beta() -> Option<BranchKey> {
    string_branch_key("tenant", "beta")
}

/// The rows whose integer column `name` is `value`.
fn rows_where(name: &str, value: i64) -> SelectedRows {
    let condition = binary(
        BinaryOperator::Equal,
        column(FieldScope::State, name),
        Expression::Literal(Literal::I64(value)),
    );
    let filter = CompiledStateTableFilter::compile(
        &condition,
        StateTableScopes {
            parametrized: true,
            branch: &[field("tenant", ParseAsType::String)],
            state: &[field(name, ParseAsType::I64)],
            key: None,
        },
        None,
    )
    .assured("the check's condition compares a declared column with a literal of its type");
    SelectedRows::Where {
        condition: UnitCondition {
            filter,
            partition: 0,
            now: Timestamp::from_unix_nanos(1),
        },
        seek: Box::new(crate::runtime::state_table_read::StateTableSeek {
            fixed: Vec::new(),
            lower: std::ops::Bound::Unbounded,
            upper: std::ops::Bound::Unbounded,
        }),
    }
}

/// Changes `rows` in the first page of the branches of `unit` that follow `after`, once the owner of
/// the unit's branch table confirmed it, as the run of a statement does.
async fn change_page(
    unit: &StateChangeUnit,
    rows: &SelectedRows,
    after: Option<nervix_models::BranchKeyPosition>,
    stop: &CancellationToken,
) -> ChangedPage {
    let range = KeyRange {
        after,
        through: None,
    };
    let visits = Arc::new(RangeVisits::of(&[]));
    let mut confirmed = None;
    loop {
        consume_budget().await;
        let mut page = unit
            .change_placed_page(rows, &range, &visits, confirmed.as_ref(), stop)
            .await;
        if page.next != NextPage::Unconfirmed {
            return page;
        }
        page.next = match unit.confirm_branch_tables(stop).await {
            TablesConfirmation::Confirmed(tables) => {
                confirmed = Some(tables);
                continue;
            }
            TablesConfirmation::Stopped => NextPage::Stopped,
            TablesConfirmation::UnitEnded => NextPage::UnitEnded { after: range.after },
        };
        return page;
    }
}

/// Changes `rows` in a page of `unit` on a task of its own, as the run of a statement does.
fn spawn_page(
    unit: StateChangeUnit,
    rows: SelectedRows,
    stop: &CancellationToken,
) -> JoinHandle<ChangedPage> {
    let stop = stop.clone();
    spawn(async move { change_page(&unit, &rows, None, &stop).await })
}

// The agreement between a statement and the task that owns the state.

/// What the owner of the state does with a change it was handed.
#[derive(Debug, Clone, Copy)]
enum OwnerTurn {
    Applies,
    /// The owner's task ends before the change's turn comes.
    EndsBefore,
    /// The owner's task ends while it applies the change.
    EndsDuring,
}

/// How far the owner came with the change.
#[derive(Debug, PartialEq, Eq)]
enum OwnerCame {
    Nowhere,
    IntoTheChange,
    ThroughTheChange,
}

fn a_statement_and_the_owner_of_the_state_agree(turn: OwnerTurn) {
    const ROWS: u64 = 3;
    shuttle::future::block_on(async move {
        let (ticket, change) = change_ticket::<u64>();
        let stop = CancellationToken::new();
        let owner = spawn(async move {
            yield_now().await;
            if let OwnerTurn::EndsBefore = turn {
                drop(ticket);
                return OwnerCame::Nowhere;
            }
            let Some(begun) = ticket.begin() else {
                return OwnerCame::Nowhere;
            };
            yield_now().await;
            if let OwnerTurn::EndsDuring = turn {
                drop(begun);
                return OwnerCame::IntoTheChange;
            }
            begun.finish(ROWS);
            OwnerCame::ThroughTheChange
        });
        let calling_off = spawn({
            let stop = stop.clone();
            async move { stop.cancel() }
        });

        let end = change.end(&stop).await;
        let came = owner.await.assured(MODEL_TASK_JOINS);
        calling_off.await.assured(MODEL_TASK_JOINS);

        let expected = match &end {
            ChangeEnd::Applied(rows) => {
                assert_eq!(*rows, ROWS);
                OwnerCame::ThroughTheChange
            }
            ChangeEnd::Withdrawn | ChangeEnd::NotBegun => OwnerCame::Nowhere,
            ChangeEnd::Interrupted => OwnerCame::IntoTheChange,
        };
        assert_eq!(
            came, expected,
            "the statement holds the change for {end:?}, and its owner knows better"
        );
    });
}

/// A statement can be called off while the owner of the state takes its change up, and the owner
/// can end at any moment. Whatever comes first, both sides agree on what became of the change: the
/// statement never counts rows that stayed, and never forgets rows that went.
#[test]
fn shuttle_a_statement_and_the_owner_of_the_state_agree_on_every_change() {
    for turn in [
        OwnerTurn::Applies,
        OwnerTurn::EndsBefore,
        OwnerTurn::EndsDuring,
    ] {
        check_interleavings(move || a_statement_and_the_owner_of_the_state_agree(turn));
    }
}

// One branch task.

/// A statement at one branch of the test deduplicator, which asks the branch's task directly for
/// what a page asks it.
struct BranchStatement {
    runtime: Runtime,
    commands: mpsc::Sender<ProcessorBranchCommand>,
    counters: Arc<NodeQuiesceCounters>,
}

impl BranchStatement {
    fn at(unit: &DeduplicatorUnit, key: &Option<BranchKey>) -> Self {
        let slot = unit.instances.get(key).assured("the branch runs");
        let task = slot.live().assured("the branch runs");
        let runtime = unit.runtime();
        Self {
            commands: task.commands.clone(),
            counters: runtime.unit_quiesce_counters(
                &unit.context.domain,
                NodeUnitRef::new(
                    NodeRef::new(ModelKind::Deduplicator, deduplicator()),
                    Unit::SINGLE,
                ),
            ),
            runtime: runtime.clone(),
        }
    }

    fn work(&self) -> Arc<NodeQuiesceWorkGuard> {
        Arc::new(NodeQuiesceWorkGuard::begin(self.counters.clone()))
    }

    async fn ask(&self, change: BranchStateChange) {
        self.commands
            .send(ProcessorBranchCommand::ChangeState(Box::new(change)))
            .await
            .discarded("a branch that ended drops the change, which the statement's side sees");
    }

    /// Has the branch forget the key of `user`, or nothing when the branch ended before it said
    /// what it remembers.
    async fn forget(&self, user: i64) -> Option<ChangeEnd<u64>> {
        let (response, captured) = oneshot::channel();
        self.ask(BranchStateChange::CaptureKeys {
            work: self.work(),
            response,
        })
        .await;
        let captured = captured.await.ok()?;
        let selected = users(&captured.value)
            .into_iter()
            .map(|remembered| remembered == user)
            .collect::<BooleanBuffer>();
        let bytes = selected.values().len().arch_into();
        let held = state_memory::line(self.runtime.executor()).hold(bytes);
        let keys = SelectedKeys::of(captured, selected, Arc::new(held))
            .assured("the branch remembers the user the statement looks for");
        let (ticket, change) = change_ticket();
        self.ask(BranchStateChange::ForgetKeys {
            work: self.work(),
            keys: ForgottenKeys::Selected(keys),
            ticket,
        })
        .await;
        Some(change.end(&CancellationToken::new()).await)
    }
}

/// The users the branch of `key` remembers, as it publishes them now.
async fn remembered(unit: &DeduplicatorUnit, key: &Option<BranchKey>) -> Vec<i64> {
    unit.checkpoint(key).await;
    let state = unit.held(key).assured("a running branch holds its state");
    users(&state.generations.load().value)
}

/// A record reaches the branch and the branch publishes while a statement deletes another record's
/// key. The branch takes the record, forgets exactly the chosen key, once, and takes the chosen
/// record's next copy as a first one.
#[test]
fn shuttle_a_branch_forgets_the_chosen_key_and_none_that_arrives_beside_the_change() {
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let mut unit = DeduplicatorUnit::new(Runtime::default());
            let acme = acme();
            unit.take(&acme, CHOSEN).await;
            unit.take(&acme, KEPT).await;
            let statement = BranchStatement::at(&unit, &acme);
            let changing = spawn(async move { statement.forget(CHOSEN).await });

            let arriving = unit.record(&acme, ARRIVING);
            assert!(
                unit.dispatch(arriving.input).await.is_none(),
                "a change holds no input back from its branch"
            );
            unit.checkpoint(&acme).await;
            assert_eq!(arriving.answer.wait().await, AckOutcome::Ack);
            assert_eq!(
                changing.await.assured(MODEL_TASK_JOINS),
                Some(ChangeEnd::Applied(1)),
                "the branch remembered the chosen user once"
            );
            assert_eq!(remembered(&unit, &acme).await, [KEPT, ARRIVING]);

            unit.take(&acme, CHOSEN).await;
            assert_eq!(
                remembered(&unit, &acme).await,
                [KEPT, ARRIVING, CHOSEN],
                "the chosen user's next copy passes as a first one"
            );
            unit.stop(&acme, ProcessorBranchStopMode::Detach).await;
        });
    });
}

/// How a branch ends while a statement changes it.
#[derive(Debug, Clone, Copy)]
enum BranchEnds {
    /// Its domain or its node stops.
    Stopped,
    /// Its unit hands it to the unit's next task.
    HandedOver,
    /// Its partition removes it.
    Removed,
}

fn a_change_meets_the_end_of_its_branch(ends: BranchEnds) {
    shuttle::future::block_on(async move {
        let mut unit = DeduplicatorUnit::new(Runtime::default());
        let acme = acme();
        unit.take(&acme, CHOSEN).await;
        unit.take(&acme, KEPT).await;
        let state = unit.held(&acme).assured("a running branch holds its state");
        let statement = BranchStatement::at(&unit, &acme);
        let changing = spawn(async move { statement.forget(CHOSEN).await });

        match ends {
            BranchEnds::Stopped => unit.stop(&acme, ProcessorBranchStopMode::Detach).await,
            BranchEnds::HandedOver => {
                let (response, handed_over) = oneshot::channel();
                unit.stop(&acme, ProcessorBranchStopMode::Handoff(response))
                    .await;
                drop(
                    handed_over
                        .await
                        .assured("a branch that moves hands its lifetime over"),
                );
            }
            BranchEnds::Removed => {
                unit.begin_removal(&acme);
                unit.finish_removal().await;
            }
        }

        let change = changing.await.assured(MODEL_TASK_JOINS);
        let went = match change {
            Some(ChangeEnd::Applied(rows)) => {
                assert_eq!(rows, 1, "the branch remembered the chosen user once");
                true
            }
            None | Some(ChangeEnd::NotBegun) => false,
            Some(end @ (ChangeEnd::Withdrawn | ChangeEnd::Interrupted)) => {
                panic!("a branch that ends by itself finishes a change it began, not {end:?}")
            }
        };
        match ends {
            BranchEnds::Stopped | BranchEnds::HandedOver => {
                let left = users(&state.generations.load().value);
                let expected: &[i64] = if went { &[KEPT] } else { &[CHOSEN, KEPT] };
                assert_eq!(
                    left, expected,
                    "what the branch leaves behind is what the statement says it left"
                );
            }
            BranchEnds::Removed => assert!(
                unit.held(&acme).is_none(),
                "the node keeps a removed branch's keys in memory"
            ),
        }
    });
}

/// A branch can end at any moment of a change: with its node, with its unit's move, or because its
/// partition removed it. The branch then either finished the change before it published its last
/// state, or left everything as it was, and the statement knows which.
#[test]
fn shuttle_a_change_that_meets_the_end_of_its_branch_is_applied_before_it_or_not_at_all() {
    for ends in [
        BranchEnds::Stopped,
        BranchEnds::HandedOver,
        BranchEnds::Removed,
    ] {
        check_interleavings(move || a_change_meets_the_end_of_its_branch(ends));
    }
}

// A whole unit of a deduplicator.

/// A node that runs the one unit of the test deduplicator, whose branches a partition of the same
/// node decides.
struct DeduplicatorNode {
    runtime: Runtime,
    domain: DomainName,
    partition: TestBranchPartition,
}

/// The unit's running task with the relay it reads.
struct RunningUnit {
    orders: RelayBroadcast<RelayRecordBatch>,
    shutdown: watch::Sender<bool>,
    task: ScheduledNodeTask,
}

impl DeduplicatorNode {
    /// A node whose partition holds the branches of acme and beta.
    async fn new() -> Self {
        let runtime = runtime();
        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        publish_state_identity(&runtime, &domain, ModelKind::Deduplicator, deduplicator());
        install_test_domain_execution(
            &runtime,
            &domain,
            vec![scheduled_model(Model::Parametrizer(CreateParametrizer {
                labels: Default::default(),
                name: by_tenant(),
                schema: named("tenant_key"),
                ttl: "1h".to_string(),
                partitions: ParametrizerPartitions::ONE,
                max_branches: nonzero!(64_u64),
            }))],
            DomainRoutingSnapshot::default(),
        );
        let partition = runtime.install_test_owned_branch_partition(
            &domain,
            &by_tenant(),
            Unit::SINGLE,
            named("node-1"),
        );
        let node = Self {
            runtime,
            domain,
            partition,
        };
        for key in [acme(), beta()] {
            let key = key.assured("a tenant forms a branch key");
            node.partition
                .place(&key, Timestamp::from_unix_nanos(1))
                .await;
        }
        node
    }

    fn unit_ref() -> NodeUnitRef {
        NodeUnitRef::new(
            NodeRef::new(ModelKind::Deduplicator, deduplicator()),
            Unit::SINGLE,
        )
    }

    fn counters(&self) -> Arc<NodeQuiesceCounters> {
        self.runtime
            .unit_quiesce_counters(&self.domain, Self::unit_ref())
    }

    /// Starts the unit, which follows this node's partition, goes on with the branches of
    /// `handoffs`, and runs each branch the partition holds.
    fn start(&self, handoffs: Vec<ProcessorBranchHandoff>) -> RunningUnit {
        let mut template = unique_users();
        template.parametrizer = Some(by_tenant());
        let orders = RelayBroadcast::with_capacity(nonzero_capacity(2));
        let input = RelayRuntimeFanIn::new(orders.new_receiver());
        let (shutdown, _) = watch::channel(false);
        let task = spawn_processor_node_runtime_with_handoffs(
            ProcessorRuntimeContext::new(self.runtime.clone(), self.domain.clone()),
            &shutdown,
            template,
            vec![(named("orders"), input)],
            handoffs,
            NEVER,
        );
        RunningUnit {
            orders,
            shutdown,
            task,
        }
    }

    /// The unit's task as a statement addresses it.
    fn changed_unit(&self, running: &RunningUnit) -> StateChangeUnit {
        let unit = Self::unit_ref();
        let entity = DomainNodeUnitRef::new(unit.node.in_domain(&self.domain), unit.unit);
        let key = SchemaField::arrow_schema(&[field("user_id", ParseAsType::I64)]);
        StateChangeUnit {
            runtime: self.runtime.clone(),
            unit: entity.clone(),
            parametrizer: Some(by_tenant()),
            transition: None,
            order: Some(BranchKeyOrder::of(&[field("tenant", ParseAsType::String)])),
            owner: StateOwner::Deduplicator {
                reads: running.task.reads.clone(),
                restore: running.task.restore.clone(),
                key: key.fields().to_vec(),
            },
            freeze: OwnershipHandoffFreezeWatch::for_unit(&self.runtime, entity),
            counters: self.counters(),
            turn: running.task.change_turn.clone(),
        }
    }

    /// Has the partition remove the branch of `key`, as its owner does when the branch expires or
    /// makes room for another one.
    fn remove(&self, key: Option<BranchKey>) {
        let key = key.assured("a tenant forms a branch key");
        let lifetime = self.lifetime(&key);
        let version = self
            .partition_table()
            .version
            .checked_add(1)
            .assured("a check publishes a handful of versions");
        self.partition
            .publish(version, [(key, lifetime, BranchDecisionKind::Remove)]);
    }

    fn partition_table(&self) -> StdArc<BranchTableView> {
        self.runtime
            .branch_partition_view_for_unit(&self.domain, &by_tenant(), Unit::SINGLE)
            .assured("this node owns the partition")
    }

    /// The lifetime the partition gave the branch of `key`.
    fn lifetime(&self, key: &BranchKey) -> u64 {
        self.partition_table()
            .entry(key)
            .assured("the partition holds the branch")
            .incarnation
    }

    /// What the branch of `key` published last: the revision, and the users it remembers.
    fn published(&self, key: &Option<BranchKey>) -> Published {
        let placement = self
            .runtime
            .run_state_placement_for_unit(
                &self.domain,
                crate::runtime::RuntimeStateKind::Deduplicator,
                ModelKind::Deduplicator,
                deduplicator(),
                Unit::SINGLE,
                key.clone(),
            )
            .assured("the check publishes the deduplicator's state identity");
        let Some(state) = self
            .runtime
            .inner
            .replicated_deduplicator_states
            .get(&placement)
        else {
            return Published::Nothing;
        };
        let generation = state.generations.load();
        Published::Keys {
            revision: generation.revision,
            users: users(&generation.value),
        }
    }

    /// Holds the unit with a gate for `purpose`, as the coordinator of a planned move or of a
    /// commit does, and returns the question that names the hold.
    fn hold(&self, purpose: EntityGatePurpose, deadline: Instant) -> EntityDrainRequest {
        let targets = EntityGateTargets::Units(vec![Self::unit_ref()]);
        held_drain(&self.runtime, &self.domain, targets, purpose, deadline)
    }

    /// Waits until the unit holds no work the holder of `hold` waits for.
    async fn drain(&self, hold: &EntityDrainRequest) {
        let held = self
            .runtime
            .entity_drain(hold)
            .assured("the question names the hold it came from");
        let drained = self
            .runtime
            .drain_held_entity_gate(held, |_, _, _| Ok(()), |_| {})
            .await
            .assured("nothing ends the hold while its holder waits");
        assert!(drained.is_drained());
    }

    async fn release(&self, hold: &EntityDrainRequest) {
        self.runtime
            .release_entity_gate_operation(&hold.operation, &self.domain)
            .await
            .assured("the holder releases its own hold");
    }

    /// Waits until the unit holds no work.
    async fn holds_no_work(&self) {
        let counters = self.counters();
        while counters.outstanding_work() > 0 {
            consume_budget().await;
            yield_now().await;
        }
    }

    /// Checks what `page` says of a unit that has ended since: no branch failed, and the statement
    /// counts exactly the keys the unit's next task does not find.
    fn must_have_ended_truthfully(&self, page: &ChangedPage) {
        assert!(
            matches!(page.next, NextPage::Finished | NextPage::UnitEnded { .. }),
            "{page:?}"
        );
        assert!(page.failed.is_empty(), "{page:?}");
        let left = [acme(), beta()]
            .into_iter()
            .filter(|key| self.published(key).remembers(CHOSEN))
            .count();
        let left: u64 = left.arch_into();
        assert_eq!(page.counts.rows_changed + left, 2, "{page:?}");
        if page.next == NextPage::Finished {
            assert_eq!(left, 0, "{page:?}");
        }
    }
}

/// What this node holds of a branch's publications.
#[derive(Debug, PartialEq, Eq)]
enum Published {
    Nothing,
    Keys { revision: u64, users: Vec<i64> },
}

impl Published {
    fn remembers(&self, user: i64) -> bool {
        match self {
            Self::Nothing => false,
            Self::Keys { users, .. } => users.contains(&user),
        }
    }
}

fn by_tenant() -> ParametrizerName {
    named("by_tenant")
}

impl RunningUnit {
    /// Hands the unit one record of `user` in the branch of `key`, and returns the completion of
    /// its acknowledgement.
    async fn offer(&self, key: Option<BranchKey>, user: i64) -> AckCompletion {
        let (acks, answer) = AckSet::root();
        let row = test_runtime_row([("user_id".to_string(), RuntimeValue::I64(user))]);
        let batch = RelayRecordBatch::single(user_schema(), key, row, acks)
            .assured("one test row forms a relay batch");
        self.orders
            .broadcast(batch)
            .await
            .assured("the unit reads its relay while the check runs");
        answer
    }

    /// Hands the unit one record of `user` in the branch of `key` and waits until it is taken.
    async fn take(&self, key: Option<BranchKey>, user: i64) {
        let answer = self.offer(key, user).await;
        assert_eq!(answer.wait().await, AckOutcome::Ack);
    }

    /// Stops the unit, whose branches publish what they still hold.
    async fn end(self) {
        let Self { shutdown, task, .. } = self;
        shutdown.send_replace(true);
        task.task.await.assured(MODEL_TASK_JOINS);
    }
}

fn a_statement_is_called_off_beside_another_one() {
    shuttle::future::block_on(async {
        let node = DeduplicatorNode::new().await;
        let unit = node.start(Vec::new());
        unit.take(acme(), CHOSEN).await;
        unit.take(beta(), CHOSEN).await;

        let stop = CancellationToken::new();
        let first = spawn_page(node.changed_unit(&unit), SelectedRows::Every, &stop);
        let second = spawn_page(
            node.changed_unit(&unit),
            rows_where("user_id", CHOSEN),
            &CancellationToken::new(),
        );
        let arriving = unit.offer(beta(), ARRIVING).await;
        let calling_off = spawn(async move { stop.cancel() });
        let first = first.await.assured(MODEL_TASK_JOINS);
        let second = second.await.assured(MODEL_TASK_JOINS);
        calling_off.await.assured(MODEL_TASK_JOINS);
        assert_eq!(arriving.wait().await, AckOutcome::Ack);
        unit.end().await;

        assert!(
            matches!(first.next, NextPage::Stopped | NextPage::Finished),
            "{first:?}"
        );
        assert_eq!(second.next, NextPage::Finished);
        assert!(first.failed.is_empty() && second.failed.is_empty());
        if first.next == NextPage::Finished {
            assert_eq!(first.counts.branches_examined, 2);
        }
        assert_eq!(second.counts.branches_examined, 2);
        for key in [acme(), beta()] {
            assert!(!node.published(&key).remembers(CHOSEN));
        }
        let arrived_and_stayed = u64::from(node.published(&beta()).remembers(ARRIVING));
        assert_eq!(
            first.counts.rows_changed + second.counts.rows_changed + arrived_and_stayed,
            3,
            "{first:?} and {second:?} count each key that went, and each once"
        );
    });
}

/// One statement deletes every key and another one the same key of each branch, while a record
/// arrives, and the first one is called off at some moment. It reports exactly the keys that went
/// by then, the other one finds exactly the rest of its own, the arriving key goes with the first
/// one or stays, and neither statement holds the other up or the record back.
#[test]
fn shuttle_a_statement_called_off_half_way_leaves_exactly_the_rest_to_the_next_one() {
    explore_unit(a_statement_is_called_off_beside_another_one);
}

fn a_statement_beside_the_removal_of_a_branch() {
    shuttle::future::block_on(async {
        let node = DeduplicatorNode::new().await;
        let unit = node.start(Vec::new());
        unit.take(acme(), CHOSEN).await;
        unit.take(beta(), CHOSEN).await;
        unit.take(beta(), KEPT).await;

        let statement = spawn_page(
            node.changed_unit(&unit),
            rows_where("user_id", CHOSEN),
            &CancellationToken::new(),
        );
        node.remove(acme());
        let page = statement.await.assured(MODEL_TASK_JOINS);
        while node.published(&acme()) != Published::Nothing {
            consume_budget().await;
            yield_now().await;
        }
        unit.end().await;

        assert_eq!(page.next, NextPage::Finished);
        assert!(
            page.failed.is_empty(),
            "a branch its partition removed is no failure: {page:?}"
        );
        assert!(
            (1..=2).contains(&page.counts.rows_changed),
            "beta's chosen key goes whatever became of acme: {page:?}"
        );
        let Published::Keys { users, .. } = node.published(&beta()) else {
            panic!("beta's branch published what it held when it ended");
        };
        assert_eq!(users, [KEPT]);
    });
}

/// The partition removes one of the two branches while a statement changes both. The statement
/// neither fails for the branch that left nor waits for it, and the other branch loses exactly the
/// chosen key.
#[test]
fn shuttle_a_branch_its_partition_removes_during_a_statement_is_changed_or_absent() {
    explore_unit(a_statement_beside_the_removal_of_a_branch);
}

fn a_statement_beside_a_planned_move(deadline: Instant) {
    shuttle::future::block_on(async move {
        let node = DeduplicatorNode::new().await;
        let unit = node.start(Vec::new());
        unit.take(acme(), CHOSEN).await;
        unit.take(beta(), CHOSEN).await;
        let stop = CancellationToken::new();
        let statement = spawn_page(
            node.changed_unit(&unit),
            rows_where("user_id", CHOSEN),
            &stop,
        );

        let hold = node.hold(EntityGatePurpose::OwnershipHandoff, deadline);
        node.drain(&hold).await;
        // The move captures the unit's state for its next owner, and ends the unit's task.
        ScheduledNodeTask::checkpoint_via(
            &unit.task.commands,
            UnitCheckpointPurpose::OwnershipHandoff {
                coordination: hold.operation.clone(),
            },
        )
        .await
        .assured("the frozen unit answers the move's checkpoint");
        let captured = [acme(), beta()].map(|key| node.published(&key));
        let handoffs = unit
            .task
            .handoff()
            .await
            .assured("the unit hands its branches over");
        assert_eq!(
            [acme(), beta()].map(|key| node.published(&key)),
            captured,
            "a unit publishes nothing after its state was captured for its next owner"
        );
        let successor = node.start(handoffs);
        node.release(&hold).await;

        let page = statement.await.assured(MODEL_TASK_JOINS);
        assert!(page.failed.is_empty(), "{page:?}");
        let mut counts = page.counts;
        match page.next {
            NextPage::Finished => {}
            NextPage::UnitEnded { after } => {
                let rest = change_page(
                    &node.changed_unit(&successor),
                    &rows_where("user_id", CHOSEN),
                    after,
                    &stop,
                )
                .await;
                assert_eq!(rest.next, NextPage::Finished);
                assert!(rest.failed.is_empty(), "{rest:?}");
                counts.add(rest.counts);
            }
            next @ (NextPage::Unconfirmed | NextPage::After(_) | NextPage::Stopped) => {
                panic!("a page of two branches nobody called off ends with {next:?}")
            }
        }
        successor.end().await;

        assert_eq!(counts.rows_changed, 2, "each branch loses its key once");
        assert_eq!(counts.branches_examined, 2, "each branch counts once");
        for key in [acme(), beta()] {
            assert!(!node.published(&key).remembers(CHOSEN));
        }
    });
}

/// The unit moves while a statement deletes one key from each of its two branches. The move waits
/// for the step the statement is at, finds the state still from its freeze on, and the statement
/// goes on at the unit's next owner behind the branches it had finished: each branch is changed
/// once.
#[test]
fn shuttle_a_statement_beside_a_planned_move_changes_each_branch_once() {
    let deadline = no_deadline();
    explore_unit(move || a_statement_beside_a_planned_move(deadline));
}

fn a_statement_beside_a_commit(deadline: Instant) {
    shuttle::future::block_on(async move {
        let node = DeduplicatorNode::new().await;
        let unit = node.start(Vec::new());
        unit.take(acme(), CHOSEN).await;
        unit.take(beta(), CHOSEN).await;
        node.holds_no_work().await;
        let counters = node.counters();
        let in_hand = NodeQuiesceWorkGuard::begin(counters.clone());
        let hold = node.hold(EntityGatePurpose::ModelAlteration, deadline);
        let node = Arc::new(node);
        let draining = spawn({
            let node = node.clone();
            let hold = hold.clone();
            async move { node.drain(&hold).await }
        });
        while !counters.is_drain_observed() {
            consume_budget().await;
            yield_now().await;
        }

        let statement = spawn_page(
            node.changed_unit(&unit),
            rows_where("user_id", CHOSEN),
            &CancellationToken::new(),
        );
        for _ in 0..LOOKS {
            yield_now().await;
            assert_eq!(
                counters.admitted_work(),
                1,
                "the statement begins nothing while the commit waits for the unit"
            );
        }
        drop(in_hand);
        draining.await.assured(MODEL_TASK_JOINS);
        // The commit replaces the unit's task, which ends the statement's part in it.
        drop(
            unit.task
                .handoff()
                .await
                .assured("the unit hands its branches over"),
        );
        let page = statement.await.assured(MODEL_TASK_JOINS);
        node.release(&hold).await;

        node.must_have_ended_truthfully(&page);
        assert_eq!(counters.outstanding_work(), 0);
    });
}

/// A commit that changes the deduplicator waits for the work its unit has in hand, and a statement
/// with branches still to change adds nothing to that work: the commit goes first however much the
/// statement has left. It then ends the unit's task, and the statement reports exactly the keys
/// that went before.
#[test]
fn shuttle_a_commit_waits_for_no_further_step_of_a_statement_and_ends_it_truthfully() {
    let deadline = no_deadline();
    explore_unit(move || a_statement_beside_a_commit(deadline));
}

fn a_statement_beside_a_pause_of_its_domain() {
    shuttle::future::block_on(async {
        let node = DeduplicatorNode::new().await;
        let unit = node.start(Vec::new());
        unit.take(acme(), CHOSEN).await;
        unit.take(beta(), CHOSEN).await;
        let statement = spawn_page(
            node.changed_unit(&unit),
            rows_where("user_id", CHOSEN),
            &CancellationToken::new(),
        );

        apply_test_domain_status(&node.runtime, &node.domain, DomainStatus::Paused, 2);
        // A pause, a stop and a backup go on once the node holds no work after it learned of them.
        node.holds_no_work().await;
        let at_rest = [acme(), beta()].map(|key| node.published(&key));
        for _ in 0..LOOKS {
            yield_now().await;
            assert_eq!(
                [acme(), beta()].map(|key| node.published(&key)),
                at_rest,
                "the statement changes nothing in a domain that came to rest"
            );
        }
        apply_test_domain_status(&node.runtime, &node.domain, DomainStatus::Running, 3);

        let page = statement.await.assured(MODEL_TASK_JOINS);
        unit.end().await;
        assert_eq!(page.next, NextPage::Finished);
        assert!(page.failed.is_empty(), "{page:?}");
        assert_eq!(page.counts.branches_examined, 2, "{page:?}");
        assert_eq!(page.counts.rows_changed, 2, "{page:?}");
        for key in [acme(), beta()] {
            assert!(!node.published(&key).remembers(CHOSEN));
        }
    });
}

/// The domain is brought to rest, for a graph change, a backup or a stop, while a statement deletes
/// one key from each of two branches. Whoever waits for the domain sees the statement finish the
/// step it is at and begin no other, so what it reads of the state then stays as it is. The
/// statement goes on by itself once the domain runs again, and changes each branch once.
#[test]
fn shuttle_a_statement_waits_while_its_domain_rests_and_goes_on_after_it() {
    explore_unit(a_statement_beside_a_pause_of_its_domain);
}

fn a_statement_beside_a_stop_of_its_domain() {
    shuttle::future::block_on(async {
        let node = DeduplicatorNode::new().await;
        let unit = node.start(Vec::new());
        unit.take(acme(), CHOSEN).await;
        unit.take(beta(), CHOSEN).await;
        let statement = spawn_page(
            node.changed_unit(&unit),
            rows_where("user_id", CHOSEN),
            &CancellationToken::new(),
        );

        apply_test_domain_status(&node.runtime, &node.domain, DomainStatus::Stopping, 2);
        node.holds_no_work().await;
        // The stop ends the domain's clock first, and the unit with it.
        apply_test_domain_status(&node.runtime, &node.domain, DomainStatus::Stopped, 3);
        unit.end().await;

        let page = statement.await.assured(MODEL_TASK_JOINS);
        node.must_have_ended_truthfully(&page);
    });
}

/// The domain stops while a statement deletes one key from each of two branches, so the unit and
/// its branches lose their clock and end. Whatever the statement had asked of the unit by then, it
/// takes no branch it did not reach for a failed or an empty one: it learns that the unit ended,
/// and has counted exactly the keys that went.
#[test]
fn shuttle_a_statement_whose_domain_stops_reports_no_branch_it_did_not_reach() {
    explore_unit(a_statement_beside_a_stop_of_its_domain);
}

// One unit of a materialized relay.

/// What a statement does to the records of the relay.
#[derive(Debug, Clone, Copy)]
enum RecordStatement {
    /// `DELETE`.
    Drops,
    /// `UPDATE ... SET value = state.value + CORRECTION`.
    Corrects,
}

impl RecordStatement {
    fn change(self) -> RecordChange {
        match self {
            Self::Drops => RecordChange::Drop,
            Self::Corrects => {
                let assignments = StateAssignments::new(
                    Assignment {
                        target: AssignmentTarget {
                            scope: AssignmentTargetScope::Bare,
                            field: named("value"),
                        },
                        value: binary(
                            BinaryOperator::Add,
                            column(FieldScope::State, "value"),
                            Expression::Literal(Literal::I64(CORRECTION)),
                        ),
                    },
                    Vec::new(),
                );
                let assignments = CompiledStateRowUpdate::compile(
                    &assignments,
                    StateRowColumns {
                        branch: Some(&[field("tenant", ParseAsType::String)]),
                        own: &[field("value", ParseAsType::I64)],
                        derived: &[],
                    },
                    &UdfExecutor::default(),
                    VmSettings::default(),
                )
                .assured("the check's list adds a literal to a declared column of its type");
                RecordChange::Update(Arc::new(RecordUpdate {
                    assignments,
                    now: Timestamp::from_unix_nanos(1),
                }))
            }
        }
    }

    /// What becomes of a record of `value` the statement changes.
    fn changed(self, value: i64) -> Option<i64> {
        match self {
            Self::Drops => None,
            Self::Corrects => Some(value + CORRECTION),
        }
    }
}

/// A node that keeps the records of one unit of the materialized relay `profiles`, whose branches a
/// partition decides.
struct RelayNode {
    runtime: Runtime,
    domain: DomainName,
    unit: Unit,
    /// The unit's part in a change of the partition count, while it has one.
    transition: Option<UnitPartitionTransition>,
    partition: TestBranchPartition,
    profiles: RelayBroadcast<RelayRecordBatch>,
    records: MaterializedRelayStateRead,
    task: RelayStateTask,
}

fn profiles() -> NodeRef {
    NodeRef::new(ModelKind::Relay, named::<ModelName>("profiles"))
}

fn relay_schema() -> Arc<CompiledSchema> {
    test_schema(&[("value", ParseAsType::I64)])
}

/// One record of the relay, taken in as many nanoseconds after the epoch as its value says.
fn profile(value: i64) -> RuntimeRow {
    test_runtime_row([("value".to_string(), RuntimeValue::I64(value))])
        .with_ingested_at_watermarks(Timestamp::from_unix_nanos(value))
}

/// The records `unit` keeps, none so far, for the state task that keeps them to take over.
fn kept_records(
    runtime: &Runtime,
    domain: &DomainName,
    unit: Unit,
) -> MaterializedRelayStateOriginator {
    let NodeRef { kind, identifier } = profiles();
    runtime
        .replicated_materialized_stream_state(
            RuntimeStatePlacement {
                checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
                domain: domain.clone(),
                state: RuntimeState::MaterializedRelay {
                    schema: SchemaFingerprint::from_digest([7; 32]),
                },
                kind,
                identifier,
                unit,
                branch_key: None,
            },
            relay_schema().arrow_schema(),
            None,
            Vec::new(),
            None,
        )
        .originator
        .take()
        .assured("the unit is the only one that updates its records")
}

impl RelayNode {
    /// A node whose partition holds the branches of acme and beta, with no record in either.
    fn start() -> Self {
        let runtime = runtime();
        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        let state = kept_records(&runtime, &domain, Unit::SINGLE);
        Self::keep(runtime, domain, state, Unit::SINGLE, None, [acme(), beta()])
    }

    /// A node that runs a unit which the change from eight partitions to four retires. Beta's
    /// branch belongs to unit 1 from now on, and this unit keeps the record it has of it until unit
    /// 1 claims it. A retired unit claims nothing itself.
    async fn start_retiring() -> Self {
        let runtime = runtime();
        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        let unit = Unit::partition(5);
        let mut state = kept_records(&runtime, &domain, unit);
        runtime
            .apply_materialized_stream_records(&mut state, &beta(), [profile(WRONG)])
            .await
            .assured("the unit keeps the record beta's branch took in before the change");
        let partitions =
            |count| RelayPartitioning::of_partitions(ResolvedParametrizerPartitions::Direct(count));
        let transition = UnitPartitionTransition {
            parametrizer: by_tenant(),
            epoch: PartitionEpochNumber::FIRST.next(),
            current: partitions(nonzero!(4_u16)),
            previous: partitions(nonzero!(8_u16)),
            holding: Default::default(),
            unit,
        };
        Self::keep(runtime, domain, state, unit, Some(transition), [beta()])
    }

    /// Starts the state task that goes on with the records of `state`, in the branches of
    /// `branches`.
    fn keep(
        runtime: Runtime,
        domain: DomainName,
        state: MaterializedRelayStateOriginator,
        unit: Unit,
        transition: Option<UnitPartitionTransition>,
        branches: impl IntoIterator<Item = Option<BranchKey>>,
    ) -> Self {
        let branches = branches.into_iter().map(|key| {
            let key = key.assured("a tenant forms a branch key");
            (key, 1)
        });
        // This node decides the partition, so the task may go by its table from the start.
        let partition = runtime.install_test_owned_branch_partition(
            &domain,
            &by_tenant(),
            unit,
            named("node-1"),
        );
        partition.replace(1, branches);
        let partitioning = match &transition {
            Some(transition) => transition.current,
            None => RelayPartitioning::Whole,
        };
        let records = state.read().clone();
        let profiles = RelayBroadcast::with_capacity(nonzero_capacity(2));
        let task = runtime.spawn_relay_state_task(
            &domain,
            RelayStateTaskSpec {
                relay: named("profiles"),
                unit,
                partitioning,
                state,
                parametrizer: Some(by_tenant()),
                receiver: RelayRuntimeFanIn::new(profiles.new_receiver()),
                transition: transition.clone(),
                parked_capacity: 1,
            },
        );
        Self {
            runtime,
            domain,
            unit,
            transition,
            partition,
            profiles,
            records,
            task,
        }
    }

    /// The relay's state task as `statement` addresses it.
    fn changed_unit(&self, statement: RecordStatement) -> StateChangeUnit {
        let node = profiles();
        let entity = DomainNodeUnitRef::new(node.in_domain(&self.domain), self.unit);
        StateChangeUnit {
            runtime: self.runtime.clone(),
            unit: entity.clone(),
            parametrizer: Some(by_tenant()),
            transition: self.transition.clone(),
            order: Some(BranchKeyOrder::of(&[field("tenant", ParseAsType::String)])),
            owner: StateOwner::Relay {
                commands: self.task.commands.clone(),
                fields: 1,
                change: statement.change(),
            },
            freeze: OwnershipHandoffFreezeWatch::for_unit(&self.runtime, entity),
            counters: self
                .runtime
                .unit_quiesce_counters(&self.domain, NodeUnitRef::new(node, self.unit)),
            turn: self.task.change_turn.clone(),
        }
    }

    /// Has unit 1 claim beta's record, install it and tell this unit to forget it. Returns the value
    /// of the record unit 1 took, or nothing when this unit had none.
    async fn claim_beta(&self) -> Option<i64> {
        let transition = self
            .transition
            .as_ref()
            .assured("only a unit in a change of the partition count gives a record away");
        let subject = PartitionClaimSubject {
            domain: self.domain.clone(),
            entity: profiles(),
            epoch: transition.epoch,
            holder: self.unit,
            claimant: Unit::partition(1),
        };
        let key = beta();
        let released = self
            .runtime
            .release_materialized_row(&self.task.commands, &subject, &key)
            .await
            .assured("the unit answers in the change it takes part in");
        let row = match released {
            PartitionClaimOutcome::NotHeld => return None,
            PartitionClaimOutcome::Released {
                key: ReleasedKey::Row(row),
                ..
            } => row,
            other => panic!("a relay's unit releases a record, not {other:?}"),
        };
        let taken = self
            .runtime
            .take_released_row(relay_schema().arrow_schema(), row)
            .await
            .assured("unit 1 reads the record as this unit wrote it");
        let key = key.assured("the relay is parametrized by tenant");
        let forgotten = ask_holder(&self.task.commands, &subject, |reply| {
            RelayStateCommand::PartitionKey(RowHolderRequest {
                epoch: subject.epoch,
                claimant: subject.claimant,
                step: RowHolderStep::Forget {
                    keys: vec![PartitionCatalogKey::from(&key)],
                    confirmation: nervix_interconnect::PartitionForgetConfirmation::Replicated,
                    reply,
                },
            })
        })
        .await;
        // Nothing stores the records here, so the check does not wait for a save without this one.
        assert!(
            forgotten.is_ok(),
            "the unit takes the forget in the change it takes part in"
        );
        Some(value_of(&taken))
    }

    /// Hands the relay one record of `value` in the branch of `key`. The state task's copy of a
    /// delivery carries no acknowledgement: the relay's consumers settle it.
    async fn deliver(&self, key: Option<BranchKey>, value: i64) {
        let batch = RelayRecordBatch::single(relay_schema(), key, profile(value), AckSet::empty())
            .assured("one test row forms a relay batch");
        self.profiles
            .broadcast(batch)
            .await
            .assured("the state task reads its relay while the check runs");
    }

    /// Hands the relay one record of `value` in the branch of `key` and waits until it is kept.
    async fn take(&self, key: Option<BranchKey>, value: i64) {
        self.deliver(key.clone(), value).await;
        while self.value(&key) != Some(value) {
            consume_budget().await;
            yield_now().await;
        }
    }

    /// The value of the record the branch of `key` has now.
    fn value(&self, key: &Option<BranchKey>) -> Option<i64> {
        value_in(&self.records, key)
    }

    /// Stops the state task, which applies what its relay delivered first.
    async fn end(self) -> MaterializedRelayStateRead {
        self.task
            .stop(TaskStopWait::Finish {
                report_after: NEVER,
            })
            .await
            .assured("the state task ends by itself");
        self.records
    }
}

/// The value of the record the branch of `key` has in `records`.
fn value_in(records: &MaterializedRelayStateRead, key: &Option<BranchKey>) -> Option<i64> {
    let record = records.record(key)?;
    Some(value_of(&record.row))
}

fn value_of(record: &RuntimeRow) -> i64 {
    let value = record
        .value_at(0)
        .assured("the record has the relay's one column");
    match value {
        Some(RuntimeValue::I64(value)) => value,
        other => panic!("the relay's records hold one integer, not {other:?}"),
    }
}

/// A newer record of a branch arrives while a statement deletes the wrong one the branch has. The
/// newer record stays whenever it comes, the other branch's record is not touched, and the relay
/// refuses nothing.
#[test]
fn shuttle_a_statement_drops_the_record_it_judged_and_never_a_newer_one() {
    explore_unit(|| {
        shuttle::future::block_on(async {
            let relay = RelayNode::start();
            relay.take(acme(), WRONG).await;
            relay.take(beta(), RIGHT).await;
            let statement = spawn_page(
                relay.changed_unit(RecordStatement::Drops),
                rows_where("value", WRONG),
                &CancellationToken::new(),
            );
            relay.take(acme(), RIGHT).await;
            let page = statement.await.assured(MODEL_TASK_JOINS);

            assert_eq!(page.next, NextPage::Finished);
            assert!(page.failed.is_empty(), "{page:?}");
            assert_eq!(page.counts.branches_examined, 2);
            assert!(page.counts.rows_changed <= 1, "{page:?}");
            assert_eq!(relay.value(&acme()), Some(RIGHT));
            assert_eq!(relay.value(&beta()), Some(RIGHT));
            relay.end().await;
        });
    });
}

/// Two records arrive while a statement adds to the value of every record: one for acme that is
/// newer than the one it has, and one for beta that is older. Acme ends with the newer one, which is
/// corrected when the statement came after it and stays as it arrived otherwise. Nothing computed
/// from the record it replaced is left. Beta's corrected record kept its time, so the older one never
/// replaces it. The statement counts one record in each branch.
#[test]
fn shuttle_a_statement_corrects_the_record_it_judged_and_never_a_newer_one() {
    explore_unit(|| {
        shuttle::future::block_on(async {
            let relay = RelayNode::start();
            relay.take(acme(), WRONG).await;
            relay.take(beta(), RIGHT).await;
            let statement = spawn_page(
                relay.changed_unit(RecordStatement::Corrects),
                SelectedRows::Every,
                &CancellationToken::new(),
            );
            relay.deliver(acme(), NEWER).await;
            relay.deliver(beta(), WRONG).await;
            let page = statement.await.assured(MODEL_TASK_JOINS);
            let records = relay.end().await;

            assert_eq!(page.next, NextPage::Finished);
            assert!(page.failed.is_empty(), "{page:?}");
            assert_eq!(page.counts.branches_examined, 2, "{page:?}");
            assert_eq!(page.counts.rows_changed, 2, "{page:?}");
            let arrived = value_in(&records, &acme());
            assert!(
                arrived == Some(NEWER) || arrived == Some(NEWER + CORRECTION),
                "acme has the newer record, not {arrived:?}"
            );
            assert_eq!(value_in(&records, &beta()), Some(RIGHT + CORRECTION));
        });
    });
}

fn a_statement_beside_the_removal_of_a_record(does: RecordStatement) {
    shuttle::future::block_on(async move {
        let relay = RelayNode::start();
        relay.take(acme(), WRONG).await;
        let statement = spawn_page(
            relay.changed_unit(does),
            SelectedRows::Every,
            &CancellationToken::new(),
        );
        let removed = acme().assured("a tenant forms a branch key");
        relay
            .partition
            .publish(2, [(removed, 1, BranchDecisionKind::Remove)]);
        let page = statement.await.assured(MODEL_TASK_JOINS);

        assert_eq!(page.next, NextPage::Finished);
        assert!(page.failed.is_empty(), "{page:?}");
        match page.counts.rows_changed {
            // The partition had removed the branch, or its record, before the statement came.
            0 => {}
            1 => {
                let left = relay.value(&acme());
                assert!(
                    left.is_none() || left == does.changed(WRONG),
                    "a counted record is changed or gone, not {left:?}"
                );
            }
            more => panic!("the relay had one record, not {more}: {page:?}"),
        }
        while relay.value(&acme()).is_some() {
            consume_budget().await;
            yield_now().await;
        }
        let records = relay.end().await;
        assert_eq!(value_in(&records, &acme()), None);
    });
}

/// The partition removes a branch while a statement changes every record of the relay. The record is
/// gone in the end, and no correction brings it back. The statement counts it only when it changed
/// it itself, and it neither fails nor waits for the branch that left.
///
/// The relay has this one record. Its state task walks all of them after a removal, and the order of
/// two would come from the random seed of the map that holds them, not from the schedule.
#[test]
fn shuttle_a_record_whose_branch_is_removed_during_a_statement_goes_once() {
    for does in [RecordStatement::Drops, RecordStatement::Corrects] {
        explore_unit(move || a_statement_beside_the_removal_of_a_record(does));
    }
}

fn a_statement_beside_the_end_of_the_relays_task(does: RecordStatement) {
    shuttle::future::block_on(async move {
        let relay = RelayNode::start();
        relay.take(acme(), WRONG).await;
        relay.take(beta(), WRONG).await;
        let statement = spawn_page(
            relay.changed_unit(does),
            SelectedRows::Every,
            &CancellationToken::new(),
        );
        let records = relay.end().await;
        let page = statement.await.assured(MODEL_TASK_JOINS);

        assert!(
            matches!(page.next, NextPage::Finished | NextPage::UnitEnded { .. }),
            "{page:?}"
        );
        assert!(page.failed.is_empty(), "{page:?}");
        let mut changed = 0;
        for key in [acme(), beta()] {
            let left = value_in(&records, &key);
            if left != Some(WRONG) {
                assert_eq!(left, does.changed(WRONG), "a record is changed once");
                changed += 1;
            }
        }
        assert_eq!(page.counts.rows_changed, changed, "{page:?}");
        if page.next == NextPage::Finished {
            assert_eq!(changed, 2);
        }
    });
}

/// The relay's state task ends, as a commit or a move ends it, while a statement changes every
/// record. The statement counts exactly the records the relay's next task finds changed, so it goes
/// on there without changing one a second time.
#[test]
fn shuttle_a_relay_that_ends_during_a_statement_keeps_exactly_the_records_not_counted() {
    for does in [RecordStatement::Drops, RecordStatement::Corrects] {
        explore_unit(move || a_statement_beside_the_end_of_the_relays_task(does));
    }
}

/// When the unit that beta's branch belongs to claims beta's record.
#[derive(Debug, Clone, Copy)]
enum RecordMoves {
    /// Beside the statement, whatever it is at.
    BesideTheStatement,
    /// While the statement, which may have found the record already, waits for its domain to run
    /// again.
    WhileTheStatementWaits,
}

fn a_statement_beside_the_move_of_a_record(does: RecordStatement, moves: RecordMoves) {
    shuttle::future::block_on(async move {
        let relay = RelayNode::start_retiring().await;
        if let RecordMoves::WhileTheStatementWaits = moves {
            apply_test_domain_status(&relay.runtime, &relay.domain, DomainStatus::Paused, 2);
        }
        let statement = spawn({
            let unit = relay.changed_unit(does);
            async move {
                unit.change_misplaced_page(&SelectedRows::Every, None, &CancellationToken::new())
                    .await
            }
        });
        yield_now().await;
        let moved = relay.claim_beta().await;
        if let RecordMoves::WhileTheStatementWaits = moves {
            assert_eq!(
                moved,
                Some(WRONG),
                "the statement changes nothing while its domain rests"
            );
            apply_test_domain_status(&relay.runtime, &relay.domain, DomainStatus::Running, 3);
        }
        let page = statement.await.assured(MODEL_TASK_JOINS);
        assert_eq!(relay.value(&beta()), None);
        relay.end().await;

        assert!(page.failed.is_empty(), "{page:?}");
        let mut told = Vec::new();
        match page.next {
            NextVisit::Finished => {}
            NextVisit::Visited {
                visit,
                through: None,
            } => told.extend(visit.keys.into_iter().map(|key| key.visit)),
            next => panic!("one page visits the one key the unit holds, not {next:?}"),
        }
        if moved == Some(WRONG) {
            assert_eq!(page.counts.rows_changed, 0);
            assert!(
                told.iter().all(|visit| *visit == KeyVisit::Left),
                "the record went to unit 1 as it was, and is changed there: {told:?}"
            );
        } else {
            assert_eq!(moved, does.changed(WRONG));
            assert_eq!(page.counts.rows_changed, 1);
            assert_eq!(told, [KeyVisit::Settled]);
        }
    });
}

/// Beta's record moves to the unit its key belongs to while a statement changes it where it was.
/// Either the statement comes first, and the other unit takes the corrected record over or hears that
/// there is none any more, or the record moves as it is and the statement leaves it to that unit. The
/// statement never tells that it dealt with a record that went on unchanged, and never changes one
/// that has left.
#[test]
fn shuttle_a_record_that_moves_beside_a_statement_is_changed_or_left_to_its_new_unit() {
    for does in [RecordStatement::Drops, RecordStatement::Corrects] {
        for moves in [
            RecordMoves::BesideTheStatement,
            RecordMoves::WhileTheStatementWaits,
        ] {
            explore_unit(move || a_statement_beside_the_move_of_a_record(does, moves));
        }
    }
}

// One unit of a WASM processor.

const WASM_COUNTER_WAT: &str =
    include_str!("../../../scripts/chaos/fixtures/wasm/processors/branch-counter.wat");

/// Compiles `wat` once outside the explored schedules so every schedule instantiates the same
/// precompiled module deterministically.
fn precompile_wasm_guest(wat: String) -> WasmCompiledBranchProcessor {
    let slot = nervix_primitives::sync::StdArc::new(
        nervix_primitives::unmodeled::sync::OnceLock::new(),
    );
    let capture = nervix_primitives::sync::StdArc::clone(&slot);
    shuttle::check_random(
        move || {
            let wat = wat.clone();
            let compiled = shuttle::future::block_on(async {
                compiled_wasm_guest(&Executor::default(), wat).await
            });
            let _ = capture.set(compiled);
        },
        1,
    );
    slot.get()
        .cloned()
        .assured("one-shot precompile populates the compiled guest")
}

fn counting_wasm_guest() -> WasmCompiledBranchProcessor {
    static GUEST: nervix_primitives::unmodeled::sync::OnceLock<WasmCompiledBranchProcessor> =
        nervix_primitives::unmodeled::sync::OnceLock::new();
    GUEST
        .get_or_init(|| precompile_wasm_guest(WASM_COUNTER_WAT.to_owned()))
        .clone()
}

fn trapping_delete_wasm_guest() -> WasmCompiledBranchProcessor {
    static GUEST: nervix_primitives::unmodeled::sync::OnceLock<WasmCompiledBranchProcessor> =
        nervix_primitives::unmodeled::sync::OnceLock::new();
    GUEST
        .get_or_init(|| {
            let target = "  (func (export \"nervix_delete_state_rows\") (param $ptr i32) (param $len i32) (result i32)\n    i64.const 0 global.set $count\n    i32.const 3584 global.set $read_ptr\n    i32.const 56)";
            let replacement = "  (func (export \"nervix_delete_state_rows\") (param $ptr i32) (param $len i32) (result i32)\n    unreachable)";
            assert!(
                WASM_COUNTER_WAT.contains(target),
                "branch-counter.wat delete export changed"
            );
            precompile_wasm_guest(WASM_COUNTER_WAT.replacen(target, replacement, 1))
        })
        .clone()
}

fn explore_wasm(check: impl Fn() + Send + Sync + Clone + 'static) {
    check_random(check.clone(), 200);
    check_pct(check, 200, 3);
}

fn wasm_processor_name() -> ModelName {
    named("counter")
}

fn wasm_input_schema() -> Arc<CompiledSchema> {
    test_schema(&[
        ("event_id", ParseAsType::String),
        ("branch_name", ParseAsType::String),
        ("sequence", ParseAsType::I64),
        ("branch_index", ParseAsType::I64),
        ("dedup_key", ParseAsType::String),
        ("content", ParseAsType::String),
    ])
}

fn wasm_output_schema() -> Arc<CompiledSchema> {
    test_schema(&[
        ("event_id", ParseAsType::String),
        ("branch_name", ParseAsType::String),
        ("sequence", ParseAsType::I64),
        ("branch_index", ParseAsType::I64),
        ("dedup_key", ParseAsType::String),
        ("content", ParseAsType::String),
        ("branch_count", ParseAsType::I64),
    ])
}

fn wasm_counter_row(branch_name: &str, sequence: i64) -> RuntimeRow {
    test_runtime_row([
        ("event_id".to_string(), RuntimeValue::String(format!("{branch_name}-{sequence}"))),
        ("branch_name".to_string(), RuntimeValue::String(branch_name.to_string())),
        ("sequence".to_string(), RuntimeValue::I64(sequence)),
        ("branch_index".to_string(), RuntimeValue::I64(sequence)),
        ("dedup_key".to_string(), RuntimeValue::String(format!("k-{sequence}"))),
        ("content".to_string(), RuntimeValue::String("payload".to_string())),
    ])
}

fn wasm_branch_key(name: &str) -> Option<BranchKey> {
    string_branch_key("tenant", name)
}

fn wasm_branch_where(name: &str) -> SelectedRows {
    let condition = binary(
        BinaryOperator::Equal,
        column(FieldScope::Branch, "tenant"),
        Expression::Literal(Literal::String(name.to_string())),
    );
    let filter = CompiledStateTableFilter::compile(
        &condition,
        StateTableScopes {
            parametrized: true,
            branch: &[field("tenant", ParseAsType::String)],
            state: &[field("count", ParseAsType::I64)],
            key: None,
        },
        None,
    )
    .assured("tenant condition compiles");
    SelectedRows::Where {
        condition: UnitCondition {
            filter,
            partition: 0,
            now: Timestamp::from_unix_nanos(1),
        },
        seek: Box::new(crate::runtime::state_table_read::StateTableSeek {
            fixed: Vec::new(),
            lower: std::ops::Bound::Unbounded,
            upper: std::ops::Bound::Unbounded,
        }),
    }
}

struct WasmNode {
    runtime: Runtime,
    domain: DomainName,
    partition: TestBranchPartition,
    guest: WasmCompiledBranchProcessor,
    output_services: Arc<crate::runtime::RelayBoundaryServices>,
}

struct RunningWasmUnit {
    uncounted: RelayBroadcast<RelayRecordBatch>,
    shutdown: watch::Sender<bool>,
    task: ScheduledNodeTask,
    _output_buffer: StdArc<crate::runtime::relay_boundary::RelayOwnerBuffer>,
    output_drain: JoinHandle<()>,
}

impl WasmNode {
    async fn new(guest: WasmCompiledBranchProcessor) -> Self {
        let runtime = runtime();
        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        publish_state_identity(
            &runtime,
            &domain,
            ModelKind::WasmProcessor,
            wasm_processor_name(),
        );
        let output_services = test_relay_boundary_services();
        let mut routing = DomainRoutingSnapshot::default();
        routing
            .relay_schemas
            .insert(named("uncounted"), wasm_input_schema());
        routing
            .relay_schemas
            .insert(named("chaos_counted"), wasm_output_schema());
        routing
            .relay_services
            .insert(named("chaos_counted"), output_services.clone());
        install_test_domain_execution(
            &runtime,
            &domain,
            vec![scheduled_model(Model::Parametrizer(CreateParametrizer {
                labels: Default::default(),
                name: by_tenant(),
                schema: named("branch_key"),
                ttl: "1h".to_string(),
                partitions: ParametrizerPartitions::ONE,
                max_branches: nonzero!(64_u64),
            }))],
            routing,
        );
        let partition = runtime.install_test_owned_branch_partition(
            &domain,
            &by_tenant(),
            Unit::SINGLE,
            named("node-1"),
        );
        let node = Self {
            runtime,
            domain,
            partition,
            guest,
            output_services,
        };
        for key in [wasm_branch_key("acme"), wasm_branch_key("beta")] {
            let key = key.assured("a branch name forms a branch key");
            node.partition
                .place(&key, Timestamp::from_unix_nanos(1))
                .await;
        }
        node
    }

    fn unit_ref() -> NodeUnitRef {
        NodeUnitRef::new(
            NodeRef::new(ModelKind::WasmProcessor, wasm_processor_name()),
            Unit::SINGLE,
        )
    }

    fn counters(&self) -> Arc<NodeQuiesceCounters> {
        self.runtime
            .unit_quiesce_counters(&self.domain, Self::unit_ref())
    }

    fn start(&self) -> RunningWasmUnit {
        let output_metrics = self.runtime.inner.metrics.resolve_relay_metrics(
            &self.domain,
            &named("chaos_counted"),
            Unit::SINGLE,
            None,
            crate::runtime::relay_boundary::RELAY_BUFFER_DIRECTION_CONCRETE,
            None,
        );
        let (mut output_rx, output_buffer) = self
            .output_services
            .activate_owner_buffer(Unit::SINGLE, output_metrics);
        let (shutdown, mut drain_shutdown) = watch::channel(false);
        let output_drain = spawn(async move {
            loop {
                consume_budget().await;
                nervix_primitives::select! {
                    biased;
                    _ = drain_shutdown.changed() => break,
                    received = output_rx.recv() => {
                        match received {
                            Some(batch) => {
                                for ack in batch.acks.into_rows() {
                                    ack.ack_success();
                                }
                            }
                            None => break,
                        }
                    }
                }
            }
        });
        let processor = wasm_processor_name();
        let mut template = junction_branch_template(processor.as_str(), "uncounted");
        template.owner = Self::unit_ref();
        template.parametrizer = Some(by_tenant());
        template.relays.insert(
            named("chaos_counted"),
            RelayProcessorRelayTemplate {
                services: self.output_services.clone(),
            },
        );
        let node = template
            .processors
            .get_mut(&processor)
            .assured("the fixture declares its one WASM processor");
        node.kind = ModelKind::WasmProcessor;
        node.operation = RelayProcessorOperationTemplate::WasmProcessor {
            output_routes: RelayProcessorOutputsTemplate {
                routes: vec![RelayProcessorOutputTemplate {
                    output_relay: named("chaos_counted"),
                    construction: nervix_models::RouteConstruction::default(),
                    flush_policy: Some(crate::runtime::RuntimeFlushPolicy::Immediate {
                        minimum: DataPlaneSettings::default().immediate_flush_minimum(),
                    }),
                    compiled_program: None,
                }],
            },
            resource: named("counting_guest"),
            resource_version: 1,
            file: "branch-counter.wat".to_string(),
            limits: nervix_models::WasmProcessorLimits {
                max_fuel: nonzero!(100_000_000_u64),
                max_memory_bytes: nonzero!(16_777_216_u64),
                max_table_elements: 0,
            },
            rejected_state_policy: nervix_models::WasmRejectedStatePolicy::Preserve,
            compiled: Some(self.guest.clone()),
        };
        let uncounted = RelayBroadcast::with_capacity(nonzero_capacity(4));
        let input = RelayRuntimeFanIn::new(uncounted.new_receiver());
        let task = spawn_processor_node_runtime_with_handoffs(
            ProcessorRuntimeContext::new(self.runtime.clone(), self.domain.clone()),
            &shutdown,
            template,
            vec![(named("uncounted"), input)],
            Vec::new(),
            NEVER,
        );
        RunningWasmUnit {
            uncounted,
            shutdown,
            task,
            _output_buffer: output_buffer,
            output_drain,
        }
    }

    fn changed_unit(&self, running: &RunningWasmUnit, change: RecordChange) -> StateChangeUnit {
        let unit = Self::unit_ref();
        let entity = DomainNodeUnitRef::new(unit.node.in_domain(&self.domain), unit.unit);
        StateChangeUnit {
            runtime: self.runtime.clone(),
            unit: entity.clone(),
            parametrizer: Some(by_tenant()),
            transition: None,
            order: Some(BranchKeyOrder::of(&[field(
                "tenant",
                ParseAsType::String,
            )])),
            owner: StateOwner::WasmProcessor {
                reads: running.task.reads.clone(),
                restore: running.task.restore.clone(),
                table: named("counters"),
                columns: Arc::new(vec![field("count", ParseAsType::I64)]),
                change,
            },
            freeze: OwnershipHandoffFreezeWatch::for_unit(&self.runtime, entity),
            counters: self.counters(),
            turn: running.task.change_turn.clone(),
        }
    }

    fn remove(&self, key: Option<BranchKey>) {
        let key = key.assured("a branch name forms a branch key");
        let table = self
            .runtime
            .branch_partition_view_for_unit(&self.domain, &by_tenant(), Unit::SINGLE)
            .assured("this node owns the partition");
        let lifetime = table
            .entry(&key)
            .assured("the partition holds the branch")
            .incarnation;
        let version = table
            .version
            .checked_add(1)
            .assured("a check publishes a handful of versions");
        self.partition
            .publish(version, [(key, lifetime, BranchDecisionKind::Remove)]);
    }

    fn saved_count(&self, key: &Option<BranchKey>) -> Option<i64> {
        let placement = self
            .runtime
            .run_state_placement_for_unit(
                &self.domain,
                crate::runtime::RuntimeStateKind::WasmProcessor,
                ModelKind::WasmProcessor,
                wasm_processor_name(),
                Unit::SINGLE,
                key.clone(),
            )
            .assured("the check publishes the WASM processor's state identity");
        let state = self
            .runtime
            .inner
            .replicated_wasm_processor_states
            .get(&placement)?;
        let observed = state.observe(&[])?;
        let save = observed.newest?;
        let restorable = save.saved_guest_bytes()?;
        let bytes = restorable.bytes?;
        let raw: [u8; 8] = bytes.try_into().ok()?;
        Some(i64::from_le_bytes(raw))
    }

    fn hold(&self, purpose: EntityGatePurpose, deadline: Instant) -> EntityDrainRequest {
        let targets = EntityGateTargets::Units(vec![Self::unit_ref()]);
        held_drain(&self.runtime, &self.domain, targets, purpose, deadline)
    }

    async fn drain(&self, hold: &EntityDrainRequest) {
        let held = self
            .runtime
            .entity_drain(hold)
            .assured("the question names the hold it came from");
        let drained = self
            .runtime
            .drain_held_entity_gate(held, |_, _, _| Ok(()), |_| {})
            .await
            .assured("nothing ends the hold while its holder waits");
        assert!(drained.is_drained());
    }

    async fn release(&self, hold: &EntityDrainRequest) {
        self.runtime
            .release_entity_gate_operation(&hold.operation, &self.domain)
            .await
            .assured("the holder releases its own hold");
    }

    async fn holds_no_work(&self) {
        let counters = self.counters();
        while counters.outstanding_work() > 0 {
            consume_budget().await;
            yield_now().await;
        }
    }
}

impl RunningWasmUnit {
    async fn offer(&self, branch_name: &str, sequence: i64) -> AckCompletion {
        let (acks, answer) = AckSet::root();
        let batch = RelayRecordBatch::single(
            wasm_input_schema(),
            wasm_branch_key(branch_name),
            wasm_counter_row(branch_name, sequence),
            acks,
        )
        .assured("one WASM counter row forms a relay batch");
        self.uncounted
            .broadcast(batch)
            .await
            .assured("the WASM unit reads its relay while the check runs");
        answer
    }

    async fn take(&self, branch_name: &str, sequence: i64) {
        let answer = self.offer(branch_name, sequence).await;
        assert_eq!(answer.wait().await, AckOutcome::Ack);
    }

    async fn end(self) {
        let Self {
            shutdown,
            task,
            output_drain,
            ..
        } = self;
        shutdown.send_replace(true);
        task.task.await.assured(MODEL_TASK_JOINS);
        output_drain.await.assured(MODEL_TASK_JOINS);
    }
}

/// A `DELETE WASM PROCESSOR … STATE counters` runs on `acme` between callbacks while new callbacks
/// arrive for both `acme` and `beta` and a concurrent unit checkpoint save runs. Every callback is
/// acknowledged without refusal, `beta` is never touched, `acme` ends with count 0 (callback ran
/// before delete) or 1 (callback ran after delete), and the newest published save matches.
#[test]
fn shuttle_a_wasm_state_change_between_callbacks_and_saves_keeps_every_callback_and_newest_save() {
    let guest = counting_wasm_guest();
    explore_wasm(move || {
        let guest = guest.clone();
        shuttle::future::block_on(async move {
            let node = WasmNode::new(guest).await;
            let unit = node.start();
            unit.take("acme", 1).await;
            unit.take("beta", 1).await;

            let stop = CancellationToken::new();
            let deleting = spawn_page(
                node.changed_unit(&unit, RecordChange::Drop),
                wasm_branch_where("acme"),
                &stop,
            );
            let saving = spawn({
                let commands = unit.task.commands.clone();
                async move {
                    let _ = ScheduledNodeTask::checkpoint_via(
                        &commands,
                        UnitCheckpointPurpose::BackupCut,
                    )
                    .await;
                }
            });
            let acme_next = unit.offer("acme", 2).await;
            let beta_next = unit.offer("beta", 2).await;

            let page = deleting.await.assured(MODEL_TASK_JOINS);
            saving.await.assured(MODEL_TASK_JOINS);
            assert_eq!(
                acme_next.wait().await,
                AckOutcome::Ack,
                "a WASM state change never refuses an arriving callback"
            );
            assert_eq!(
                beta_next.wait().await,
                AckOutcome::Ack,
                "a sibling branch's callback is never refused"
            );
            unit.end().await;

            assert_eq!(page.next, NextPage::Finished, "{page:?}");
            assert!(page.failed.is_empty(), "{page:?}");
            assert_eq!(page.counts.rows_changed, 1, "{page:?}");
            assert_eq!(
                node.saved_count(&wasm_branch_key("beta")),
                Some(2),
                "the sibling branch's saved count must stay untouched"
            );
            let acme_saved = node.saved_count(&wasm_branch_key("acme"));
            assert!(
                matches!(acme_saved, Some(0) | Some(1)),
                "acme's delete runs atomically between callbacks: expected saved count 0 or 1, got {acme_saved:?}"
            );
        });
    });
}

/// When a guest's state-change export traps on `acme` while callbacks arrive, `acme` reports
/// `GuestTrapped`, the next callback restores from the newest save without losing any counted
/// record or refusing the arriving callback, and `beta` is unaffected.
#[test]
fn shuttle_a_trapping_wasm_state_change_restores_the_newest_save_without_refusing_callbacks() {
    let guest = trapping_delete_wasm_guest();
    explore_wasm(move || {
        let guest = guest.clone();
        shuttle::future::block_on(async move {
            let node = WasmNode::new(guest).await;
            let unit = node.start();
            unit.take("acme", 1).await;
            unit.take("beta", 1).await;

            let stop = CancellationToken::new();
            let deleting = spawn_page(
                node.changed_unit(&unit, RecordChange::Drop),
                wasm_branch_where("acme"),
                &stop,
            );
            let acme_next = unit.offer("acme", 2).await;
            let beta_next = unit.offer("beta", 2).await;

            let page = deleting.await.assured(MODEL_TASK_JOINS);
            assert_eq!(
                acme_next.wait().await,
                AckOutcome::Ack,
                "a trapping state change must not refuse arriving callbacks"
            );
            assert_eq!(beta_next.wait().await, AckOutcome::Ack);
            unit.end().await;

            assert_eq!(page.next, NextPage::Finished, "{page:?}");
            assert_eq!(page.counts.rows_changed, 0, "{page:?}");
            assert_eq!(page.failed.shown().len(), 1, "{page:?}");
            assert_eq!(
                page.failed.shown()[0].failure,
                nervix_models::StateChangeFailure::GuestTrapped,
                "{page:?}"
            );
            assert_eq!(
                node.saved_count(&wasm_branch_key("acme")),
                Some(2),
                "the trapped branch must restore from its newest save and keep both callbacks"
            );
            assert_eq!(node.saved_count(&wasm_branch_key("beta")), Some(2));
        });
    });
}

#[derive(Debug, Clone, Copy)]
enum WasmDisturbance {
    Eviction,
    CancellingTransaction,
}

fn a_wasm_state_change_beside_disturbance(
    guest: WasmCompiledBranchProcessor,
    disturbance: WasmDisturbance,
    deadline: Instant,
) {
    shuttle::future::block_on(async move {
        let node = WasmNode::new(guest).await;
        let unit = node.start();
        unit.take("acme", 1).await;
        unit.take("beta", 1).await;

        match disturbance {
            WasmDisturbance::Eviction => {
                let deleting = spawn_page(
                    node.changed_unit(&unit, RecordChange::Drop),
                    SelectedRows::Every,
                    &CancellationToken::new(),
                );
                node.remove(wasm_branch_key("acme"));
                let page = deleting.await.assured(MODEL_TASK_JOINS);
                while node.saved_count(&wasm_branch_key("acme")).is_some() {
                    consume_budget().await;
                    yield_now().await;
                }
                unit.end().await;

                assert_eq!(page.next, NextPage::Finished, "{page:?}");
                assert!(
                    page.failed.is_empty(),
                    "an evicted WASM branch is absent, not a failure: {page:?}"
                );
                assert!(
                    (1..=2).contains(&page.counts.rows_changed),
                    "beta is deleted whether acme was deleted or evicted first: {page:?}"
                );
                assert_eq!(node.saved_count(&wasm_branch_key("beta")), Some(0));
            }
            WasmDisturbance::CancellingTransaction => {
                node.holds_no_work().await;
                let counters = node.counters();
                let in_hand = NodeQuiesceWorkGuard::begin(counters.clone());
                let hold = node.hold(EntityGatePurpose::ModelAlteration, deadline);
                let node = Arc::new(node);
                let draining = spawn({
                    let node = node.clone();
                    let hold = hold.clone();
                    async move { node.drain(&hold).await }
                });
                while !counters.is_drain_observed() {
                    consume_budget().await;
                    yield_now().await;
                }

                let deleting = spawn_page(
                    node.changed_unit(&unit, RecordChange::Drop),
                    SelectedRows::Every,
                    &CancellationToken::new(),
                );
                for _ in 0..LOOKS {
                    yield_now().await;
                    assert_eq!(
                        counters.admitted_work(),
                        1,
                        "a WASM state change admits no new branch while a cancelling transaction drains"
                    );
                }
                drop(in_hand);
                draining.await.assured(MODEL_TASK_JOINS);
                drop(
                    unit.task
                        .handoff()
                        .await
                        .assured("the WASM unit hands its branches over"),
                );
                unit.shutdown.send_replace(true);
                unit.output_drain.await.assured(MODEL_TASK_JOINS);
                let page = deleting.await.assured(MODEL_TASK_JOINS);
                node.release(&hold).await;

                assert!(
                    matches!(page.next, NextPage::Finished | NextPage::UnitEnded { .. }),
                    "{page:?}"
                );
                assert!(page.failed.is_empty(), "{page:?}");
                let remaining_nonzero = [wasm_branch_key("acme"), wasm_branch_key("beta")]
                    .into_iter()
                    .filter(|key| node.saved_count(key) == Some(1))
                    .count();
                let remaining_nonzero: u64 = remaining_nonzero.arch_into();
                assert_eq!(
                    page.counts.rows_changed + remaining_nonzero,
                    2,
                    "a cancelling transaction leaves the WASM state change counting every deleted branch truthfully: {page:?}"
                );
                assert_eq!(counters.outstanding_work(), 0);
            }
        }
    });
}

/// A WASM state change racing a branch eviction or a cancelling transaction never fails for an
/// evicted branch, never blocks a draining commit with new work, and counts exactly the branches
/// whose guest state changed.
#[test]
fn shuttle_a_wasm_state_change_beside_eviction_and_a_cancelling_transaction_ends_truthfully() {
    let guest = counting_wasm_guest();
    let deadline = no_deadline();
    for disturbance in [
        WasmDisturbance::Eviction,
        WasmDisturbance::CancellingTransaction,
    ] {
        let guest = guest.clone();
        explore_wasm(move || {
            a_wasm_state_change_beside_disturbance(guest.clone(), disturbance, deadline);
        });
    }
}
