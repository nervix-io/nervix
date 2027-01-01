//! A whole correlator unit that continues from saved copies: what its branches release and when, and
//! what an orderly end leaves for the unit that starts next.
//!
//! Layer: harness.
//! - **Owns.** A server that takes over with the copies a lost owner saved in its store, the relay
//!   its overdue orders go to, and what the branches of its unit hold and release.
//! - **Depends on.** The test correlators, the production unit task, and a partition whose list of
//!   branches the test decides.
//! - **Must not know.** How a copy is framed, or how a unit brings its branches back.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{collections::BTreeMap, time::Duration};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_branches::BranchSnapshotEntry;
use nervix_execution::Executor;
use nervix_models::{
    AckMode, CommandExecutionReference, CorrelatorSide, DomainName, ModelKind, ModelName,
    StopEnding, StopRequestId, Timestamp, Unit,
};
use nervix_primitives::{
    sync::{Arc, mpsc, oneshot, watch},
    task::JoinHandle,
    time::{sleep, timeout},
};
use tempfile::TempDir;

use super::{
    ReplicatedCorrelatorState,
    cases::{Correlator, SETTLE_ORDERS, UNPAID, copy_of},
};
use crate::{
    runtime::{
        BranchKey, BranchStateReadError, BranchTemplate, DomainRoutingSnapshot,
        ProcessorNodeCommand, ProcessorRuntimeContext, ProcessorUnitRead, RelayBoundaryFanout,
        RelayBoundaryServices, RelayBroadcast, RelayOwnerTask, RelayPartitioning, RelayRecordBatch,
        RelayRuntimeFanIn, Runtime, RuntimeEnvironment, RuntimeSettings, RuntimeStateKind,
        RuntimeStatePlacement, RuntimeStateStore, TaskStopWait, UnitRestore, branch_lru_placement,
        encode_branch_lru_snapshot,
        parametrizer_partition::{TestBranchPartition, recovered_table_start},
        processor_branch_task::{ProcessorNodeChannels, run_processor_node_runtime},
        test_fixtures::{
            batch_value, domain, end_test_domain_stop, install_test_domain_execution,
            install_unpaced_test_domain, lost_branches_of, named, nonzero_capacity,
            publish_state_identity, row_value, string_branch_key, tenant_parametrizer,
            unpaced_domain_state,
        },
    },
    runtime_ack::AckRootTracker,
    runtime_schema::RuntimeValue,
};

/// How long a test waits for something that must happen.
const WAIT: Duration = Duration::from_secs(30);
/// How long a test watches something that must not happen.
const MEANWHILE: Duration = Duration::from_millis(300);
/// How often a test looks again at something it waits for.
const LOOK_AGAIN: Duration = Duration::from_millis(20);

/// A branch the lost owner had: its tenant, its lifetime, and the one order its last copy holds.
struct LeftBranch {
    tenant: &'static str,
    incarnation: u64,
    order: &'static str,
}

/// A branch of the running unit, as an inspection shows it: its key and the orders that wait in it.
#[derive(Debug, PartialEq, Eq)]
struct RunningBranch {
    key: Option<BranchKey>,
    orders: Vec<String>,
}

impl RunningBranch {
    fn of(tenant: &str, orders: &[&str]) -> Self {
        Self {
            key: string_branch_key("tenant", tenant),
            orders: orders.iter().map(|order| (*order).to_owned()).collect(),
        }
    }

    fn key_text(&self) -> Option<&str> {
        self.key.as_ref().map(BranchKey::as_str)
    }
}

/// A server that takes over the unit of a correlator. Its store holds what the lost owner saved.
struct TakingOver {
    runtime: Runtime,
    domain: DomainName,
    template: BranchTemplate,
    input: RelayBroadcast<RelayRecordBatch>,
    unpaid: RelayRuntimeFanIn,
    unpaid_owner: RelayOwnerTask,
    _directory: TempDir,
}

/// The task of the unit, with the channels that read and stop it.
struct RunningUnit {
    reads: mpsc::Sender<ProcessorUnitRead>,
    shutdown: watch::Sender<bool>,
    task: JoinHandle<()>,
    _commands: mpsc::Sender<ProcessorNodeCommand>,
}

impl TakingOver {
    /// A server whose store holds the last copies of `branches`. Every order has waited for
    /// `waited` by now, and the correlator keeps an order `max_time` for its payment.
    async fn new(max_time: Duration, waited: Duration, branches: &[LeftBranch]) -> Self {
        let directory = tempfile::tempdir().assured("the state directory opens");
        let database = fjall::Database::builder(directory.path())
            .open()
            .assured("the state database opens");
        let environment = RuntimeEnvironment {
            db: Some(database),
            ..RuntimeEnvironment::transient(Executor::default())
        };
        let settings = RuntimeSettings::resolve(Some(Duration::from_secs(60)), None)
            .assured("the runtime settings accept a snapshot every minute");
        let runtime = Runtime::with_environment(environment, settings)
            .assured("the runtime opens its state store");
        let domain = domain("taken_over");
        install_unpaced_test_domain(&runtime, &domain);
        publish_state_identity(
            &runtime,
            &domain,
            ModelKind::Correlator,
            named::<ModelName>(SETTLE_ORDERS),
        );
        let correlator = Correlator::orders_and_payments();
        install_test_domain_execution(
            &runtime,
            &domain,
            tenant_parametrizer(),
            DomainRoutingSnapshot {
                relay_schemas: correlator.relay_schemas(),
                ..DomainRoutingSnapshot::default()
            },
        );

        let fanout = RelayBoundaryFanout::direct_with_capacity(nonzero_capacity(4));
        let unpaid =
            RelayRuntimeFanIn::new(fanout.runtime_consumer_receiver_for_mode(AckMode::Attached));
        let services = Arc::new(RelayBoundaryServices::new(
            fanout,
            1,
            0,
            Vec::new(),
            None,
            RelayPartitioning::Whole,
            Arc::new(AckRootTracker::default()),
        ));
        let unpaid_owner = runtime
            .spawn_relay_owner_task(
                &domain,
                &named(UNPAID),
                Unit::SINGLE,
                services.clone(),
                None,
            )
            .assured("a whole relay has one owner unit");
        let mut template = correlator.template(max_time, services);
        template.parametrizer = Some(named("by_tenant"));

        let server = Self {
            runtime,
            domain,
            template,
            input: RelayBroadcast::with_capacity(nonzero_capacity(4)),
            unpaid,
            unpaid_owner,
            _directory: directory,
        };
        let received_at = server
            .now()
            .checked_sub(waited)
            .assured("the orders arrived after the earliest time there is");
        server.save(received_at, branches).await;
        server
    }

    /// The time of the domain now.
    fn now(&self) -> Timestamp {
        self.runtime
            .bind_domain_clock(&self.domain)
            .assured("the domain has a clock")
            .snapshot()
            .assured("the clock of an unpaced domain reads")
            .now()
    }

    /// Saves what the lost owner did: the last copy of each of `branches`, and the unit's own list
    /// of them.
    async fn save(&self, received_at: Timestamp, branches: &[LeftBranch]) {
        let store = self.store();
        let mut listed = Vec::with_capacity(branches.len());
        for left in branches {
            let correlator = Correlator::orders_and_payments_of(left.tenant);
            // The branch that saved the copy ran on another server, with memory of its own.
            let executor = Executor::default();
            let publication = correlator
                .publication(0, None, &executor)
                .assured("a branch without a copy opens");
            let mut branch = correlator
                .branch(&publication, left.incarnation, &executor)
                .await
                .assured("a branch without a copy opens");
            branch.wait(correlator.arrival(
                CorrelatorSide::Left,
                received_at.unix_nanos(),
                &[left.order],
            ));
            branch.publish();
            let copy = copy_of(&publication, &executor).await;
            store
                .persist_captured_snapshot(&self.placement(correlator.branch.clone()), &copy)
                .assured("the store takes the branch's copy");
            listed.push(BranchSnapshotEntry {
                key: correlator.branch,
                last_ingestion: received_at,
                incarnation: left.incarnation,
                wasm: nervix_models::BranchWasmStates::none(),
                claimed_in: None,
            });
        }
        let list = encode_branch_lru_snapshot(&listed, None)
            .assured("a unit's list of its branches encodes");
        let placement = branch_lru_placement(&self.runtime, &self.domain, &self.template)
            .assured("the unit's list has a place in the store");
        store
            .persist_latest_snapshot(&placement, 1, &list)
            .assured("the store takes the unit's list");
    }

    fn store(&self) -> Arc<RuntimeStateStore> {
        self.runtime
            .inner
            .state_store
            .clone()
            .assured("the runtime has a state store")
    }

    /// Where the copies of the branch of `key` are kept.
    fn placement(&self, key: Option<BranchKey>) -> RuntimeStatePlacement {
        self.runtime
            .run_state_placement_for_unit(
                &self.domain,
                RuntimeStateKind::Correlator,
                ModelKind::Correlator,
                named::<ModelName>(SETTLE_ORDERS),
                Unit::SINGLE,
                key,
            )
            .assured("the correlator's unit has a published state identity")
    }

    /// The partition that decides about the branches, as this server knows it before the
    /// partition's list reached it.
    fn partition(&self) -> TestBranchPartition {
        self.runtime.install_test_branch_partition_without_table(
            &self.domain,
            &named("by_tenant"),
            Unit::SINGLE,
            named("node-1"),
        )
    }

    /// Starts the unit over the copies in the store.
    fn start(&self) -> RunningUnit {
        let (shutdown, shutdown_rx) = watch::channel(false);
        let (commands, command_rx) = mpsc::channel(1);
        let (reads, read_rx) = mpsc::channel(1);
        let (restore, _restored) = watch::channel(UnitRestore::Pending);
        let orders = RelayRuntimeFanIn::new(self.input.new_receiver());
        let task = nervix_primitives::task::spawn(run_processor_node_runtime(
            ProcessorRuntimeContext::new(self.runtime.clone(), self.domain.clone()),
            self.template.clone(),
            vec![(named("orders"), orders)],
            shutdown_rx,
            ProcessorNodeChannels {
                commands: command_rx,
                reads: read_rx,
                claim_reports: None,
                restore,
            },
            Vec::new(),
            Duration::from_secs(60),
        ));
        RunningUnit {
            reads,
            shutdown,
            task,
            _commands: commands,
        }
    }

    /// The next order that reaches the relay `unpaid`, with the branch it comes from.
    async fn next_unpaid(&mut self) -> (Option<BranchKey>, String) {
        let batch = timeout(WAIT, self.unpaid.recv())
            .await
            .assured("an overdue order reaches the relay of unpaid orders")
            .assured("the relay's owner runs until the test stops it");
        assert_eq!(batch.message_count(), 1, "every overdue order leaves alone");
        batch.ack_success();
        let Some(RuntimeValue::String(order)) = batch_value(&batch.batch, "order_id") else {
            panic!("an unpaid order carries its order number");
        };
        (batch.key.clone(), order)
    }

    /// Watches for a while that no order reaches the relay `unpaid`.
    async fn releases_nothing(&mut self) {
        let released = timeout(MEANWHILE, self.unpaid.recv()).await;
        assert!(released.is_err(), "no order may leave its branch now");
    }

    /// Whether the stored copy of the branch of `tenant` holds no order.
    fn saved_nothing(&self, tenant: &str) -> bool {
        let placement = self.placement(string_branch_key("tenant", tenant));
        let stored = self
            .store()
            .latest_snapshot(&placement)
            .assured("the store reads the branch's copy");
        assert!(stored.is_some(), "every branch of these tests saved a copy");
        let copy = ReplicatedCorrelatorState::new(placement, stored, self.runtime.executor(), None)
            .assured("a stored copy opens");
        copy.generations.load().value.is_none()
    }

    /// Waits until the stored copy of the branch of `tenant` holds no order.
    async fn until_it_saved_nothing(&self, tenant: &str) {
        timeout(WAIT, async {
            while !self.saved_nothing(tenant) {
                sleep(LOOK_AGAIN).await;
            }
        })
        .await
        .assured("a branch that ended takes its copy back");
    }

    async fn stop(self) {
        self.unpaid_owner
            .stop(TaskStopWait::Finish { report_after: WAIT })
            .await
            .assured("the owner of the relay of unpaid orders stops");
    }
}

impl RunningUnit {
    /// The branches the unit runs now, in the order of their keys. Nothing while the unit is
    /// still bringing them back, or while one of them is just ending.
    async fn branches(&self) -> Option<Vec<RunningBranch>> {
        let (response, answer) = oneshot::channel();
        self.reads
            .send(ProcessorUnitRead::ListStateBranches { response })
            .await
            .assured("a running unit takes reads");
        let listed = match answer.await.assured("a running unit answers its reads") {
            Ok(listed) => listed,
            Err(refused) => {
                assert!(
                    matches!(refused.current_context(), BranchStateReadError::Unrestored),
                    "only a pending restore refuses a read, found {refused:?}"
                );
                return None;
            }
        };
        let mut running = Vec::with_capacity(listed.len());
        for branch in &listed {
            let held = match branch.inspected().await {
                Ok(held) => held,
                Err(refused) => {
                    assert!(
                        matches!(refused.current_context(), BranchStateReadError::Ended),
                        "only an ending branch refuses a read, found {refused:?}"
                    );
                    return None;
                }
            };
            let rows = held
                .waiting_records()
                .assured("a branch of a correlator holds waiting records");
            let mut orders = Vec::with_capacity(rows.len());
            for waiting in &rows {
                let Some(RuntimeValue::String(order)) = row_value(waiting, "order_id") else {
                    panic!("a waiting order carries its order number");
                };
                orders.push(order);
            }
            running.push(RunningBranch {
                key: branch.key.clone(),
                orders,
            });
        }
        running.sort_unstable_by(|one, other| one.key_text().cmp(&other.key_text()));
        Some(running)
    }

    /// Waits until the unit runs exactly the branches `expected`, in the order of their keys.
    async fn until_it_runs(&self, expected: &[RunningBranch]) {
        let mut seen = None;
        let reached = timeout(WAIT, async {
            loop {
                seen = self.branches().await;
                if seen.as_deref() == Some(expected) {
                    return;
                }
                sleep(LOOK_AGAIN).await;
            }
        })
        .await;
        assert!(
            reached.is_ok(),
            "the unit runs {seen:?} instead of {expected:?}"
        );
    }

    async fn stop(self) {
        self.shutdown.send_replace(true);
        timeout(WAIT, self.task)
            .await
            .assured("the unit stops")
            .assured("the unit's task does not panic");
    }
}

/// A server can start the unit it takes over before it knows which branches still exist. The time
/// of both orders passed long ago, yet neither leaves, because a branch may have ended since its
/// last copy was saved. Then the partition's list arrives, from an owner that also just took over.
/// The copy it went on from was made before beta began, so the list names acme alone. Acme's order
/// leaves once. Beta ends and is reported as lost, its order never leaves, and its copy is taken
/// back.
#[nervix_primitives::test]
async fn overdue_orders_leave_a_unit_that_takes_over_only_once_a_list_names_their_branch() {
    let mut server = TakingOver::new(
        Duration::from_secs(10),
        Duration::from_secs(3_600),
        &[
            LeftBranch {
                tenant: "acme",
                incarnation: 3,
                order: "A-1",
            },
            LeftBranch {
                tenant: "beta",
                incarnation: 4,
                order: "B-1",
            },
        ],
    )
    .await;
    let partition = server.partition();
    let unit = server.start();

    let restored = [
        RunningBranch::of("acme", &["A-1"]),
        RunningBranch::of("beta", &["B-1"]),
    ];
    unit.until_it_runs(&restored).await;
    server.releases_nothing().await;
    unit.until_it_runs(&restored).await;

    let acme = string_branch_key("tenant", "acme");
    let listed = acme.clone().assured("acme is a tenant");
    let took_over = recovered_table_start(3, server.now());
    partition.replace_recovered(took_over, 3, [(listed, 3)]);
    assert_eq!(server.next_unpaid().await, (acme, "A-1".to_owned()));
    unit.until_it_runs(&[RunningBranch::of("acme", &[])]).await;
    server.until_it_saved_nothing("beta").await;
    server.releases_nothing().await;
    assert_eq!(
        lost_branches_of(&server.runtime, &server.template.owner.node),
        Some(1),
        "the order of beta is gone, and nobody ended beta"
    );

    unit.stop().await;
    assert!(
        server.saved_nothing("acme"),
        "an order that left its branch does not come back"
    );
    server.stop().await;
}

/// A unit that stops in order cuts the orders that wait in it, and their source sends them again.
/// It takes their copies back as it ends, so the unit that starts next does not hold them too.
#[nervix_primitives::test]
async fn a_unit_that_stopped_in_order_leaves_no_order_for_the_next_one() {
    let mut server = TakingOver::new(
        Duration::from_secs(3_600),
        Duration::ZERO,
        &[LeftBranch {
            tenant: "acme",
            incarnation: 3,
            order: "A-1",
        }],
    )
    .await;
    let partition = server.partition();
    let acme = string_branch_key("tenant", "acme").assured("acme is a tenant");
    partition.replace(1, [(acme, 3)]);

    let unit = server.start();
    unit.until_it_runs(&[RunningBranch::of("acme", &["A-1"])])
        .await;
    unit.stop().await;
    assert!(server.saved_nothing("acme"));

    let next = server.start();
    next.until_it_runs(&[RunningBranch::of("acme", &[])]).await;
    next.stop().await;
    server.releases_nothing().await;
    server.stop().await;
}

/// An enforced stop ends the domain at once and leaves the last copy of every branch. The branches
/// end by themselves as the domain's clock stops, before anything tells their unit to stop, and must
/// not empty their copies then. The order they held waits again once the domain runs. A stop that
/// completed cuts the order instead.
#[nervix_primitives::test]
async fn only_an_enforced_stop_leaves_the_orders_of_the_last_copy() {
    let enforced = StopEnding::Enforced {
        by: StopRequestId::Operator(
            CommandExecutionReference::parse("operator-stop").assured("the reference is valid"),
        ),
    };
    let cut: &[&str] = &[];
    for (ending, left) in [(StopEnding::Completed, cut), (enforced, &["A-1"])] {
        let server = TakingOver::new(
            Duration::from_secs(3_600),
            Duration::ZERO,
            &[LeftBranch {
                tenant: "acme",
                incarnation: 3,
                order: "A-1",
            }],
        )
        .await;
        let partition = server.partition();
        let acme = string_branch_key("tenant", "acme").assured("acme is a tenant");
        partition.replace(1, [(acme, 3)]);
        let unit = server.start();
        unit.until_it_runs(&[RunningBranch::of("acme", &["A-1"])])
            .await;

        let case = format!("{ending:?}");
        end_test_domain_stop(&server.runtime, &server.domain, ending);
        unit.stop().await;
        assert_eq!(server.saved_nothing("acme"), left.is_empty(), "{case}");

        let mut started = unpaced_domain_state(server.domain.as_str());
        started.start_version = 1;
        server
            .runtime
            .sync_domains(&BTreeMap::from([(server.domain.clone(), started)]));
        let next = server.start();
        next.until_it_runs(&[RunningBranch::of("acme", left)]).await;
        next.stop().await;
        server.stop().await;
    }
}
