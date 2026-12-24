//! The holds and the stops of an entity swap, at their owner.
//!
//! Layer: test harness.
//! - **Owns.** Tests that the pass goes through every stage of its order on each node, and keeps
//!   back what other nodes route to the readers it replaces. Tests that a swap holds reads of its
//!   relays' state back only while that state changes hands. Tests that a swap lets out each row
//!   its parts, their error arms and the relays that leave still hold exactly once, also when it
//!   fails and is tried again, when a reader keeps it from finishing, and when it takes the
//!   partition of their branches from an owner that is gone.
//! - **Depends on.** The production swap, the order the registry decides for it, the swap fault
//!   injection and the runtime's test fixtures.
//! - **Must not know.** Control-plane orchestration, or how a part finishes the work it holds.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use nervix_models::{
    AckMode, DomainNodeRef, Model, NodeParametrization, NodeSchedule, RelayParametrization,
    ScheduledDomain,
};
use nervix_primitives::{
    task::JoinHandle,
    time::{sleep, timeout},
};

use super::*;
use crate::{
    registry::{ExecutionDelta, SwapStopOrder},
    runtime::{
        parametrizer_partition::TestBranchPartition,
        test_fixtures::{scheduled_single_partition, test_named_parametrization},
    },
    runtime_ack::{AckCompletion, AckOutcome, AckSet},
    runtime_schema::{RuntimeValue, test_runtime_row},
};

/// How long a test waits for what has to happen. Only a hang takes this long.
const PATIENCE: Duration = Duration::from_secs(120);

/// Every relay of [`Layout::schedule`].
const RELAYS: [&str; 5] = ["incoming", "between", "outgoing", "failed", "spare"];

fn cluster_node(name: &str) -> ClusterNodeName {
    ClusterNodeName::parse(name).assured("the test node is an identifier-shaped literal")
}

fn junction(name: &str) -> NodeRef {
    NodeRef::new(ModelKind::Junction, named::<ModelName>(name))
}

/// What tells one schedule of the two junctions from another.
#[derive(Debug, Clone, Copy)]
struct Layout {
    /// The mode in which both junctions read their relays.
    mode: AckMode,
    /// Whether each junction reads the relay `spare` as well, which nobody writes into. A junction
    /// that starts or stops doing so is replaced.
    first_reads_spare: bool,
    second_reads_spare: bool,
    relays_on: &'static str,
    /// The node of the relay `failed`, where it is not with the others.
    failed_on: Option<&'static str>,
    junctions_on: &'static str,
    /// The node that owns the one partition of `by_tenant`, where the relays and junctions run once
    /// for each tenant.
    partition_on: Option<&'static str>,
}

impl Layout {
    fn on_node_1(mode: AckMode) -> Self {
        Self {
            mode,
            first_reads_spare: false,
            second_reads_spare: false,
            relays_on: "node-1",
            failed_on: None,
            junctions_on: "node-1",
            partition_on: None,
        }
    }

    /// Rows go from `incoming` through the junction `first` to `between`, and through the junction
    /// `second` to `outgoing`. Each junction holds a row for an hour unless something makes it
    /// flush, and so does the error arm of `first`, which sends each row of zero on to `failed`.
    fn schedule(self, domain: &DomainName) -> ScheduledDomain {
        let mode = match self.mode {
            AckMode::Attached => "ATTACHED",
            AckMode::Detached => "DETACHED",
        };
        let spare = |read: bool| if read { ", spare" } else { "" };
        let first = format!(
            "CREATE JUNCTION first FROM incoming{} {mode} UNPARAMETRIZED TO between INHERIT ALL \
             WHERE 10 / input.seq > 0 FLUSH EACH 1h MAX BATCH SIZE 1MiB ON EVALUATION ERROR SEND \
             TO failed SET seq = input.seq",
            spare(self.first_reads_spare)
        );
        let second = format!(
            "CREATE JUNCTION second FROM between{} {mode} UNPARAMETRIZED TO outgoing INHERIT ALL \
             FLUSH EACH 1h MAX BATCH SIZE 1MiB",
            spare(self.second_reads_spare)
        );
        // The schema comes before the relays, and no node owns it.
        let mut nodes = test_event_relays(&RELAYS);
        let relays = nodes.split_off(1);
        if let Some(owner) = self.partition_on {
            let parametrizer = scheduled_single_partition(domain, owner);
            nodes.extend(parametrizer.schedule.nodes.into_values());
        }
        for (relay, name) in relays.into_iter().zip(RELAYS) {
            let mut node = self.relays_on;
            if name == "failed"
                && let Some(elsewhere) = self.failed_on
            {
                node = elsewhere;
            }
            nodes.push(self.place(relay, node));
        }
        for junction in scheduled_statements(&[&first, &second]) {
            nodes.push(self.place(junction, self.junctions_on));
        }
        ScheduledDomain::new(domain.clone(), nodes, Vec::new())
    }

    /// `part`, a relay or a junction, running on `node`, and once for each tenant where the layout
    /// says so.
    fn place(self, mut part: NodeSchedule, node: &str) -> NodeSchedule {
        if self.partition_on.is_some() {
            let by_tenant = named::<ParametrizerName>("by_tenant");
            match part.config.as_mut() {
                Model::Relay(relay) => {
                    relay.parametrization = RelayParametrization::parametrized_by(by_tenant);
                }
                Model::Junction(junction) => {
                    junction.parametrized_by = NodeParametrization::parametrized_by(by_tenant);
                }
                other => panic!("the fixture runs no {other:?} for a tenant"),
            }
            part = part.with_resolved_parametrization(Some(test_named_parametrization(
                "by_tenant",
                &[("tenant", ParseAsType::String)],
            )));
        }
        let node = cluster_node(node);
        part.placed_on(Some(node.clone()), vec![node])
    }

    /// The branch of every row the tests send.
    fn branch(self) -> Option<BranchKey> {
        self.partition_on?;
        string_branch_key("tenant", "acme")
    }
}

/// A runtime of node-1 that runs `scheduled`.
async fn node_1_running(domain: &DomainName, scheduled: ScheduledDomain) -> Runtime {
    let local_node = cluster_node("node-1");
    let runtime = Runtime::default();
    attach_loopback_cluster(&runtime, &local_node).await;
    runtime.sync_domains(&BTreeMap::from([(
        domain.clone(),
        unpaced_domain_state(domain.as_str()),
    )]));
    runtime
        .rebuild_domain_from_schedule(&local_node, domain, Some(scheduled), true)
        .await
        .assured("the fixture builds a running domain");
    runtime
}

fn boundary(runtime: &Runtime, domain: &DomainName, relay: &str) -> Arc<RelayBoundaryServices> {
    let execution = runtime
        .inner
        .executions
        .get(domain)
        .assured("the test domain keeps its execution installed");
    execution
        .relay_services
        .get(&named::<RelayName>(relay))
        .assured("the fixture declares the relay")
        .clone()
}

/// The parts of the test domain that node-1 runs.
#[derive(Debug, PartialEq, Eq)]
struct RunningHere {
    junctions: usize,
    relay_owners: usize,
}

fn running_here(runtime: &Runtime, domain: &DomainName) -> RunningHere {
    let execution = runtime
        .inner
        .executions
        .get(domain)
        .assured("the test domain keeps its execution installed");
    RunningHere {
        junctions: execution.node_tasks.len(),
        relay_owners: execution.relay_owner_tasks.len(),
    }
}

/// What the pass of one swap did on node-1.
#[derive(Debug, PartialEq, Eq)]
struct Pass {
    junctions_before: usize,
    junctions_after: usize,
    /// How many relays each hold took, in the order the pass engaged the holds.
    held_together: Vec<usize>,
    /// The relays held as the pass ends.
    held: Vec<&'static str>,
    /// The relays among them that keep back what other nodes route to their readers here.
    routed_held: Vec<&'static str>,
    /// The relays whose state nobody here can read as the pass ends.
    state_reads_held: Vec<&'static str>,
}

/// Runs, on node-1, the pass of a swap that replaces both junctions and holds every relay, while
/// the domain runs as `installed` says. Where the relays run on another node, the swap brings them
/// here because that node is thought to be gone.
async fn pass_over(installed: Layout) -> Pass {
    let local_node = cluster_node("node-1");
    let domain = domain("default");
    let scheduled = installed.schedule(&domain);
    let runtime = node_1_running(&domain, scheduled.clone()).await;

    let desired = Layout {
        relays_on: "node-1",
        ..installed
    }
    .schedule(&domain);
    let revision = ExecutionRevision::from_scheduled(&desired)
        .assured("the fixture schedules a complete revision");
    let entities = SortedSet::from_unsorted(vec![junction("first"), junction("second")]).into_vec();
    let relays = BTreeSet::from(RELAYS.map(named::<RelayName>));
    let held = relays.iter().cloned().collect::<Vec<_>>();
    let mut reassigned = Vec::new();
    let mut recovered = Vec::new();
    if installed.relays_on != "node-1" {
        for relay in &relays {
            reassigned.push(NodeRef::new(ModelKind::Relay, ModelName::from(relay)));
            recovered.push(relay.clone());
        }
    }
    let change = EntitySwapExecution {
        stop_order: SwapStopOrder::plan(&scheduled.schedule, &entities, &held),
        entities: entities.clone(),
        reassignments: reassigned
            .iter()
            .map(|relay| NodeUnitRef::new(relay.clone(), Unit::SINGLE))
            .collect(),
        dynamic_updates: Vec::new(),
        state_purges: BTreeMap::new(),
        gate_relays: Vec::new(),
        forced_recovery_relays: recovered,
    };
    let explicitly_replaced = entities.iter().cloned().collect::<BTreeSet<_>>();
    let targets = EntityGateTargets::Entities(entities.clone());
    let forced_recovery = ForcedRecoveryRoutes::of(&change, &revision, Some(&local_node));
    let batching_errors = runtime.parts_batching_errors_for_leaving_owners(
        &domain,
        &revision,
        &relays,
        Some(&local_node),
    );
    assert!(batching_errors.is_empty(), "no relay's owner leaves");

    let junctions_before = running_here(&runtime, &domain).junctions;
    let mut holds = Vec::new();
    let mut journal = EntitySwapJournal::new(None);
    runtime
        .hold_and_stop_upstream_first(
            &domain,
            &revision,
            SwapStops {
                change: &change,
                entities: &entities,
                explicitly_replaced: &explicitly_replaced,
                reassignments: &reassigned,
                relays: &relays,
                forced_recovery: &forced_recovery,
                batching_errors: &batching_errors,
                targets: &targets,
                local_node_id: Some(&local_node),
            },
            &mut holds,
            &mut journal,
        )
        .await
        .expect("nothing fails the pass");
    let mut held_together = Vec::with_capacity(holds.len());
    for hold in &holds {
        held_together.push(hold.gates.len());
    }
    let mut held = Vec::new();
    let mut routed_held = Vec::new();
    for relay in RELAYS {
        let services = boundary(&runtime, &domain, relay);
        if services.fanout.dispatch_gate().is_closed() {
            held.push(relay);
        }
        if services.fanout.routed_gate().is_closed() {
            routed_held.push(relay);
        }
    }
    Pass {
        junctions_before,
        junctions_after: running_here(&runtime, &domain).junctions,
        held_together,
        held,
        routed_held,
        state_reads_held: relays_holding_state_reads(&runtime, &domain),
    }
}

/// The relays of the test domain whose state nobody on node-1 can read now.
fn relays_holding_state_reads(runtime: &Runtime, domain: &DomainName) -> Vec<&'static str> {
    let mut holding = Vec::new();
    for relay in RELAYS {
        if boundary(runtime, domain, relay).holds_state_reads(Unit::SINGLE) {
            holding.push(relay);
        }
    }
    holding
}

/// Another node that ends parts goes through the same stages, and the two can wait for each other's
/// relays. So the stages stay apart here as well.
#[nervix_primitives::test]
async fn a_pass_in_which_nothing_ends_here_goes_through_the_same_stages() {
    let installed = Layout {
        junctions_on: "node-2",
        ..Layout::on_node_1(AckMode::Attached)
    };
    assert_eq!(
        pass_over(installed).await,
        Pass {
            junctions_before: 0,
            junctions_after: 0,
            // `incoming` and `spare`, then `between` and `failed`, and `outgoing` last.
            held_together: vec![2, 2, 1],
            held: RELAYS.to_vec(),
            routed_held: Vec::new(),
            state_reads_held: Vec::new(),
        }
    );
}

#[nervix_primitives::test]
async fn a_pass_keeps_routed_batches_back_before_it_stops_the_junction_that_reads_them() {
    assert_eq!(
        pass_over(Layout::on_node_1(AckMode::Attached)).await,
        Pass {
            junctions_before: 2,
            junctions_after: 0,
            // Behind the hold of a stage comes the one of what is routed to the junction it stops.
            held_together: vec![2, 1, 2, 1, 1],
            held: RELAYS.to_vec(),
            routed_held: vec!["incoming", "between"],
            state_reads_held: Vec::new(),
        }
    );
}

/// The node that kept the state of these relays is thought to be gone. A read of it would only
/// fail, so the swap holds such reads back before anything else.
#[nervix_primitives::test]
async fn a_pass_holds_back_reads_of_the_state_a_lost_node_kept_from_the_start() {
    let installed = Layout {
        relays_on: "node-2",
        ..Layout::on_node_1(AckMode::Attached)
    };
    assert_eq!(
        pass_over(installed).await,
        Pass {
            junctions_before: 2,
            junctions_after: 0,
            // The state reads of every relay come first, and then the same holds as ever.
            held_together: vec![5, 2, 1, 2, 1, 1],
            held: RELAYS.to_vec(),
            routed_held: vec!["incoming", "between"],
            state_reads_held: RELAYS.to_vec(),
        }
    );
}

/// What a swap makes of the running domain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Change {
    /// Both junctions stop and start again where they run.
    ReplacesBothJunctions,
    /// The second junction stops and starts again. Its rows reach no relay the swap holds.
    ReplacesTheSecondJunction,
    /// Another node takes over the junctions and all their relays.
    MovesEverythingAway,
    /// Both junctions stop and start again where they run, and the partition of their branches goes
    /// to another owner.
    ReplacesBothJunctionsAndMovesThePartition(&'static str),
    /// The first junction stops and starts again. The partition, and the relay `failed` into which
    /// only that junction writes, go to another node.
    ReplacesTheFirstJunctionAndMovesThePartition(&'static str),
}

impl Change {
    fn of(self, running: Layout) -> Layout {
        match self {
            Self::ReplacesBothJunctions => Layout {
                first_reads_spare: true,
                second_reads_spare: true,
                ..running
            },
            Self::ReplacesTheSecondJunction => Layout {
                second_reads_spare: true,
                ..running
            },
            Self::MovesEverythingAway => Layout {
                relays_on: "node-2",
                junctions_on: "node-2",
                ..running
            },
            Self::ReplacesBothJunctionsAndMovesThePartition(node) => Layout {
                first_reads_spare: true,
                second_reads_spare: true,
                partition_on: Some(node),
                ..running
            },
            Self::ReplacesTheFirstJunctionAndMovesThePartition(node) => Layout {
                first_reads_spare: true,
                failed_on: Some(node),
                partition_on: Some(node),
                ..running
            },
        }
    }
}

/// The two junctions running on node-1, with the test's own reader behind each relay that rows
/// leave them by.
struct RunningJunctions {
    runtime: Runtime,
    local_node: ClusterNodeName,
    domain: DomainName,
    layout: Layout,
    outgoing: RelayRuntimeFanIn,
    failed: RelayRuntimeFanIn,
    /// The rows that came out of `outgoing` so far, in the order they came.
    passed: Vec<i64>,
    /// The rows that came out of `failed` so far.
    refused: Vec<i64>,
}

/// A row on its way into a relay.
struct SentRow {
    batch: RelayRecordBatch,
    /// The share of whoever hands the row to the relay.
    sender: AckSet,
    completion: AckCompletion,
}

impl RunningJunctions {
    async fn start(mode: AckMode) -> Self {
        Self::start_as(Layout::on_node_1(mode)).await
    }

    /// Starts the junctions once for each tenant. The owner of the partition has left the cluster,
    /// and this node still has a copy of its table, which names the tenant of every row the tests
    /// send.
    async fn start_with_a_lost_partition_owner() -> Self {
        let junctions = Self::start_as(Layout {
            partition_on: Some("node-2"),
            ..Layout::on_node_1(AckMode::Attached)
        })
        .await;
        junctions
            .runtime
            .inner
            .remote_dispatcher
            .load_full()
            .assured("the fixture attached the node to its cluster")
            .interconnect
            .replace_live_nodes(&BTreeSet::from([junctions.local_node.clone()]));
        let partition = DomainNodeUnitRef::new(
            DomainNodeRef::node_in(
                junctions.domain.clone(),
                ModelKind::Parametrizer,
                named::<ModelName>("by_tenant"),
            ),
            Unit::SINGLE,
        );
        let service = junctions
            .runtime
            .inner
            .parametrizer_partitions
            .get(&partition)
            .assured("the fixture's schedule installs the partition of its parametrizer")
            .value()
            .clone();
        let branch = junctions.layout.branch().assured("each row has a tenant");
        TestBranchPartition { service }.replace(1, [(branch, 3)]);
        junctions
    }

    async fn start_as(layout: Layout) -> Self {
        let domain = domain("default");
        let runtime = node_1_running(&domain, layout.schedule(&domain)).await;
        let outgoing =
            boundary(&runtime, &domain, "outgoing").add_local_runtime_consumer(AckMode::Attached);
        let failed =
            boundary(&runtime, &domain, "failed").add_local_runtime_consumer(AckMode::Attached);
        Self {
            runtime,
            local_node: cluster_node("node-1"),
            domain,
            layout,
            outgoing,
            failed,
            passed: Vec::new(),
            refused: Vec::new(),
        }
    }

    fn row_for(&self, relay: &str, seq: i64) -> SentRow {
        let schema = self
            .runtime
            .inner
            .executions
            .get(&self.domain)
            .assured("the test domain keeps its execution installed")
            .relay_schemas
            .get(&named::<RelayName>(relay))
            .assured("the fixture declares the relay")
            .clone();
        let (sender, completion) = AckSet::root();
        let batch = RelayRecordBatch::single(
            schema,
            self.layout.branch(),
            test_runtime_row([("seq".to_string(), RuntimeValue::I64(seq))]),
            sender.clone(),
        )
        .assured("the row matches the schema of every relay here");
        SentRow {
            batch,
            sender,
            completion,
        }
    }

    /// Hands the row `seq` to the owner of `relay`, which runs here. Answers with what its source
    /// waits for.
    async fn send(&self, relay: &str, seq: i64) -> AckCompletion {
        let row = self.row_for(relay, seq);
        let taken = boundary(&self.runtime, &self.domain, relay)
            .enqueue_owner_batch(&row.batch, Unit::SINGLE)
            .await;
        assert!(
            taken.is_ok(),
            "the owner of a running relay takes every row"
        );
        row.sender.ack_success();
        row.completion
    }

    /// Hands the row `seq` to the readers of `relay` here as the owner of the relay on another node
    /// does, on a task of its own that answers whether they have it.
    ///
    /// An owner gives a row its acknowledgements only on its way to an attached reader.
    fn route(&self, relay: &str, seq: i64) -> JoinHandle<bool> {
        let row = self.row_for(relay, seq);
        let batch = match self.layout.mode {
            AckMode::Attached => row.batch,
            AckMode::Detached => row.batch.detached_for_consumers(),
        };
        let relay = boundary(&self.runtime, &self.domain, relay);
        nervix_primitives::task::spawn(async move {
            let handed_on = relay
                .inject_remote_message(Unit::SINGLE, &batch)
                .await
                .is_ok();
            if !handed_on {
                return false;
            }
            row.sender.ack_success();
            row.completion.wait().await == AckOutcome::Ack
        })
    }

    /// Waits until the two junctions have taken every row that was sent to them.
    async fn until_the_junctions_hold_every_row(&self) {
        let taken = timeout(PATIENCE, async {
            for relay in ["incoming", "between"] {
                let services = boundary(&self.runtime, &self.domain, relay);
                while services.fanout.outstanding_work_len() > 0 {
                    nervix_primitives::task::consume_budget().await;
                    sleep(Duration::from_millis(1)).await;
                }
            }
        })
        .await;
        assert!(taken.is_ok(), "a junction takes each row its relay has");
    }

    /// Swaps the domain into what `change` makes of it.
    async fn swap(&self, change: Change) -> error_stack::Result<(), RuntimeError> {
        let desired = change.of(self.layout).schedule(&self.domain);
        let ExecutionDelta::EntitySwap(swap) =
            ExecutionDelta::between(Some(&self.layout.schedule(&self.domain)), Some(&desired))
        else {
            panic!("the change swaps parts of the running domain");
        };
        let revision = ExecutionRevision::from_scheduled(&desired)
            .assured("the fixture schedules a complete revision");
        timeout(
            PATIENCE,
            self.runtime
                .swap_scheduled_nodes(&self.domain, revision, &swap),
        )
        .await
        .expect("a swap never waits for what it holds back itself")
    }

    /// Takes each row that has come out by now, and acknowledges it.
    fn take_what_came_out(&mut self) {
        for (reader, rows) in [
            (&mut self.outgoing, &mut self.passed),
            (&mut self.failed, &mut self.refused),
        ] {
            while let RelayTryRecv::Batch(batch) = reader.try_recv() {
                for row in 0..batch.batch.batch().num_rows() {
                    match batch.batch.value(row, "seq") {
                        Ok(Some(RuntimeValue::I64(seq))) => rows.push(seq),
                        other => panic!("a row of the fixture carries its number: {other:?}"),
                    }
                }
                batch.ack_success();
            }
        }
    }

    fn holds_anything(&self) -> bool {
        for relay in RELAYS {
            let services = boundary(&self.runtime, &self.domain, relay);
            if services.fanout.outstanding_work_len() > 0 {
                return true;
            }
        }
        for name in ["first", "second"] {
            let counters = self
                .runtime
                .node_quiesce_counters(&self.domain, junction(name));
            if counters.outstanding_work() > 0 {
                return true;
            }
        }
        false
    }

    /// Flushes the domain and takes what comes out, until it holds nothing any more.
    async fn flush_until_empty(&mut self) {
        let emptied = timeout(PATIENCE, async {
            loop {
                nervix_primitives::task::consume_budget().await;
                self.take_what_came_out();
                if !self.holds_anything() {
                    return;
                }
                self.runtime.force_flush_domain(&self.domain);
                sleep(Duration::from_millis(1)).await;
            }
        })
        .await;
        assert!(emptied.is_ok(), "what the domain holds comes out");
    }
}

async fn acknowledged(completions: Vec<AckCompletion>) {
    for completion in completions {
        let outcome = timeout(PATIENCE, completion.wait())
            .await
            .expect("nothing holds a share of the row any more");
        assert_eq!(outcome, AckOutcome::Ack);
    }
}

/// Each junction holds a row as the swap comes, and the error arm of the first one holds another. A
/// swap that fails at the second junction puts everything back, and more rows come in before the
/// next try.
#[rstest::rstest]
#[nervix_primitives::test]
async fn a_swap_lets_out_each_row_its_parts_hold_once(
    #[values(
        Change::ReplacesBothJunctions,
        Change::ReplacesTheSecondJunction,
        Change::MovesEverythingAway
    )]
    change: Change,
    #[values(false, true)] fails_first: bool,
) {
    let mut junctions = RunningJunctions::start(AckMode::Attached).await;
    let everything = running_here(&junctions.runtime, &junctions.domain);
    assert_eq!(
        everything,
        RunningHere {
            junctions: 2,
            relay_owners: RELAYS.len(),
        }
    );
    let mut completions = vec![
        junctions.send("between", 1).await,
        junctions.send("incoming", 2).await,
        junctions.send("incoming", 0).await,
    ];
    let mut passed = vec![1, 2];
    let mut refused = vec![0];
    junctions.until_the_junctions_hold_every_row().await;

    if fails_first {
        let faults = &junctions.runtime.inner.fault_injection;
        faults.fail_entity_swaps_while_replacing_on(
            &junctions.local_node,
            &junctions.domain,
            junction("second"),
        );
        let error = junctions
            .swap(change)
            .await
            .expect_err("the armed junction fails the swap");
        assert!(
            format!("{error:#}").ends_with("injected entity-level schedule apply failure"),
            "nothing else fails the swap: {error:#}"
        );
        faults.clear_entity_swap_failures_on(&junctions.local_node, &junctions.domain);
        assert_eq!(
            running_here(&junctions.runtime, &junctions.domain),
            everything
        );
        junctions.take_what_came_out();
        completions.push(junctions.send("incoming", 3).await);
        completions.push(junctions.send("incoming", 0).await);
        passed.push(3);
        refused.push(0);
        junctions.until_the_junctions_hold_every_row().await;
    }

    junctions
        .swap(change)
        .await
        .expect("nothing fails the swap any more");

    if change == Change::MovesEverythingAway {
        // Nobody here could hand a row on any more, so each one is out as the swap ends.
        assert_eq!(
            running_here(&junctions.runtime, &junctions.domain),
            RunningHere {
                junctions: 0,
                relay_owners: 0,
            }
        );
        junctions.take_what_came_out();
        assert!(!junctions.holds_anything(), "nothing stays behind here");
    } else {
        assert_eq!(
            running_here(&junctions.runtime, &junctions.domain),
            everything
        );
        completions.push(junctions.send("incoming", 4).await);
        passed.push(4);
        junctions.flush_until_empty().await;
    }
    assert_eq!(junctions.passed, passed);
    assert_eq!(junctions.refused, refused);
    acknowledged(completions).await;
}

/// The reader behind `outgoing` takes nothing for longer than a hold may take. The swap can't let
/// the owner of that relay go with rows in its hands, so it gives up, and the domain runs on with
/// all of them. Once the reader takes rows again, the next try goes through.
#[nervix_primitives::test(start_paused = true)]
async fn a_swap_gives_up_while_a_reader_takes_nothing_and_no_row_is_lost() {
    let mut junctions = RunningJunctions::start(AckMode::Attached).await;
    let everything = running_here(&junctions.runtime, &junctions.domain);
    let mut completions = Vec::new();
    // Two rows fill the queue of the reader, the owner of the relay has the third in its hands, and
    // the fourth waits in the relay.
    for seq in 1..=4 {
        completions.push(junctions.send("outgoing", seq).await);
    }
    completions.push(junctions.send("incoming", 5).await);
    junctions.until_the_junctions_hold_every_row().await;

    let error = junctions
        .swap(Change::MovesEverythingAway)
        .await
        .expect_err("the owner of the last relay can't hand on what it has");
    assert!(
        matches!(
            error.downcast_ref::<ExecutionBuildError>(),
            Some(ExecutionBuildError::GateFenceTimeout)
        ),
        "the swap names what kept it: {error:#}"
    );
    assert_eq!(
        running_here(&junctions.runtime, &junctions.domain),
        everything
    );
    junctions.flush_until_empty().await;
    assert_eq!(junctions.passed, [1, 2, 3, 4, 5]);

    completions.push(junctions.send("incoming", 6).await);
    junctions.until_the_junctions_hold_every_row().await;
    junctions
        .swap(Change::MovesEverythingAway)
        .await
        .expect("the reader has room again");
    junctions.take_what_came_out();
    assert_eq!(junctions.passed, [1, 2, 3, 4, 5, 6]);
    assert!(junctions.refused.is_empty());
    acknowledged(completions).await;
}

/// The first junction stops between two holds, and may read the state of a held relay for what it
/// still has to hand on. The second one stops where the swap replaces it, while that state changes
/// hands.
#[nervix_primitives::test]
async fn a_swap_holds_back_reads_of_its_relays_state_only_while_that_state_changes_hands() {
    let junctions = RunningJunctions::start(AckMode::Attached).await;
    let faults = &junctions.runtime.inner.fault_injection;
    let (local_node, domain) = (&junctions.local_node, &junctions.domain);
    faults.pause_entity_swap_while_replacing_on(local_node, domain, junction("first"));
    let look_twice = async {
        faults
            .wait_for_entity_swap_replacement_pause(local_node, domain)
            .await;
        let between_holds = relays_holding_state_reads(&junctions.runtime, domain);
        faults.release_entity_swap_replacement_pause(local_node, domain);
        faults.pause_entity_swap_while_replacing_on(local_node, domain, junction("second"));
        faults
            .wait_for_entity_swap_replacement_pause(local_node, domain)
            .await;
        let while_replacing = relays_holding_state_reads(&junctions.runtime, domain);
        faults.release_entity_swap_replacement_pause(local_node, domain);
        (between_holds, while_replacing)
    };
    let (swapped, (between_holds, while_replacing)) =
        futures_util::future::join(junctions.swap(Change::ReplacesBothJunctions), look_twice).await;
    swapped.expect("nothing fails the swap");
    assert!(between_holds.is_empty(), "{between_holds:?}");
    assert_eq!(while_replacing, ["incoming", "between", "spare"]);
    assert!(relays_holding_state_reads(&junctions.runtime, domain).is_empty());
}

/// Both junctions have stopped, and their replacements have not started yet, as the owners of their
/// relays on another node route a row to each of them.
#[rstest::rstest]
#[nervix_primitives::test]
async fn a_row_routed_here_while_its_reader_is_replaced_reaches_the_replacement(
    #[values(AckMode::Attached, AckMode::Detached)] mode: AckMode,
) {
    let mut junctions = RunningJunctions::start(mode).await;
    let faults = &junctions.runtime.inner.fault_injection;
    let (local_node, domain) = (&junctions.local_node, &junctions.domain);
    faults.pause_entity_swap_while_replacing_on(local_node, domain, junction("second"));
    let route_in_between = async {
        faults
            .wait_for_entity_swap_replacement_pause(local_node, domain)
            .await;
        assert_eq!(running_here(&junctions.runtime, domain).junctions, 0);
        let routed = vec![
            junctions.route("incoming", 1),
            junctions.route("between", 2),
        ];
        for _ in 0..16 {
            nervix_primitives::task::yield_now().await;
        }
        for delivery in &routed {
            assert!(!delivery.is_finished(), "the row waits for the swap");
        }
        faults.release_entity_swap_replacement_pause(local_node, domain);
        routed
    };
    let (swapped, routed) = futures_util::future::join(
        junctions.swap(Change::ReplacesBothJunctions),
        route_in_between,
    )
    .await;
    swapped.expect("nothing fails the swap");

    // The second row starts behind the first junction, so it can come out first.
    junctions.until_the_junctions_hold_every_row().await;
    junctions.flush_until_empty().await;
    junctions.passed.sort_unstable();
    assert_eq!(junctions.passed, [1, 2]);
    assert!(junctions.refused.is_empty());
    for delivery in routed {
        let acknowledged = timeout(PATIENCE, delivery)
            .await
            .expect("the delivery ends once its row is out")
            .assured("no task of the test is aborted");
        assert!(acknowledged, "nobody refuses the row");
    }
}

/// The owner of the partition is gone, and each junction has a row in front of it whose branch that
/// owner was to confirm. The swap that replaces both junctions also gives the partition to another
/// node, or to this one, which installs it only after the junctions have stopped.
#[rstest::rstest]
#[nervix_primitives::test]
async fn a_swap_that_takes_a_partition_from_a_lost_owner_lets_out_the_rows_in_front_of_its_parts(
    #[values("node-1", "node-3")] next_owner: &'static str,
) {
    let mut junctions = RunningJunctions::start_with_a_lost_partition_owner().await;
    let completions = vec![
        junctions.send("between", 1).await,
        junctions.send("incoming", 2).await,
    ];
    junctions
        .swap(Change::ReplacesBothJunctionsAndMovesThePartition(
            next_owner,
        ))
        .await
        .expect("nothing fails the swap");
    junctions.take_what_came_out();
    assert_eq!(junctions.passed, [1, 2]);
    acknowledged(completions).await;
}

/// The second junction stays, with as many rows in front of it as its queue and its relay can take.
/// The first one has another row to hand on to it before the swap closes the relay that leaves, so
/// the swap waits for the rows of a junction it doesn't touch.
#[nervix_primitives::test]
async fn a_swap_that_takes_a_partition_from_a_lost_owner_also_frees_a_part_it_leaves_in_place() {
    let mut junctions = RunningJunctions::start_with_a_lost_partition_owner().await;
    let mut completions = Vec::new();
    // The junction has the first row in its hands and two in its queue, the owner of the relay has
    // the fourth in its hands, and two more fill the relay.
    for seq in 1..=6 {
        completions.push(junctions.send("between", seq).await);
    }
    completions.push(junctions.send("incoming", 7).await);
    junctions
        .swap(Change::ReplacesTheFirstJunctionAndMovesThePartition(
            "node-3",
        ))
        .await
        .expect("nothing fails the swap");
    junctions.flush_until_empty().await;
    assert_eq!(junctions.passed, [1, 2, 3, 4, 5, 6, 7]);
    acknowledged(completions).await;
}
