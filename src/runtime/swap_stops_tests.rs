//! The holds and the stops of an entity swap, at their owner.
//!
//! Layer: test harness.
//! - **Owns.** Tests that the pass goes through every stage of its order on each node, and keeps
//!   back what other nodes route to the readers it replaces. Tests that a swap holds reads of its
//!   relays' state back only while that state changes hands. Tests that a swap lets out each row
//!   its parts, their error arms and the relays that leave still hold exactly once, also when it
//!   fails and is tried again, when a reader keeps it from finishing, when it takes the partition
//!   of their branches from an owner that is gone, while that partition moves elsewhere, and when
//!   this node and the node of a reader have not both heard from each other since this one was
//!   frozen. Tests that a try that fails gives up the routes to a lost relay owner, so the next one
//!   gets through.
//! - **Depends on.** The production swap, the order the registry decides for it, the swap fault
//!   injection, authenticated loopback transports and the runtime's test fixtures.
//! - **Must not know.** Control-plane orchestration, or how a part finishes the work it holds.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{net::SocketAddr, time::Duration};

use nervix_execution::Executor;
use nervix_interconnect::{Envelope, HealthProbeAnswer, TransportOptions};
use nervix_models::{
    AckMode, ClusterNodeIncarnation, DomainNodeRef, Model, NodeParametrization, NodeSchedule,
    OwnershipStateRecoveryOutcome, OwnershipTransition, RelayParametrization, RemoteAckOutcome,
    ScheduledDomain,
};
use nervix_primitives::{
    task::JoinHandle,
    time::{sleep, timeout},
};

use super::*;
use crate::{
    application::test_fixtures::TestCertificateAuthority,
    registry::{StateLeftBehind, SwapStopOrder},
    runtime::{
        parametrizer_partition::TestBranchPartition,
        test_fixtures::{
            RestingOwner, connect_transports,
            node_worker_stack::on_a_node_worker_stack,
            receiver_run::{ReceiverRun, resolve_outcomes},
            running_domain::{
                node_running, node_running_over, relay_services, resolved_by_tenant,
                swap_running_domain,
            },
            scheduled_domains::single_partition_nodes,
        },
    },
    runtime_ack::{AckCompletion, AckOutcome, AckSet},
    runtime_schema::{RuntimeValue, test_runtime_row},
};

/// How long a test waits for what has to happen. Only a hang takes this long.
const PATIENCE: Duration = Duration::from_secs(120);

/// Every relay of [`Layout::schedule`].
const RELAYS: [&str; 5] = ["incoming", "between", "outgoing", "failed", "spare"];

/// Both junctions of [`Layout::schedule`], in the order rows pass them.
const JUNCTIONS: [&str; 2] = ["first", "second"];

/// The lifetime of the one branch, for a test whose partition has an owner on another node.
const INCARNATION: u64 = 3;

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
    junctions_on: &'static str,
    /// The relays and junctions that are not with the others.
    apart: &'static [Apart],
    /// The node that was thought to be gone and that the cluster took the others from.
    taken_from: Option<&'static str>,
    /// The node that owns the one partition of `by_tenant`, where the relays and junctions run once
    /// for each tenant.
    partition_on: Option<&'static str>,
}

/// A relay or junction that runs on another node than the rest.
#[derive(Debug, Clone, Copy)]
struct Apart {
    part: &'static str,
    node: &'static str,
    /// The node that is gone and that the cluster took the part from.
    taken_from: Option<&'static str>,
}

impl Apart {
    const fn on(node: &'static str, part: &'static str) -> Self {
        Self {
            part,
            node,
            taken_from: None,
        }
    }
}

impl Layout {
    fn on_node_1(mode: AckMode) -> Self {
        Self {
            mode,
            first_reads_spare: false,
            second_reads_spare: false,
            relays_on: "node-1",
            junctions_on: "node-1",
            apart: &[],
            taken_from: None,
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
            nodes.extend(single_partition_nodes(owner));
        }
        for (relay, name) in relays.into_iter().zip(RELAYS) {
            nodes.push(self.place(relay, name, self.relays_on));
        }
        for (junction, name) in scheduled_statements(&[&first, &second])
            .into_iter()
            .zip(JUNCTIONS)
        {
            nodes.push(self.place(junction, name, self.junctions_on));
        }
        ScheduledDomain::new(domain.clone(), nodes, Vec::new())
    }

    /// `part`, the relay or junction `name`, running where the layout has it: on `with_the_others`
    /// unless it is apart from them. It runs once for each tenant where the layout says so.
    fn place(self, mut part: NodeSchedule, name: &str, with_the_others: &str) -> NodeSchedule {
        if self.partition_on.is_some() {
            let by_tenant = named::<ParametrizerName>("by_tenant");
            match part.node.config.as_mut() {
                Model::Relay(relay) => {
                    relay.parametrization = RelayParametrization::parametrized_by(by_tenant);
                }
                Model::Junction(junction) => {
                    junction.parametrized_by = NodeParametrization::parametrized_by(by_tenant);
                }
                other => panic!("the fixture runs no {other:?} for a tenant"),
            }
            part = part.with_resolved_parametrization(Some(resolved_by_tenant()));
        }
        let (node, taken_from) = match self.apart.iter().find(|apart| apart.part == name) {
            Some(apart) => (cluster_node(apart.node), apart.taken_from),
            None => (cluster_node(with_the_others), self.taken_from),
        };
        let mut placed = part.placed_on(Some(node.clone()), vec![node.clone()]);
        if let Some(lost) = taken_from {
            for unit in placed.placement.units.values_mut() {
                unit.ownership_transition = Some(OwnershipTransition {
                    id: "taken-from-a-lost-node".into(),
                    source: cluster_node(lost),
                    destination: node.clone(),
                    state_recovery: OwnershipStateRecoveryOutcome::Unverified,
                    resets: Vec::new(),
                });
            }
        }
        placed
    }

    /// The branch of every row the tests send.
    fn branch(self) -> Option<BranchKey> {
        self.partition_on?;
        string_branch_key("tenant", "acme")
    }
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
        relay_owners: execution.relay_unit_owners.len(),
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
    let runtime = node_running("node-1", &domain, scheduled.clone()).await;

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
        state_left_behind: StateLeftBehind::default(),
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
    let mut fenced_routes = Vec::new();
    let mut journal =
        EntitySwapJournal::new(None, crate::runtime::relay_readers::KeptReaders::default());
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
            &mut fenced_routes,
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
        let services = relay_services(&runtime, &domain, relay);
        if services.fanout.dispatch_gate().is_closed() {
            held.push(relay);
        }
        if services.fanout.shared().gates().arrivals().is_closed() {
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
        if relay_services(runtime, domain, relay).holds_state_reads(Unit::SINGLE) {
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
    /// The cluster has given node-3 every part of this node, which was thought to be gone.
    LosesEverythingHere,
    /// Both junctions stop and start again where they run, and this node takes over the partition
    /// of their branches.
    ReplacesBothJunctionsAndTakesThePartition,
    /// The first junction stops and starts again, and this node takes over the partition. The relay
    /// `failed`, into which only that junction writes, goes to node-3.
    ReplacesTheFirstJunctionAndTakesThePartition,
    /// The last relay comes here from node-2, which is gone, and the first junction stops and
    /// starts again.
    TakesTheLastRelayAndReplacesTheFirstJunction,
    /// The last relay comes here from node-2, which is gone, and the junction that writes into it
    /// stops and starts again.
    TakesTheLastRelayAndReplacesTheSecondJunction,
    /// The last relay comes here from node-2, which is gone, and the one between the junctions goes
    /// to node-3.
    TakesTheLastRelayAndGivesTheMiddleOneAway,
    /// The error relay `failed` comes here from node-2, which is gone, and the first junction
    /// stops and starts again.
    TakesTheErrorRelayAndReplacesTheFirstJunction,
    /// The last relay moves from dead node-2 to live node-3, and the junction that writes into it
    /// stops and starts again on node-1.
    MovesTheLastRelayToNode3AndReplacesTheSecondJunction,
}

impl Change {
    const LAST_RELAY_TAKEN_OVER: Apart = Apart {
        part: "outgoing",
        node: "node-1",
        taken_from: Some("node-2"),
    };
    const LAST_RELAY_MOVED_TO_NODE_3: Apart = Apart {
        part: "outgoing",
        node: "node-3",
        taken_from: Some("node-2"),
    };
    const ERROR_RELAY_TAKEN_OVER: Apart = Apart {
        part: "failed",
        node: "node-1",
        taken_from: Some("node-2"),
    };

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
            Self::LosesEverythingHere => Layout {
                relays_on: "node-3",
                junctions_on: "node-3",
                taken_from: Some("node-1"),
                partition_on: running.partition_on.and(Some("node-3")),
                ..running
            },
            Self::ReplacesBothJunctionsAndTakesThePartition => Layout {
                first_reads_spare: true,
                second_reads_spare: true,
                partition_on: Some("node-1"),
                ..running
            },
            Self::ReplacesTheFirstJunctionAndTakesThePartition => Layout {
                first_reads_spare: true,
                apart: const { &[Apart::on("node-3", "failed")] },
                partition_on: Some("node-1"),
                ..running
            },
            Self::TakesTheLastRelayAndReplacesTheFirstJunction => Layout {
                first_reads_spare: true,
                apart: const { &[Self::LAST_RELAY_TAKEN_OVER] },
                ..running
            },
            Self::TakesTheLastRelayAndReplacesTheSecondJunction => Layout {
                second_reads_spare: true,
                apart: const { &[Self::LAST_RELAY_TAKEN_OVER] },
                ..running
            },
            Self::TakesTheLastRelayAndGivesTheMiddleOneAway => Layout {
                apart: const { &[Self::LAST_RELAY_TAKEN_OVER, Apart::on("node-3", "between")] },
                ..running
            },
            Self::TakesTheErrorRelayAndReplacesTheFirstJunction => Layout {
                first_reads_spare: true,
                apart: const { &[Self::ERROR_RELAY_TAKEN_OVER] },
                ..running
            },
            Self::MovesTheLastRelayToNode3AndReplacesTheSecondJunction => Layout {
                second_reads_spare: true,
                apart: const { &[Self::LAST_RELAY_MOVED_TO_NODE_3] },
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

    /// Starts the junctions once for each tenant. The owner of the partition has left the cluster.
    /// This node has no table naming the tenant yet, and has the list the cluster recovered for the
    /// next owner, which names the tenant of every row the tests send.
    async fn start_with_a_lost_partition_owner() -> Self {
        let junctions = Self::start_as(Layout {
            partition_on: Some("node-2"),
            ..Layout::on_node_1(AckMode::Attached)
        })
        .await;
        junctions.lose_every_other_node();
        let branch = junctions.layout.branch().assured("each row has a tenant");
        junctions.keep_recovered_list(branch);
        junctions
    }

    /// What this node keeps of the partition of `by_tenant`.
    fn partition(&self) -> TestBranchPartition {
        let partition = DomainNodeUnitRef::new(
            DomainNodeRef::node_in(
                self.domain.clone(),
                ModelKind::Parametrizer,
                named::<ModelName>("by_tenant"),
            ),
            Unit::SINGLE,
        );
        let service = self
            .runtime
            .inner
            .parametrizer_partitions
            .get(&partition)
            .assured("the fixture's schedule installs the partition of its parametrizer");
        TestBranchPartition { service }
    }

    /// Has a planned move take the partition, whose owner runs here, as far as the copy of its
    /// list. From then on the owner answers nobody until the move ends. The list names the tenant
    /// of every row the tests send.
    async fn copy_the_partition_for_a_move(&self) -> RestingOwner {
        let branch = self.layout.branch().assured("each row has a tenant");
        self.partition().place(&branch, self.now()).await;
        RestingOwner::copied_from(&self.runtime, &self.domain, &named("by_tenant")).await
    }

    /// The time of the domain, which runs unpaced.
    fn now(&self) -> Timestamp {
        self.runtime
            .bind_domain_clock(&self.domain)
            .assured("the running domain has its clock")
            .snapshot()
            .assured("the clock of a running domain can be read")
            .now()
    }

    /// Leaves this node the list of a partition with only `branch` in it, as a failover does for
    /// the next owner.
    fn keep_recovered_list(&self, branch: BranchKey) {
        let placement = self
            .runtime
            .owner_state_placement_for_unit(
                &self.domain,
                RuntimeStateKind::BranchLru,
                ModelKind::Parametrizer,
                named::<ModelName>("by_tenant"),
                Unit::SINGLE,
                None,
            )
            .assured("the fixture's schedule places the list of its partition");
        let entry = BranchSnapshotEntry {
            key: Some(branch),
            last_ingestion: self.now(),
            incarnation: INCARNATION,
            wasm: nervix_models::BranchWasmStates::none(),
            claimed_in: None,
        };
        let list = PersistedRuntimeStateEntry {
            lineage: CheckpointLineage::new(0),
            lsm: 1,
            payload: encode_branch_lru_snapshot(&[entry], None)
                .assured("a list of one branch encodes"),
        };
        self.runtime
            .persist_branch_lru_snapshot(placement, list)
            .assured("no later list of the partition is here");
    }

    async fn start_as(layout: Layout) -> Self {
        let domain = domain("default");
        let runtime = node_running("node-1", &domain, layout.schedule(&domain)).await;
        Self::running(runtime, domain, layout)
    }

    /// Starts the relays and the first junction, once for each tenant where `partition_on` owns the
    /// partition of their branches. The second junction, which reads the relay `between`, runs on
    /// node-2, and the test takes in what reaches that node. This node has heard from node-2 and
    /// from no other node.
    async fn start_with_a_reader_on_another_node(
        partition_on: Option<&'static str>,
    ) -> (Self, ReceiverRun) {
        let layout = Layout {
            apart: const { &[Apart::on("node-2", "second")] },
            partition_on,
            ..Layout::on_node_1(AckMode::Attached)
        };
        let authority = TestCertificateAuthority::generate();
        let connected = |node: &'static str| {
            let authority = &authority;
            async move {
                authority
                    .interconnect_at(
                        "test",
                        &cluster_node(node),
                        SocketAddr::from(([127, 0, 0, 1], 0)),
                        TransportOptions::default(),
                        Executor::default(),
                    )
                    .await
            }
        };
        let (here, outcomes) = connected("node-1").await;
        let (transport, received) = connected("node-2").await;
        connect_transports(&here, &transport);
        here.replace_live_nodes(&BTreeSet::from([
            here.node_id().clone(),
            transport.node_id().clone(),
        ]));
        let domain = domain("default");
        let scheduled = layout.schedule(&domain);
        let runtime = node_running_over(Runtime::default(), here, &domain, scheduled).await;
        resolve_outcomes(&runtime, outcomes);
        let reader = ReceiverRun {
            transport,
            received,
        };
        let junctions = Self::running(runtime, domain, layout);
        if let Some(branch) = layout.branch() {
            junctions.partition().place(&branch, junctions.now()).await;
        }
        (junctions, reader)
    }

    /// The junctions that `runtime`, node-1's, runs in `domain` as `layout` says.
    fn running(runtime: Runtime, domain: DomainName, layout: Layout) -> Self {
        let outgoing = relay_services(&runtime, &domain, "outgoing")
            .fanout
            .register_reader(&test_reader("test_outgoing"), AckMode::Attached);
        let failed = relay_services(&runtime, &domain, "failed")
            .fanout
            .register_reader(&test_reader("test_failed"), AckMode::Attached);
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

    /// What this node sends other nodes with.
    fn dispatcher(&self) -> StdArc<RemoteDispatcher> {
        self.runtime
            .inner
            .remote_dispatcher
            .load_full()
            .assured("the fixture attached the node to its cluster")
    }

    /// Has the cluster take every node but this one for gone.
    fn lose_every_other_node(&self) {
        self.dispatcher()
            .interconnect
            .replace_live_nodes(&BTreeSet::from([self.local_node.clone()]));
    }

    /// Has this node wake up after it was frozen. It takes every other node for gone until it hears
    /// from that node again. The node of `reader` is still a member of the cluster, and the first
    /// probe of it failed.
    fn wake_up_alone(&self, reader: &ReceiverRun) {
        let member = reader.transport.node_id();
        let run = Some(ClusterNodeIncarnation::new(1));
        let cluster = &self.dispatcher().cluster;
        cluster.follow_member_runs(&BTreeMap::from([(member.clone(), run)]));
        cluster.record_run_probe(member, run, &HealthProbeAnswer::Failed, Instant::now());
        self.lose_every_other_node();
    }

    /// Has this node hear from the node of `reader` again.
    fn hear_from(&self, reader: &ReceiverRun) {
        let interconnect = &self.dispatcher().interconnect;
        let node = reader.transport.node_id().clone();
        interconnect.replace_live_nodes(&BTreeSet::from([self.local_node.clone(), node]));
        connect_transports(interconnect, &reader.transport);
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
        let services = relay_services(&self.runtime, &self.domain, relay);
        let taken = self
            .runtime
            .ingest_stream_boundary_message(&self.domain, &named(relay), &services, &row.batch)
            .await;
        assert!(
            taken.is_ok(),
            "the owner of a running relay takes every row"
        );
        row.sender.ack_success();
        row.completion
    }

    /// Sends rows to `relay`, whose reader takes no more of them, until every place in it is taken.
    /// They are numbered from `first` on, and the answer is the number after the last of them.
    ///
    /// The clock of a test that calls this moves only once nothing else does, so between two rows
    /// each one before is as far as it gets.
    async fn fill(&self, relay: &str, first: i64, completions: &mut Vec<AckCompletion>) -> i64 {
        let services = relay_services(&self.runtime, &self.domain, relay);
        let bound = services
            .bind_part(&self.layout.branch(), None)
            .assured("the relay has a part for the branch");
        let mut next = first;
        loop {
            sleep(Duration::from_millis(1)).await;
            let usage = bound.part().usage();
            if usage.taken == usage.capacity.get() {
                return next;
            }
            completions.push(self.send(relay, next).await);
            next += 1;
        }
    }

    /// Hands the row `seq` to the readers of `relay` here as the owner of the relay on another node
    /// does, on a task of its own. Returns `(entered, completed)`: `entered` resolves once the row
    /// has entered the relay here, and `completed` answers whether its source got an ACK.
    ///
    /// An owner gives a row its acknowledgements only on its way to an attached reader.
    fn route(
        &self,
        relay: &str,
        seq: i64,
    ) -> (
        nervix_primitives::sync::oneshot::Receiver<bool>,
        JoinHandle<bool>,
    ) {
        let row = self.row_for(relay, seq);
        let batch = match self.layout.mode {
            AckMode::Attached => row.batch,
            AckMode::Detached => row.batch.detached_for_consumers(),
        };
        let reader = match relay {
            "incoming" => junction("first"),
            "between" => junction("second"),
            other => panic!("unexpected routed relay {other}"),
        };
        let runtime = self.runtime.clone();
        let domain = self.domain.clone();
        let relay_name = named::<RelayName>(relay);
        let services = relay_services(&self.runtime, &self.domain, relay);
        let readers = vec![nervix_interconnect::RoutedReader {
            node: reader,
            mode: self.layout.mode,
        }];
        let (entered_tx, entered_rx) = nervix_primitives::sync::oneshot::channel();
        let handle = nervix_primitives::task::spawn(async move {
            let handed_on = RoutedTestBatch {
                runtime: &runtime,
                domain: &domain,
                relay: &relay_name,
                services: &services,
                batch: &batch,
                readers: &readers,
            }
            .enter()
            .await
            .is_ok();
            let _ = entered_tx.send(handed_on);
            if !handed_on {
                return false;
            }
            row.sender.ack_success();
            row.completion.wait().await == AckOutcome::Ack
        });
        (entered_rx, handle)
    }

    /// Waits until the two junctions have taken every row that was sent to them.
    async fn until_the_junctions_hold_every_row(&self) {
        self.until_the_reader_took_every_row_of("incoming").await;
        self.until_the_reader_took_every_row_of("between").await;
    }

    async fn until_the_reader_took_every_row_of(&self, relay: &str) {
        let services = relay_services(&self.runtime, &self.domain, relay);
        let taken = timeout(PATIENCE, async {
            while services.fanout.outstanding_work_len() > 0 {
                nervix_primitives::task::consume_budget().await;
                sleep(Duration::from_millis(1)).await;
            }
        })
        .await;
        assert!(taken.is_ok(), "a junction takes each row its relay has");
    }

    /// Swaps the domain into what `change` makes of it.
    async fn swap(&self, change: Change) -> error_stack::Result<(), RuntimeError> {
        let installed = self.layout.schedule(&self.domain);
        let desired = change.of(self.layout).schedule(&self.domain);
        let swapped = swap_running_domain(&self.runtime, &self.domain, &installed, &desired);
        timeout(PATIENCE, swapped)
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
                take_rows(batch, rows);
            }
        }
    }

    /// Takes the one batch that waits at the reader of the full relay `outgoing`. The relay then
    /// has a place left, because the batches behind it move up.
    async fn take_the_next_batch(&mut self) {
        let RelayTryRecv::Batch(batch) = self.outgoing.try_recv() else {
            panic!("the reader of a full relay has a batch waiting");
        };
        take_rows(batch, &mut self.passed);
        sleep(Duration::from_millis(1)).await;
    }

    fn holds_anything(&self) -> bool {
        for relay in RELAYS {
            let services = relay_services(&self.runtime, &self.domain, relay);
            if services.fanout.outstanding_work_len() > 0 {
                return true;
            }
        }
        for name in JUNCTIONS {
            let counters = self
                .runtime
                .node_quiesce_counters(&self.domain, junction(name));
            if counters.outstanding_work() > 0 {
                return true;
            }
        }
        false
    }

    /// Waits until this node counts nothing of the domain any more, without asking for a flush.
    async fn until_nothing_is_held(&self) {
        let emptied = timeout(PATIENCE, async {
            while self.holds_anything() {
                nervix_primitives::task::consume_budget().await;
                sleep(Duration::from_millis(1)).await;
            }
        })
        .await;
        assert!(emptied.is_ok(), "nothing stays behind here");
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

/// Adds the number of each row of `batch` to `rows`, and acknowledges the batch.
fn take_rows(batch: RelayRecordBatch, rows: &mut Vec<i64>) {
    for row in 0..batch.batch.batch().num_rows() {
        match batch.batch.value(row, "seq") {
            Ok(Some(RuntimeValue::I64(seq))) => rows.push(seq),
            other => panic!("a row of the fixture carries its number: {other:?}"),
        }
    }
    batch.ack_success();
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
fn a_swap_lets_out_each_row_its_parts_hold_once(
    #[values(
        Change::ReplacesBothJunctions,
        Change::ReplacesTheSecondJunction,
        Change::MovesEverythingAway
    )]
    change: Change,
    #[values(false, true)] fails_first: bool,
) {
    on_a_node_worker_stack(lets_out_each_row_once(change, fails_first));
}

async fn lets_out_each_row_once(change: Change, fails_first: bool) {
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
        assert_eq!(junctions.passed, passed);
        assert_eq!(junctions.refused, refused);
        junctions.until_nothing_is_held().await;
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

/// What `error` says kept a swap from going through.
fn what_kept(error: &Report<RuntimeError>) -> &ExecutionBuildError {
    match error.downcast_ref::<ExecutionBuildError>() {
        Some(kept) => kept,
        None => panic!("the swap names what kept it: {error:#}"),
    }
}

/// The reader behind `outgoing` takes nothing for longer than a hold may take. Where the relay is
/// full, the second junction cannot let its row go, so the swap gives up with
/// `ProcessorHandOnStalled` and leaves the domain running with every row; once the reader takes
/// rows again, the next try goes through. Where `outgoing` has a place left, the second junction
/// puts its row into `outgoing` and finishes, and the swap completes immediately while `outgoing`
/// keeps every unread row for its local reader without loss.
#[rstest::rstest]
#[nervix_primitives::test(start_paused = true)]
async fn a_swap_gives_up_while_a_reader_takes_nothing_and_no_row_is_lost(
    #[values(false, true)] has_a_place_left: bool,
) {
    let mut junctions = RunningJunctions::start(AckMode::Attached).await;
    let everything = running_here(&junctions.runtime, &junctions.domain);
    let mut completions = Vec::new();
    let held = junctions.fill("outgoing", 1, &mut completions).await;
    if has_a_place_left {
        junctions.take_the_next_batch().await;
    }
    completions.push(junctions.send("incoming", held).await);
    junctions.until_the_junctions_hold_every_row().await;

    let swap_began = Instant::now();
    if has_a_place_left {
        junctions
            .swap(Change::MovesEverythingAway)
            .await
            .expect("the second junction puts its row into the open place and the swap finishes");
        assert!(
            swap_began.elapsed() < junctions.runtime.entity_gate_deadline(),
            "a swap whose outgoing relay has room finishes without stalling"
        );
        junctions.take_what_came_out();
        assert_eq!(junctions.passed, Vec::from_iter(1..=held));
        assert!(junctions.refused.is_empty());
        acknowledged(completions).await;
        return;
    }

    let error = junctions
        .swap(Change::MovesEverythingAway)
        .await
        .expect_err("the last relay lets nothing through");
    let gave_up_after = swap_began.elapsed();
    assert!(
        gave_up_after < junctions.runtime.entity_gate_deadline() + Duration::from_secs(1),
        "what the relay did before it got stuck gives the swap no more time: {gave_up_after:?}"
    );
    assert!(matches!(
        what_kept(&error),
        ExecutionBuildError::ProcessorHandOnStalled { node, relay }
            if *node == junction("second") && relay.as_str() == "outgoing"
    ));
    assert_eq!(
        running_here(&junctions.runtime, &junctions.domain),
        everything
    );
    junctions.flush_until_empty().await;
    assert_eq!(junctions.passed, Vec::from_iter(1..=held));

    let last = held + 1;
    completions.push(junctions.send("incoming", last).await);
    junctions.until_the_junctions_hold_every_row().await;
    junctions
        .swap(Change::MovesEverythingAway)
        .await
        .expect("the reader has room again");
    junctions.take_what_came_out();
    assert_eq!(junctions.passed, Vec::from_iter(1..=last));
    assert!(junctions.refused.is_empty());
    acknowledged(completions).await;
}

/// The owner of the last relay is gone. The second junction, which stays, waits for it with a row
/// while the relay in front of it fills up. The swap that gives the last relay its next owner
/// arms deferred lost-owner handoff up front, so the second junction hands its waiting rows over
/// to the relay's services and unblocks immediately. The swap finishes on the first try within
/// normal time, and every row — including the one that waited for the lost owner — reaches the
/// replacement owner once and is acknowledged.
#[rstest::rstest]
#[nervix_primitives::test(start_paused = true)]
async fn a_swap_behind_a_lost_relay_owner_delivers_the_waiting_row_once_without_failing(
    #[values(
        Change::TakesTheLastRelayAndReplacesTheFirstJunction,
        Change::TakesTheLastRelayAndGivesTheMiddleOneAway
    )]
    change: Change,
) {
    let mut junctions = RunningJunctions::start_as(Layout {
        apart: const { &[Apart::on("node-2", "outgoing")] },
        ..Layout::on_node_1(AckMode::Attached)
    })
    .await;
    junctions.lose_every_other_node();
    let waits_for_the_lost_owner = junctions.send("between", 1).await;
    let mut completions = vec![waits_for_the_lost_owner];
    let mut passed = vec![1];
    let replaces_the_first = change == Change::TakesTheLastRelayAndReplacesTheFirstJunction;
    if replaces_the_first {
        completions.push(junctions.send("incoming", 2).await);
        passed.push(2);
    }
    junctions.until_the_junctions_hold_every_row().await;
    let second = junctions
        .runtime
        .node_quiesce_counters(&junctions.domain, junction("second"));
    junctions
        .runtime
        .inner
        .force_flush_by_domain
        .get(&junctions.domain)
        .assured("a running domain has its flushes")
        .request_for_units(&[second]);
    let next = junctions.fill("between", 3, &mut completions).await;
    passed.extend(3..next);

    let swap_began = Instant::now();
    junctions
        .swap(change)
        .await
        .expect("lost-owner handoff unblocks the staying junction on the first try");
    assert!(
        swap_began.elapsed() < junctions.runtime.entity_gate_deadline(),
        "the swap finishes without waiting for the gate deadline: {:?}",
        swap_began.elapsed()
    );

    junctions.flush_until_empty().await;
    junctions.passed.sort_unstable();
    passed.sort_unstable();
    assert_eq!(junctions.passed, passed);
    assert!(junctions.refused.is_empty());
    acknowledged(completions).await;
}

/// The owner of the last relay is gone, and the swap that gives the relay its next owner replaces
/// the junction that writes into it. Before the swap ends that junction it has the junction send
/// its row, which hands off to the relay's services on this node until the swap publishes the
/// replacement owner. The swap finishes on the first try, the row arrives once ahead of later
/// post-swap rows, and nothing is refused.
#[nervix_primitives::test(start_paused = true)]
async fn a_junction_a_swap_replaces_delivers_its_row_to_the_next_relay_owner() {
    let mut junctions = RunningJunctions::start_as(Layout {
        apart: const { &[Apart::on("node-2", "outgoing")] },
        ..Layout::on_node_1(AckMode::Attached)
    })
    .await;
    junctions.lose_every_other_node();
    let finds_no_owner = junctions.send("between", 1).await;
    junctions.until_the_junctions_hold_every_row().await;

    let change = Change::TakesTheLastRelayAndReplacesTheSecondJunction;
    let swap_began = Instant::now();
    junctions
        .swap(change)
        .await
        .expect("lost-owner handoff unblocks the replaced junction on the first try");
    assert!(
        swap_began.elapsed() < junctions.runtime.entity_gate_deadline(),
        "the swap finishes without waiting for the gate deadline: {:?}",
        swap_began.elapsed()
    );

    let reaches_the_next_owner = junctions.send("between", 2).await;
    junctions.flush_until_empty().await;
    assert_eq!(junctions.passed, [1, 2]);
    assert!(junctions.refused.is_empty());
    acknowledged(vec![finds_no_owner, reaches_the_next_owner]).await;
}

/// The owner of the error relay `failed` is gone. The first junction collects an evaluation-error
/// row whose error arm writes into `failed`. Replacing that junction together with moving `failed`
/// off the dead owner hands the error row to the replacement owner once on the first try.
#[nervix_primitives::test(start_paused = true)]
async fn a_swapped_junctions_error_arm_delivers_its_row_to_the_next_relay_owner() {
    let mut junctions = RunningJunctions::start_as(Layout {
        apart: const { &[Apart::on("node-2", "failed")] },
        ..Layout::on_node_1(AckMode::Attached)
    })
    .await;
    junctions.lose_every_other_node();
    let error_row = junctions.send("incoming", 0).await;
    junctions.until_the_junctions_hold_every_row().await;

    let swap_began = Instant::now();
    junctions
        .swap(Change::TakesTheErrorRelayAndReplacesTheFirstJunction)
        .await
        .expect("error-arm rows for a lost owner hand off on the first try");
    assert!(
        swap_began.elapsed() < junctions.runtime.entity_gate_deadline(),
        "the swap finishes without waiting for the gate deadline: {:?}",
        swap_began.elapsed()
    );

    junctions.flush_until_empty().await;
    assert!(junctions.passed.is_empty());
    assert_eq!(junctions.refused, [0]);
    acknowledged(vec![error_row]).await;
}

/// If a forced-recovery swap fails after a replaced junction handed its row off from a dead relay
/// owner, the rollback keeps the row safely held (counted by `STOP` and never refused). When the
/// retry succeeds and publishes the replacement owner, the held row arrives once ahead of later
/// rows and `STOP` sees nothing left in motion.
#[nervix_primitives::test(start_paused = true)]
async fn a_failed_swap_keeps_rows_handed_off_from_a_lost_relay_owner_for_the_next_try() {
    let mut junctions = RunningJunctions::start_as(Layout {
        apart: const { &[Apart::on("node-2", "outgoing")] },
        ..Layout::on_node_1(AckMode::Attached)
    })
    .await;
    junctions.lose_every_other_node();
    let held_across_failure = junctions.send("between", 1).await;
    junctions.until_the_junctions_hold_every_row().await;

    let faults = &junctions.runtime.inner.fault_injection;
    faults.fail_entity_swaps_while_replacing_on(
        &junctions.local_node,
        &junctions.domain,
        junction("second"),
    );
    let change = Change::TakesTheLastRelayAndReplacesTheSecondJunction;
    let error = junctions
        .swap(change)
        .await
        .expect_err("the injected failure aborts the first try");
    assert!(
        format!("{error:#}").ends_with("injected entity-level schedule apply failure"),
        "unexpected failure reason: {error:#}"
    );
    faults.clear_entity_swap_failures_on(&junctions.local_node, &junctions.domain);

    // While rolled back, the deferred row is counted in the relay's transit and in STOP's view,
    // and its acknowledgement has not been refused.
    assert!(
        relay_services(&junctions.runtime, &junctions.domain, "outgoing")
            .fanout
            .outstanding_work_len()
            >= 1,
        "deferred batches stay counted in relay transit across a failed swap"
    );
    let stop_view = junctions.runtime.observe_stopping_domain(&junctions.domain);
    assert!(
        stop_view.moving(),
        "STOP observes deferred batches as work in motion while rolled back: {stop_view:?}"
    );

    let after_retry = junctions.send("between", 2).await;
    junctions.until_the_junctions_hold_every_row().await;
    junctions
        .swap(change)
        .await
        .expect("the retry publishes the new owner and succeeds");

    junctions.flush_until_empty().await;
    assert_eq!(junctions.passed, [1, 2]);
    assert!(junctions.refused.is_empty());
    acknowledged(vec![held_across_failure, after_retry]).await;
    let settled_stop = junctions.runtime.observe_stopping_domain(&junctions.domain);
    assert!(
        !settled_stop.moving(),
        "STOP sees no work left in motion once deferred batches drain: {settled_stop:?}"
    );
}

/// The owner of `outgoing` (`node-2`) is gone, and the swap that replaces `second` on `node-1`
/// moves `outgoing` to a live third server (`node-3`). The swap finishes immediately without
/// stalling, and the deferred row reaches `node-3` once via ingress and is acknowledged.
#[nervix_primitives::test]
async fn a_swap_that_moves_a_lost_relay_to_a_third_node_delivers_its_rows_there_once() {
    let layout = Layout {
        apart: const { &[Apart::on("node-2", "outgoing")] },
        ..Layout::on_node_1(AckMode::Attached)
    };
    let authority = TestCertificateAuthority::generate();
    let connected = |node: &'static str| {
        let authority = &authority;
        async move {
            authority
                .interconnect_at(
                    "test",
                    &cluster_node(node),
                    SocketAddr::from(([127, 0, 0, 1], 0)),
                    TransportOptions::default(),
                    Executor::default(),
                )
                .await
        }
    };
    let (here, outcomes) = connected("node-1").await;
    let (transport, received) = connected("node-3").await;
    connect_transports(&here, &transport);
    // Only node-1 and node-3 are live; node-2 (the former owner of `outgoing`) is dead.
    here.replace_live_nodes(&BTreeSet::from([
        here.node_id().clone(),
        transport.node_id().clone(),
    ]));
    transport.replace_live_nodes(&BTreeSet::from([
        here.node_id().clone(),
        transport.node_id().clone(),
    ]));
    let domain = domain("default");
    let scheduled = layout.schedule(&domain);
    let runtime = node_running_over(Runtime::default(), here, &domain, scheduled).await;
    resolve_outcomes(&runtime, outcomes);
    let mut third_node = ReceiverRun {
        transport,
        received,
    };
    let junctions = RunningJunctions::running(runtime, domain, layout);

    let held = junctions.send("between", 1).await;
    junctions.until_the_junctions_hold_every_row().await;

    let swap_began = Instant::now();
    let (swapped, taken) = futures_util::future::join(
        junctions.swap(Change::MovesTheLastRelayToNode3AndReplacesTheSecondJunction),
        third_node.admit_next_batch(),
    )
    .await;
    swapped.expect("lost-owner handoff finishes the swap on the first try");
    assert!(
        swap_began.elapsed() < junctions.runtime.entity_gate_deadline(),
        "the swap finishes without waiting for the gate deadline: {:?}",
        swap_began.elapsed()
    );
    assert_eq!(taken.relay.as_str(), "outgoing");
    let [Some(row)] = taken.acks.as_slice() else {
        panic!("the batch carries the one attached row");
    };
    third_node
        .transport
        .send(
            &junctions.local_node,
            Envelope::Ack(row.resolution(RemoteAckOutcome::Ack)),
        )
        .await
        .expect("node-3 acknowledges the handed-off row");
    acknowledged(vec![held]).await;
    assert_eq!(
        relay_services(&junctions.runtime, &junctions.domain, "outgoing")
            .fanout
            .outstanding_work_len(),
        0,
        "transit settles to zero once the third-node owner admits the deferred batch"
    );
    assert!(
        third_node.received.try_recv().is_err(),
        "the row reaches node-3 once"
    );
    third_node.stop().await;
}

/// Which node still takes the other one for gone when the node of the junctions wakes up.
#[derive(Debug, Clone, Copy)]
enum NotHeardYet {
    /// The node that wakes up has not heard from the reader's node.
    ThisNode,
    /// The reader's node has not heard from the one that wakes up.
    TheReadersNode,
    /// Neither has heard from the other, and the reader's node hears last.
    BothNodes,
}

impl NotHeardYet {
    fn by_this_node(self) -> bool {
        matches!(self, Self::ThisNode | Self::BothNodes)
    }

    fn by_the_readers_node(self) -> bool {
        matches!(self, Self::TheReadersNode | Self::BothNodes)
    }
}

/// This node was frozen, and the cluster gave every part of it to node-3. As it wakes, it applies
/// that change before it and the node of the reader behind the relay `between` list each other
/// again: this node has not heard from any other one yet, the reader's node has not heard from this
/// one, or both. The first junction lets its row go and ends, and the relay's owner, which ends as
/// well, is the row's only way to that reader. The row gets there once, as soon as both nodes list
/// each other. That also holds for the row of a tenant, whose branch this node then has in no list
/// any more: node-3 owns the partition too, and is not heard from.
#[rstest::rstest]
#[nervix_primitives::test]
async fn a_row_of_a_node_that_wakes_up_waits_until_it_and_its_readers_node_list_each_other(
    #[values(None, Some("node-1"))] partition_on: Option<&'static str>,
    #[values(
        NotHeardYet::ThisNode,
        NotHeardYet::TheReadersNode,
        NotHeardYet::BothNodes
    )]
    not_heard_yet: NotHeardYet,
) {
    let (junctions, mut reader) =
        RunningJunctions::start_with_a_reader_on_another_node(partition_on).await;
    let held = junctions.send("incoming", 1).await;
    junctions.until_the_junctions_hold_every_row().await;

    if not_heard_yet.by_this_node() {
        junctions.wake_up_alone(&reader);
    }
    if not_heard_yet.by_the_readers_node() {
        reader.lose_every_other_node();
    }
    let taken_after_a_while = async {
        if not_heard_yet.by_this_node() {
            sleep(Duration::from_millis(500)).await;
            junctions.hear_from(&reader);
        }
        if not_heard_yet.by_the_readers_node() {
            sleep(Duration::from_millis(500)).await;
            reader.hear_from(&junctions.dispatcher().interconnect);
        }
        reader.admit_next_batch().await
    };
    let (swapped, taken) = futures_util::future::join(
        junctions.swap(Change::LosesEverythingHere),
        taken_after_a_while,
    )
    .await;
    swapped.expect("nothing fails the swap");
    assert_eq!(
        running_here(&junctions.runtime, &junctions.domain),
        RunningHere {
            junctions: 0,
            relay_owners: 0,
        }
    );

    assert_eq!(taken.relay.as_str(), "between");
    assert_eq!(
        taken.key,
        BranchKey::to_remote_key(&junctions.layout.branch())
    );
    let [Some(row)] = taken.acks.as_slice() else {
        panic!("the batch carries the one row, whose source waits for its answer");
    };
    reader
        .transport
        .send(
            &junctions.local_node,
            Envelope::Ack(row.resolution(RemoteAckOutcome::Ack)),
        )
        .await
        .expect("the reader's answer reaches this node");
    acknowledged(vec![held]).await;
    assert!(
        reader.received.try_recv().is_err(),
        "the row reaches the reader once"
    );
    reader.stop().await;
}

/// The first junction stops between two holds, and may read the state of a held relay for what it
/// still has to hand on. The second one stops where the swap replaces it, while that state changes
/// hands.
#[nervix_primitives::test(start_paused = true)]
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
        for (_, delivery) in &routed {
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

    let mut completions = Vec::with_capacity(routed.len());
    for (entered, delivery) in routed {
        let handed_on = timeout(PATIENCE, entered)
            .await
            .expect("the routed row enters its relay once the swap ends")
            .expect("the routed task reports entry");
        assert!(handed_on, "nobody refuses the row at entry");
        completions.push(delivery);
    }
    // The second row starts behind the first junction, so it can come out first.
    junctions.until_the_junctions_hold_every_row().await;
    junctions.flush_until_empty().await;
    junctions.passed.sort_unstable();
    assert_eq!(junctions.passed, [1, 2]);
    assert!(junctions.refused.is_empty());
    for delivery in completions {
        let acknowledged = timeout(PATIENCE, delivery)
            .await
            .expect("the delivery ends once its row is out")
            .assured("no task of the test is aborted");
        assert!(acknowledged, "nobody refuses the row");
    }
}

/// The owner of the partition is gone, and each junction waits with a row for that owner's word
/// about the row's branch. The swap that ends both junctions also makes this node the partition's
/// next owner.
#[nervix_primitives::test]
async fn a_swap_that_takes_a_partition_from_a_lost_owner_lets_out_the_rows_its_parts_ask_about() {
    let mut junctions = RunningJunctions::start_with_a_lost_partition_owner().await;
    let completions = vec![
        junctions.send("between", 1).await,
        junctions.send("incoming", 2).await,
    ];
    junctions
        .swap(Change::ReplacesBothJunctionsAndTakesThePartition)
        .await
        .expect("nothing fails the swap");
    junctions.flush_until_empty().await;
    assert_eq!(junctions.passed, [1, 2]);
    assert!(junctions.refused.is_empty());
    acknowledged(completions).await;
}

/// A planned move has copied the list of the partition, whose owner runs here, and hasn't ended.
/// Processors read the node's own table and send no activity reports to the owner, so their rows
/// go straight on while the move lasts, and a swap replacing both junctions ends without waiting
/// for the move.
#[nervix_primitives::test(start_paused = true)]
async fn a_swap_lets_out_the_rows_that_wait_for_a_move_of_their_partition() {
    let mut junctions = RunningJunctions::start_as(Layout {
        partition_on: Some("node-1"),
        ..Layout::on_node_1(AckMode::Attached)
    })
    .await;
    let partition_move = junctions.copy_the_partition_for_a_move().await;
    let mut completions = vec![
        junctions.send("between", 1).await,
        junctions.send("incoming", 2).await,
    ];
    junctions.flush_until_empty().await;
    assert_eq!(
        junctions.passed,
        [1, 2],
        "processors keep moving rows while their partition rests for a move"
    );

    let swap_began = Instant::now();
    junctions
        .swap(Change::ReplacesBothJunctions)
        .await
        .expect("nothing fails the swap");
    assert!(
        swap_began.elapsed() < junctions.runtime.entity_gate_deadline(),
        "the swap finishes without waiting for the move"
    );

    partition_move.give_up();
    completions.push(junctions.send("incoming", 3).await);
    junctions.flush_until_empty().await;
    assert_eq!(junctions.passed, [1, 2, 3]);
    assert!(junctions.refused.is_empty());
    acknowledged(completions).await;
}

/// The second junction stays, with as many rows in front of it as its queue and its relay can take,
/// and waits for the lost owner's word about the first of them. The first junction has another row
/// to hand on to it before the swap closes the relay that leaves, so the swap waits for the rows of
/// a junction it doesn't touch.
#[nervix_primitives::test(start_paused = true)]
async fn a_swap_that_takes_a_partition_from_a_lost_owner_also_frees_a_part_it_leaves_in_place() {
    let mut junctions = RunningJunctions::start_with_a_lost_partition_owner().await;
    let mut completions = Vec::new();
    let last = junctions.fill("between", 1, &mut completions).await;
    completions.push(junctions.send("incoming", last).await);
    junctions
        .swap(Change::ReplacesTheFirstJunctionAndTakesThePartition)
        .await
        .expect("nothing fails the swap");
    junctions.flush_until_empty().await;
    assert_eq!(junctions.passed, Vec::from_iter(1..=last));
    assert!(junctions.refused.is_empty());
    acknowledged(completions).await;
}
