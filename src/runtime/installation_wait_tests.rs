//! When this node waits for work in hand, and what its installations then make of a batch that waits
//! for the node's next relay route.
//!
//! Layer: test harness.
//!
//! - **Owns.** Which unit's end counts as a wait for work in hand, that overlapping waits last as
//!   long as the last of them, and that an installation on a node that is behind ends the wait of a
//!   batch that stands in its way and brings its route to one that does not.
//! - **Depends on.** The production counters, holds, stops and installations of a domain, a graph
//!   that runs on this node and a second node whose test decides what it takes in.
//! - **Must not know.** How a change is planned, or what travels with a delivery.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use futures_util::FutureExt as _;
use nervix_interconnect::TransportOptions;
use nervix_primitives::{
    task::{consume_budget, spawn},
    time::{sleep, timeout},
};

use super::*;
use crate::runtime::{
    running_graph::RunningGraph,
    test_fixtures::delivering_nodes::{DeliveringNode, ReceivingRun},
};

/// Longer than any of these installations takes, and far shorter than the five minutes after which a
/// batch gives up waiting for its relay's next route.
const INSTALLATION_BOUND: Duration = Duration::from_secs(20);

/// Whether this node waits right now for the end of something in `domain` that has work in hand.
fn waits_for_work(runtime: &Runtime, domain: &DomainName) -> bool {
    runtime
        .installation_waits_for_work(domain)
        .now_or_never()
        .is_some()
}

/// The unit of a graph node that an installation is about to end.
struct EndingUnit {
    runtime: Runtime,
    unit: DomainNodeUnitRef,
}

impl EndingUnit {
    fn of(kind: ModelKind) -> Self {
        let node = NodeRef::new(kind, named::<ModelName>("ending"));
        Self {
            runtime: Runtime::default(),
            unit: DomainNodeUnitRef::new(node.in_domain(&domain("default")), Unit::SINGLE),
        }
    }

    fn domain(&self) -> &DomainName {
        &self.unit.entity.domain
    }

    fn counters(&self) -> Arc<NodeQuiesceCounters> {
        self.runtime
            .node_quiesce_counters(self.domain(), self.unit.entity.node.clone())
    }

    /// Whether the node says that it waits for work in hand while it waits for the unit's end.
    fn has_work_in_hand(&self) -> bool {
        let waiting = self.runtime.wait_for_unit_end(&self.unit);
        assert_eq!(
            waits_for_work(&self.runtime, self.domain()),
            waiting.is_some(),
            "the node says that it waits for as long as the wait lives"
        );
        waiting.is_some()
    }

    /// Engages the hold a coordinator has on the unit while it changes the graph.
    async fn hold(&self, coordination: &nervix_models::GateOperation) {
        self.runtime
            .engage_entity_gate_operation(
                coordination,
                self.domain(),
                &[],
                &EntityGateTargets::Entities(vec![self.unit.entity.node.clone()]),
                EntityGatePurpose::OwnershipHandoff,
                EntityGateLease {
                    deadline: Instant::now() + INSTALLATION_BOUND,
                    reason: "a planned move of the unit",
                },
            )
            .await
            .expect("no relay keeps the hold from engaging");
    }
}

/// A unit ends once everything it has in hand went on, whether it has read it or not. A message it
/// parked for a materialized state goes nowhere: the unit hands it over as it ends.
#[nervix_primitives::test]
async fn a_unit_has_work_in_hand_from_its_unread_batches_on_unless_the_work_is_parked() {
    let ending = EndingUnit::of(ModelKind::Junction);
    assert!(!ending.has_work_in_hand(), "the unit never took anything");

    let mut work = NodeQuiesceWorkGuard::begin(ending.counters());
    assert!(ending.has_work_in_hand());
    work.park_for_required_materialized_state();
    assert!(
        !ending.has_work_in_hand(),
        "a parked message is handed over"
    );
    work.resume_from_required_materialized_state();
    assert!(ending.has_work_in_hand());
    drop(work);
    assert!(!ending.has_work_in_hand());

    let relay = ReadersOnlyRelay::with_capacity(NonZeroUsize::MIN);
    let mut input = relay.new_reader();
    let _reading = NodeQuiesceInputs::register(
        ending.counters(),
        [(named::<RelayName>("orders"), input.backlog())],
    );
    assert!(!ending.has_work_in_hand());
    relay.publish(quiesce_test_batch()).await;
    assert!(
        ending.has_work_in_hand(),
        "the unit reads what waits for it before it ends"
    );
    let taken = input
        .recv()
        .await
        .expect("the relay keeps the batch for its reader");
    taken.ack_success();
    assert!(!ending.has_work_in_hand());
}

#[nervix_primitives::test]
async fn an_emitter_has_work_in_hand_while_it_holds_a_message() {
    let ending = EndingUnit::of(ModelKind::Emitter);
    for held in [0, 1] {
        consume_budget().await;
        ending.runtime.inner.emitter_buffers.insert(
            ending.unit.clone(),
            Arc::new(EmitterHeldMessages::counting(held, held)),
        );
        assert_eq!(
            ending.has_work_in_hand(),
            held > 0,
            "an emitter that holds {held} messages"
        );
    }
}

/// An intake goes on until its source ended, and a WASM guest can keep rows for its next flush that
/// nothing counts. Only a coordinator's hold has stopped the one and flushed the other, so without
/// one the end of either counts as a wait for work.
#[rstest::rstest]
#[case::an_ingestor(ModelKind::Ingestor)]
#[case::a_wasm_processor(ModelKind::WasmProcessor)]
#[nervix_primitives::test]
async fn a_unit_whose_work_nothing_counts_has_some_in_hand_unless_a_coordinator_holds_it(
    #[case] kind: ModelKind,
) {
    let ending = EndingUnit::of(kind);
    assert!(
        ending.has_work_in_hand(),
        "nobody stopped or flushed the unit"
    );

    let coordination = nervix_models::GateOperation::Coordination(CoordinationIdentity::new(
        named("leader"),
        7,
        1,
    ));
    ending.hold(&coordination).await;
    assert!(!ending.has_work_in_hand());
    let work = NodeQuiesceWorkGuard::begin(ending.counters());
    assert!(
        ending.has_work_in_hand(),
        "a hold does not hide what the unit counts"
    );
    drop(work);
    assert!(!ending.has_work_in_hand());

    ending
        .runtime
        .release_entity_gate_operation(&coordination, ending.domain())
        .await
        .expect("the hold ends with its change");
    assert!(ending.has_work_in_hand());
}

/// An installation can end several parts at once, and a node ends parts of several domains. The wait
/// for one part hides no other's, and none of them concerns another domain.
#[nervix_primitives::test]
async fn overlapping_waits_last_as_long_as_the_last_of_them_in_their_own_domain() {
    let runtime = Runtime::default();
    let orders = domain("orders");
    let billing = domain("billing");
    let first = runtime.wait_for_busy_end(&orders);
    let second = runtime.wait_for_busy_end(&orders);
    let elsewhere = runtime.wait_for_busy_end(&billing);

    drop(first);
    assert!(waits_for_work(&runtime, &orders));
    drop(second);
    assert!(!waits_for_work(&runtime, &orders));
    assert!(waits_for_work(&runtime, &billing));
    drop(elsewhere);
    assert!(!waits_for_work(&runtime, &billing));
}

/// A source does not end while its ingestor holds a batch that waits for this node's next route, and
/// that route comes only after the ingestor's end. The source of this ingestor stands for one: it
/// ends once the node says that it waits.
#[nervix_primitives::test]
async fn the_stop_of_an_ingestor_says_that_the_node_waits_for_what_its_source_holds() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let ingestor = named::<IngestorName>("events");
    let source = {
        let runtime = runtime.clone();
        let domain = domain.clone();
        spawn(async move { runtime.installation_waits_for_work(&domain).await })
    };
    let (shutdown, _stopped) = watch::channel(false);
    runtime.inner.ingestors.insert(
        DomainNodeUnitRef::new(
            DomainNodeRef::node_in(domain.clone(), ModelKind::Ingestor, ingestor.clone()),
            Unit::SINGLE,
        ),
        IngestorRuntime {
            shutdown: StdArc::new(shutdown),
            cut: CancellationToken::new(),
            parametrized: Vec::new(),
            tasks: vec![source],
            endpoint_intake: None,
            domain_offsets: None,
        },
    );

    timeout(
        INSTALLATION_BOUND,
        runtime.stop_ingestor_unit(&domain, &ingestor, Unit::SINGLE, RouteStop::Finish),
    )
    .await
    .expect("the source hears that the node waits for it")
    .expect("the ingestor runs until it is stopped");

    assert!(
        !waits_for_work(&runtime, &domain),
        "the wait ends with the stop"
    );
}

/// The graph of [`NodeBehind`] without its part `sending`: `resting` rests each row it reads for an
/// hour before it writes it to `passed`.
const WITHOUT_SENDER: &str = "
    CREATE UNPACED DOMAIN behind;
    CREATE SCHEMA rec ( k STRING );
    CREATE RELAY entered SCHEMA rec UNPARAMETRIZED;
    CREATE RELAY passed SCHEMA rec UNPARAMETRIZED
      WITH MATERIALIZED STATE LAST BY TIMESTAMP;
    CREATE RELAY leaving SCHEMA rec UNPARAMETRIZED;
    CREATE JUNCTION resting FROM entered UNPARAMETRIZED
      TO passed INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
";

/// What the part `sending` is, which writes to `leaving` at once. Each kind of part ends in its own
/// way.
#[derive(Clone, Copy)]
enum Sender {
    Junction,
    Reingestor,
    Generator,
}

impl Sender {
    fn node(self) -> NodeRef {
        let kind = match self {
            Self::Junction => ModelKind::Junction,
            Self::Reingestor => ModelKind::Reingestor,
            Self::Generator => ModelKind::Generator,
        };
        NodeRef::new(kind, named::<ModelName>("sending"))
    }

    fn statement(self) -> &'static str {
        match self {
            Self::Junction => {
                "CREATE JUNCTION sending FROM passed UNPARAMETRIZED
                   TO leaving INHERIT ALL FLUSH IMMEDIATE;"
            }
            Self::Reingestor => {
                "CREATE REINGESTOR sending FROM passed
                   TO leaving INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;"
            }
            Self::Generator => {
                "CREATE GENERATOR sending USING MATERIALIZED STATE passed EACH 10ms UNPARAMETRIZED
                   TO leaving SET k = relay_state.passed.k FLUSH IMMEDIATE;"
            }
        }
    }
}

/// An installation that ends parts of the running graph, as this node makes it when it catches up
/// with the others.
#[derive(Clone, Copy)]
enum Installation {
    ReplacesTheSender,
    /// Replaces `resting`, whose rows go to `sending`.
    ReplacesThePartBefore,
    RebuildsTheDomain,
    DropsTheSender,
}

/// This node, `node-1`, behind the rest of its cluster: it still sends what `sending` writes to
/// `node-2`, which runs a newer graph by now and gives every batch back.
struct NodeBehind {
    sender: Sender,
    graph: RunningGraph,
    /// Keeps this node's side of the connection.
    _node: DeliveringNode,
    former_owner: ReceivingRun,
}

impl NodeBehind {
    async fn start(sender: Sender) -> Self {
        let node = DeliveringNode::start().await;
        let former_owner = node
            .run_of(&named("node-2"), TransportOptions::default())
            .await;
        let statements = format!("{WITHOUT_SENDER}{}", sender.statement());
        let graph = RunningGraph::start_on(node.runtime.clone(), "node behind", &statements).await;
        graph
            .routing()
            .relay_services
            .get(&named::<RelayName>("leaving"))
            .assured("the graph declares the relay")
            .replace_owner_routes(
                &RelayOwnerRoutes::single(named::<ClusterNodeName>("node-2")).at_revision(Some(3)),
                RouteChange::Planned,
            );
        Self {
            sender,
            graph,
            _node: node,
            former_owner,
        }
    }

    /// Sends one row into `relay` and returns what its source hears.
    async fn enter(&self, relay: &str) -> AckCompletion {
        let row = test_runtime_row([("k".to_string(), RuntimeValue::String("row".to_string()))]);
        self.graph.enter(relay, row).await
    }

    /// The former owner gives the next batch it receives back.
    async fn give_the_next_batch_back(&mut self) {
        let taken = self.former_owner.take_next().await;
        self.former_owner.give_back(taken).await;
    }

    /// Runs `installation` to its end, while the former owner gives back whatever else it receives.
    async fn install(&mut self, installation: Installation) {
        let Self {
            sender,
            graph,
            former_owner,
            ..
        } = self;
        let installing = async {
            match installation {
                Installation::ReplacesTheSender => graph.replace(vec![sender.node()]).await,
                Installation::ReplacesThePartBefore => {
                    let resting = NodeRef::new(ModelKind::Junction, named::<ModelName>("resting"));
                    graph.replace(vec![resting]).await;
                }
                Installation::RebuildsTheDomain => graph
                    .runtime
                    .rebuild_domain_from_schedule(
                        &RunningGraph::node(),
                        &graph.domain,
                        Some(graph.scheduled.clone()),
                        true,
                    )
                    .await
                    .expect("the domain runs its graph again"),
                Installation::DropsTheSender => {
                    let desired = RunningGraph::schedule_of("node behind", WITHOUT_SENDER);
                    let desired = ExecutionRevision::from_scheduled(&desired)
                        .assured("the graph without the part schedules a complete revision");
                    graph
                        .runtime
                        .destroy_dropped_entities(&graph.domain, &desired, None)
                        .await
                        .expect("the domain drops the part");
                }
            }
        };
        nervix_primitives::select! {
            ended = timeout(INSTALLATION_BOUND, installing) => {
                ended.expect("no part waits for a route that comes only after the part ended");
            }
            () = give_every_batch_back(former_owner) => {
                panic!("the former owner outlives every installation");
            }
        }
        assert!(!waits_for_work(&graph.runtime, &graph.domain));
    }
}

/// Gives back every batch `owner` receives, for as long as the caller polls this.
async fn give_every_batch_back(owner: &mut ReceivingRun) {
    loop {
        consume_budget().await;
        let taken = owner.take_next().await;
        owner.give_back(taken).await;
    }
}

/// The batch in the hand of `sending` was given back and waits for this node's next route. An
/// installation that ends `sending`, or a part whose rows only `sending` can take on, installs that
/// route after it. So the batch gives up, its source hears why, and the installation goes on. The
/// batches behind it do not hold the installation up either.
#[rstest::rstest]
#[case::replaces_a_junction_that_sent_it(Sender::Junction, Installation::ReplacesTheSender)]
#[case::replaces_a_reingestor_that_sent_it(Sender::Reingestor, Installation::ReplacesTheSender)]
#[case::replaces_a_part_before_the_sender(Sender::Junction, Installation::ReplacesThePartBefore)]
#[case::rebuilds_the_domain(Sender::Junction, Installation::RebuildsTheDomain)]
#[case::drops_a_reingestor_that_sent_it(Sender::Reingestor, Installation::DropsTheSender)]
#[nervix_primitives::test]
async fn a_batch_given_back_does_not_hold_up_an_installation_that(
    #[case] sender: Sender,
    #[case] installation: Installation,
) {
    let mut behind = NodeBehind::start(sender).await;
    let given_back = behind.enter("passed").await;
    behind.give_the_next_batch_back().await;
    let _next = behind.enter("passed").await;
    let _resting = behind.enter("entered").await;

    behind.install(installation).await;

    let AckOutcome::NoAck(reason) = source_answer(given_back).await else {
        panic!("a batch that awaits no route fails its row");
    };
    assert!(
        reason.contains("while an installation waits for work in hand")
            && reason.contains("another node owns its relay unit by now"),
        "the failure names the installation and why the owner took nothing: {reason}"
    );
}

/// What a generator makes belongs to no source, but it waits for its route like any other batch, and
/// a generator ends only after the occurrence in its hand.
#[nervix_primitives::test]
async fn a_batch_given_back_does_not_hold_up_the_replacement_of_the_generator_that_made_it() {
    let mut behind = NodeBehind::start(Sender::Generator).await;
    let _sampled = behind.enter("passed").await;
    behind.give_the_next_batch_back().await;

    behind.install(Installation::ReplacesTheSender).await;
}

/// A coordinated change commits once the parts it ends hold nothing. Its installation then waits for
/// no work, so a batch that was given back waits on, and goes along the route the installation
/// brings.
#[nervix_primitives::test]
async fn a_batch_given_back_outlasts_an_installation_that_ends_an_idle_part() {
    let mut behind = NodeBehind::start(Sender::Junction).await;
    let given_back = behind.enter("passed").await;
    behind.give_the_next_batch_back().await;
    sleep(Duration::from_millis(200)).await;

    behind.install(Installation::ReplacesThePartBefore).await;

    assert_eq!(
        source_answer(given_back).await,
        AckOutcome::Ack,
        "the relay takes the batch on this node, which owns it by the route installed last"
    );
}
