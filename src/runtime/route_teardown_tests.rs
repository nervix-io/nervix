//! A parametrized route that still holds input ends when it is told to, whether or not the owner
//! of its partition can still be asked about the branches of that input. And its part of a branch
//! ends once the partition has the branch no longer.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of a route whose domain's plan left the node, whose partition's owner left the
//!   cluster, runs no graph, is not ready yet, does not answer or rests for a planned move, or
//!   whose partition gave a branch away or removed one that input still waits for, and of the tasks
//!   that feed such a route.
//! - **Depends on.** The production routes and the teardowns that end them, the node's branch
//!   tables and a loopback interconnect.
//! - **Must not know.** Production control-plane orchestration or external connector behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::pin::pin;

use futures_util::poll;
use nervix_interconnect::BranchDecisionKind;
use nervix_models::{ClusterNodeName, ReingestorName};
use nervix_primitives::sync::broadcast;

use super::*;
use crate::{
    runtime::{
        RuntimeEvent,
        test_fixtures::{RestingOwner, SilentOwner, schedule_parametrizer},
    },
    runtime_ack::AckCompletion,
};

pub(super) const WAIT: Duration = Duration::from_secs(30);

/// The graph node whose route the tests run, as an ingestor or as a reingestor.
pub(super) const ENTRY: &str = "tenant_entry";

/// The relay `tenant_orders`, parametrized by `by_tenant`, with `places` for each branch.
pub(super) fn tenant_orders(
    runtime: &Runtime,
    domain: &DomainName,
    places: usize,
) -> RelayBoundaryFanout {
    RelayBoundaryFanout::parametrized_with_capacity(
        runtime,
        domain,
        &named("by_tenant"),
        &named("tenant_orders"),
        nonzero_capacity(places),
    )
}

/// The relay `tenant_orders`, whose one consumer is the test, and the branches a route of [`ENTRY`]
/// runs into it.
pub(super) struct TenantRelay {
    pub(super) template: BranchTemplate,
    pub(super) services: Arc<RelayBoundaryServices>,
    pub(super) delivered: RelayRuntimeFanIn,
}

impl TenantRelay {
    /// The relay with a place for every record a test sends.
    fn start(runtime: &Runtime, domain: &DomainName, kind: ModelKind) -> Self {
        Self::over(test_services_of(tenant_orders(runtime, domain, 8)), kind)
    }

    /// The relay behind `services`, which a route of a graph node of `kind` runs into.
    pub(super) fn over(services: Arc<RelayBoundaryServices>, kind: ModelKind) -> Self {
        let relay = named::<RelayName>("tenant_orders");
        let delivered = services
            .fanout
            .register_reader(&test_reader("deliveries"), AckMode::Attached);
        let template = BranchTemplate {
            revision: ProcessorPlanRevision::new(),
            owner: NodeUnitRef::new(NodeRef::new(kind, named::<ModelName>(ENTRY)), Unit::SINGLE),
            root_relay: relay.clone(),
            parametrizer: Some(named("by_tenant")),
            branch_ttl: None,
            branch_max_branches: None,
            relays: [(
                relay,
                RelayProcessorRelayTemplate {
                    services: services.clone(),
                },
            )]
            .into_iter()
            .collect(),
            processors: HashMap::default(),
            wasm_state_reset: None,
            partition_transition: None,
        };
        Self {
            template,
            services,
            delivered,
        }
    }

    /// Reads from the relay until `count` records arrived, acknowledges each, and returns their
    /// values in the order they arrived.
    pub(super) async fn receive(&mut self, count: usize) -> Vec<RuntimeValue> {
        let mut values = Vec::new();
        while values.len() < count {
            let batch = timeout(WAIT, self.delivered.recv())
                .await
                .expect("each record the route runs reaches the relay's consumer")
                .expect("the consumer stays open");
            for index in 0..batch.record_batch().num_rows() {
                let row = batch.runtime_row(index).expect("one Arrow row");
                values.push(row_value(&row, "value").expect("every record carries its value"));
            }
            batch.ack_success();
        }
        values
    }
}

/// A route of [`ENTRY`] into a [`TenantRelay`].
pub(super) struct TenantRoute {
    pub(super) route: Arc<IngestorRouteRuntime>,
    pub(super) relay: TenantRelay,
}

impl TenantRoute {
    fn start(runtime: &Runtime, domain: &DomainName, kind: ModelKind) -> Self {
        Self::into_relay(runtime, domain, TenantRelay::start(runtime, domain, kind))
    }

    pub(super) fn into_relay(runtime: &Runtime, domain: &DomainName, relay: TenantRelay) -> Self {
        let route = IngestorRouteRuntime::new(
            runtime.clone(),
            domain.clone(),
            named(ENTRY),
            IngestorRouteTemplate {
                branch: relay.template.clone(),
                ack_boundary: BranchAckBoundary::Preserve,
                flush_policy: RuntimeFlushPolicy::Immediate {
                    minimum: nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
                },
            },
            Duration::from_secs(30),
        );
        Self { route, relay }
    }

    /// Hands the route `record`, which it takes in or keeps in its queue.
    pub(super) async fn hand_over(&self, record: TenantRecord) -> AckCompletion {
        self.route
            .sender()
            .send(record.batch)
            .await
            .expect("the route takes input while it runs");
        record.completion
    }

    async fn receive(&mut self, count: usize) -> Vec<RuntimeValue> {
        self.relay.receive(count).await
    }
}

/// One record on its way to a route, and what its source learns of it.
pub(super) struct TenantRecord {
    pub(super) batch: RelayRecordBatch,
    pub(super) completion: AckCompletion,
}

impl TenantRecord {
    pub(super) fn new(tenant: &str, value: u32) -> Self {
        let (acks, completion) = AckSet::root();
        let batch = RelayRecordBatch::single(
            test_schema(&[("tenant", ParseAsType::String), ("value", ParseAsType::U32)]),
            string_branch_key("tenant", tenant),
            test_runtime_row([
                (
                    "tenant".to_string(),
                    RuntimeValue::String(tenant.to_string()),
                ),
                ("value".to_string(), RuntimeValue::U32(value)),
            ]),
            acks,
        )
        .expect("one record forms a batch of its branch");
        Self { batch, completion }
    }
}

/// A task that hands `sender`'s route every one of `records` and then ends, as the task of a source
/// or of a reingestor's input does with what it read before its stop.
pub(super) fn feed<Input: Send + 'static>(
    sender: mpsc::Sender<Input>,
    records: impl IntoIterator<Item = Input>,
) -> JoinHandle<()> {
    let records = records.into_iter().collect::<Vec<_>>();
    nervix_primitives::task::spawn(async move {
        for record in records {
            nervix_primitives::task::consume_budget().await;
            assert!(
                sender.send(record).await.is_ok(),
                "the route takes what is on its way until its feeder has ended"
            );
        }
    })
}

pub(super) async fn outcome(completion: AckCompletion) -> AckOutcome {
    timeout(WAIT, completion.wait())
        .await
        .expect("the source of a record learns what became of it")
}

/// Asserts that the source of a record learns that the route did not deliver it, so that it sends
/// the record again.
async fn assert_refused(completion: AckCompletion) {
    let outcome = outcome(completion).await;
    assert!(
        matches!(outcome, AckOutcome::NoAck(_)),
        "a record whose branch the node does not know goes back to its source, found {outcome:?}"
    );
}

/// Waits until the route reported that a question to its partition's owner failed and that it asks
/// again.
async fn until_asks_again(events: &mut broadcast::Receiver<RuntimeEvent>) {
    timeout(WAIT, async {
        loop {
            nervix_primitives::task::consume_budget().await;
            let RuntimeEvent::Error(report) =
                events.recv().await.expect("the runtime keeps its events");
            if report.message.contains("will retry") {
                return;
            }
        }
    })
    .await
    .expect("the route reports a question that found no owner");
}

/// Installs the running domain `default` on a new runtime.
pub(super) fn running_domain() -> (Runtime, DomainName) {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    (runtime, domain)
}

pub(super) fn tenant_key(tenant: &str) -> BranchKey {
    string_branch_key("tenant", tenant).expect("a tenant forms a branch key")
}

/// A teardown takes the domain's plan from the node before it ends the domain's tasks, so a
/// reingestor's route can then no longer ask who owns the branch of a record. The task that feeds
/// the route ends only once the route has taken its last record. The teardown ends all the same:
/// the route delivers the records whose branch the node's table names and refuses the others.
#[nervix_primitives::test]
async fn a_teardown_ends_a_route_that_still_holds_input_and_the_task_that_feeds_it() {
    let (runtime, domain) = running_domain();
    let node = named::<ClusterNodeName>("node-1");
    attach_loopback_cluster(&runtime, &node).await;
    let partition = runtime.install_test_owned_branch_partition(
        &domain,
        &named("by_tenant"),
        Unit::SINGLE,
        node,
    );
    schedule_parametrizer(&runtime, &domain);
    partition
        .place(&tenant_key("acme"), Timestamp::from_unix_nanos(1_000_000))
        .await;
    let mut tenants = TenantRoute::start(&runtime, &domain, ModelKind::Reingestor);

    let (_, mut execution) = runtime
        .inner
        .executions
        .remove(&domain)
        .expect("the fixture installed the domain's execution");
    let named_records = [1, 3, 5].map(|value| TenantRecord::new("acme", value));
    let unnamed_records = [2, 4].map(|value| TenantRecord::new("globex", value));
    let [first, third, fifth] = named_records;
    let [second, fourth] = unnamed_records;
    let feeder = feed(
        tenants.route.sender(),
        [
            first.batch,
            second.batch,
            third.batch,
            fourth.batch,
            fifth.batch,
        ],
    );
    execution.reingestor_tasks.insert(
        NodeRef::new(ModelKind::Reingestor, named::<ReingestorName>(ENTRY)),
        vec![ReingestorTask::standing_for(feeder)],
    );
    execution
        .parametrized_entrypoints
        .insert(named(ENTRY), vec![tenants.route.clone()]);
    timeout(
        WAIT,
        runtime.stop_domain_execution(&domain, execution, runtime.emitter_finish_deadline()),
    )
    .await
    .expect("the teardown ends although nobody can be asked about a branch any more");

    assert_eq!(
        tenants.receive(3).await,
        [1, 3, 5].map(RuntimeValue::U32),
        "the records whose branch the node's table names are delivered in order"
    );
    for named in [first.completion, third.completion, fifth.completion] {
        assert_eq!(outcome(named).await, AckOutcome::Ack);
    }
    for unnamed in [second.completion, fourth.completion] {
        assert_refused(unnamed).await;
    }
}

/// The owner of a route's partition can leave the cluster while a change of a running domain ends
/// the route. The schedule that names its successor waits for that very change, so the route asks
/// nobody again: the node's own table decides, and the change goes on.
#[nervix_primitives::test]
async fn a_planned_stop_ends_a_route_whose_partitions_owner_left_the_cluster() {
    let (runtime, domain) = running_domain();
    let mut owner = SilentOwner::beside(&runtime).await;
    schedule_parametrizer(&runtime, &domain);
    let _partition = runtime.install_test_branch_partition(
        &domain,
        &named("by_tenant"),
        Unit::SINGLE,
        owner.node.clone(),
        [(tenant_key("acme"), 3)],
    );
    let mut tenants = TenantRoute::start(&runtime, &domain, ModelKind::Reingestor);
    let named = tenants.hand_over(TenantRecord::new("acme", 1)).await;
    let unnamed = tenants.hand_over(TenantRecord::new("globex", 2)).await;
    owner.until_asked().await;

    let route = tenants.route.clone();
    let stop = nervix_primitives::task::spawn(async move { route.stop(RouteStop::Finish).await });
    owner.leave();
    timeout(WAIT, stop)
        .await
        .expect("the stop does not wait for an owner that left the cluster")
        .expect("the stop does not panic");

    assert_eq!(tenants.receive(1).await, [RuntimeValue::U32(1)]);
    assert_eq!(outcome(named).await, AckOutcome::Ack);
    assert_refused(unnamed).await;
}

/// The owner's node can also stay in the cluster and run no graph, because it could not build the
/// committed ones. A route that runs asks again until a schedule names the owner's successor. That
/// schedule waits for a change that ends the route, though, so the route asks nobody again then.
#[nervix_primitives::test]
async fn a_planned_stop_ends_a_route_whose_partitions_owner_runs_no_graph() {
    let (runtime, domain) = running_domain();
    let mut owner = SilentOwner::beside(&runtime).await;
    schedule_parametrizer(&runtime, &domain);
    let _partition = runtime.install_test_branch_partition(
        &domain,
        &named("by_tenant"),
        Unit::SINGLE,
        owner.node.clone(),
        [(tenant_key("acme"), 3)],
    );
    let mut events = runtime.subscribe_events();
    let mut tenants = TenantRoute::start(&runtime, &domain, ModelKind::Reingestor);
    let named = tenants.hand_over(TenantRecord::new("acme", 1)).await;
    let unnamed = tenants.hand_over(TenantRecord::new("globex", 2)).await;
    owner.until_asked().await;
    owner.lose_graphs();
    until_asks_again(&mut events).await;

    timeout(WAIT, tenants.route.stop(RouteStop::Finish))
        .await
        .expect("the stop does not wait for an owner that runs no graph");

    assert_eq!(tenants.receive(1).await, [RuntimeValue::U32(1)]);
    assert_eq!(outcome(named).await, AckOutcome::Ack);
    assert_refused(unnamed).await;
}

/// A change of a running domain refuses nothing it accepted while the cluster is healthy. An owner
/// that is not ready yet costs the route's stop time only: the route asks again until the owner
/// answers, and delivers its record.
#[nervix_primitives::test]
async fn a_planned_stop_waits_for_an_owner_that_is_not_ready_yet() {
    let (runtime, domain) = running_domain();
    let node = named::<ClusterNodeName>("node-1");
    attach_loopback_cluster(&runtime, &node).await;
    schedule_parametrizer(&runtime, &domain);
    let mut events = runtime.subscribe_events();
    let mut tenants = TenantRoute::start(&runtime, &domain, ModelKind::Reingestor);
    let record = tenants.hand_over(TenantRecord::new("acme", 1)).await;
    until_asks_again(&mut events).await;

    let route = tenants.route.clone();
    let stop = nervix_primitives::task::spawn(async move { route.stop(RouteStop::Finish).await });
    // The first of these reports can belong to a question the route asked before its stop.
    until_asks_again(&mut events).await;
    until_asks_again(&mut events).await;
    assert!(
        !stop.is_finished(),
        "the stop waits while the partition's owner is not ready"
    );
    let _partition = runtime.install_test_owned_branch_partition(
        &domain,
        &named("by_tenant"),
        Unit::SINGLE,
        node,
    );
    timeout(WAIT, stop)
        .await
        .expect("the stop ends once the owner answers")
        .expect("the stop does not panic");

    assert_eq!(tenants.receive(1).await, [RuntimeValue::U32(1)]);
    assert_eq!(outcome(record).await, AckOutcome::Ack);
}

/// An enforced stop waits for nobody, and so not for the owner of the route's partition, which can
/// take a question and never answer it: the route refuses what it holds and ends.
#[nervix_primitives::test]
async fn an_enforced_stop_ends_a_route_whose_partitions_owner_does_not_answer() {
    let (runtime, domain) = running_domain();
    let mut owner = SilentOwner::beside(&runtime).await;
    schedule_parametrizer(&runtime, &domain);
    let _partition = runtime.install_test_branch_partition(
        &domain,
        &named("by_tenant"),
        Unit::SINGLE,
        owner.node.clone(),
        [],
    );
    let tenants = TenantRoute::start(&runtime, &domain, ModelKind::Reingestor);
    let waiting = tenants.hand_over(TenantRecord::new("acme", 1)).await;
    let queued = tenants.hand_over(TenantRecord::new("acme", 2)).await;
    owner.until_asked().await;

    timeout(WAIT, tenants.route.stop(RouteStop::Now))
        .await
        .expect("an enforced stop waits for no answer");

    for refused in [waiting, queued] {
        assert_eq!(
            outcome(refused).await,
            AckOutcome::NoAck(ENFORCED_ROUTE_STOP.to_string())
        );
    }
}

/// A route whose partition moves away from this node. The partition's owner knows `acme` and rests,
/// so the route waits with a record of `acme`, and one of the new key `globex` is queued behind it.
struct RouteBesideAMove {
    tenants: TenantRoute,
    moving: RestingOwner,
    known: AckCompletion,
    new: AckCompletion,
}

impl RouteBesideAMove {
    async fn start() -> Self {
        let (runtime, domain) = running_domain();
        let node = named::<ClusterNodeName>("node-1");
        attach_loopback_cluster(&runtime, &node).await;
        schedule_parametrizer(&runtime, &domain);
        let partition = runtime.install_test_owned_branch_partition(
            &domain,
            &named("by_tenant"),
            Unit::SINGLE,
            node,
        );
        partition
            .place(&tenant_key("acme"), Timestamp::from_unix_nanos(1_000_000))
            .await;
        let moving = RestingOwner::copied_from(&runtime, &domain, &named("by_tenant")).await;
        let tenants = TenantRoute::start(&runtime, &domain, ModelKind::Reingestor);
        let known = tenants.hand_over(TenantRecord::new("acme", 1)).await;
        let new = tenants.hand_over(TenantRecord::new("globex", 2)).await;
        moving.until_waited_for().await;
        Self {
            tenants,
            moving,
            known,
            new,
        }
    }
}

/// A planned move of the partition can hold back its owner while a change of the running domain
/// ends the route. The change refuses nothing it accepted while the cluster is healthy, so the
/// route waits the move out and then delivers both records.
#[nervix_primitives::test]
async fn a_planned_stop_waits_for_a_move_of_the_routes_partition() {
    let RouteBesideAMove {
        mut tenants,
        moving,
        known,
        new,
    } = RouteBesideAMove::start().await;

    let route = tenants.route.clone();
    let mut stop = pin!(route.stop(RouteStop::Finish));
    assert!(
        poll!(stop.as_mut()).is_pending(),
        "the stop waits for the route to end"
    );
    // The route hears of its stop here, and goes on waiting.
    nervix_primitives::task::yield_now().await;
    assert!(
        poll!(stop.as_mut()).is_pending(),
        "the route waits for as long as its partition moves"
    );
    assert!(
        moving.is_waited_for(),
        "the route goes on watching for the end of the move"
    );
    moving.give_up();
    timeout(WAIT, stop)
        .await
        .expect("the end of the move lets the route end");

    // Each branch delivers on its own, so either record can arrive first.
    let delivered = tenants.receive(2).await;
    for value in [1, 2] {
        assert!(
            delivered.contains(&RuntimeValue::U32(value)),
            "the route delivers record {value}: {delivered:?}"
        );
    }
    for delivered in [known, new] {
        assert_eq!(outcome(delivered).await, AckOutcome::Ack);
    }
}

/// A route whose domain leaves this node waits for no planned move of its partition, because the
/// operation that ends the route can be what keeps this node from learning of the move's end. The
/// owner that rests decides nothing, so the node's own table does: the record whose branch it names
/// is delivered, and the other one goes back to its source.
#[nervix_primitives::test]
async fn a_route_that_leaves_with_its_domain_waits_for_no_move_of_its_partition() {
    let RouteBesideAMove {
        mut tenants,
        moving: _moving,
        known,
        new,
    } = RouteBesideAMove::start().await;

    timeout(WAIT, tenants.route.stop(RouteStop::FinishWithDomain))
        .await
        .expect("the stop waits for no move of the route's partition");

    assert_eq!(tenants.receive(1).await, [RuntimeValue::U32(1)]);
    assert_eq!(outcome(known).await, AckOutcome::Ack);
    assert_refused(new).await;
}

/// The partition can remove a branch while an ending route still delivers a batch of it. The batches
/// that follow are then refused, the one that waits behind that delivery and the one the route had
/// not taken yet alike. They go back to their sources instead of ending with the route without an
/// answer.
#[nervix_primitives::test]
async fn an_ending_route_refuses_every_later_batch_of_a_branch_its_partition_removed() {
    let (runtime, domain) = running_domain();
    schedule_parametrizer(&runtime, &domain);
    let partition = runtime.install_test_branch_partition(
        &domain,
        &named("by_tenant"),
        Unit::SINGLE,
        named("node-1"),
        [(tenant_key("acme"), 3)],
    );
    let mut relay = TenantRelay::start(&runtime, &domain, ModelKind::Reingestor);
    let template = relay.template.clone();
    let entry = named(ENTRY);
    let domain_clock = runtime
        .bind_domain_clock(&domain)
        .expect("the fixture installs a running unpaced clock");
    let (ending, told) = watch::channel(RouteEnding::Running);
    let context = BranchExecutionDispatchContext {
        runtime_handle: &runtime,
        domain: &domain,
        ingestor: &entry,
        template: &template,
        domain_clock: &domain_clock,
        ending: &told,
    };
    let mut branches = EntrypointBranches::new();
    let mut lanes = BranchDispatchLanes::default();
    let [in_hand, waiting, untaken] = [1, 2, 3].map(|value| TenantRecord::new("acme", value));
    let admitted = lanes.admit(BranchHandOver::counted_apart(in_hand.batch));
    BranchExecutionRuntime::dispatch_hand_over(context, &mut branches, admitted, &mut lanes).await;
    // The relay has the first batch, and the route has not seen the end of its dispatch yet.
    timeout(WAIT, WaitingHandOver::departed(lanes.waiting.as_ref()))
        .await
        .expect("the relay has room for the first batch");
    lanes.waiting = None;
    let admitted = lanes.admit(BranchHandOver::counted_apart(waiting.batch));
    BranchExecutionRuntime::dispatch_hand_over(context, &mut branches, admitted, &mut lanes).await;
    let (route, mut input) = mpsc::channel(1);
    route
        .send(Box::new(BranchHandOver::counted_apart(untaken.batch)))
        .await
        .expect("the route's input has room for one batch");

    drop(runtime.inner.executions.remove(&domain));
    partition.replace(2, []);
    let stop = RouteStop::FinishWithDomain;
    ending.send_replace(RouteEnding::Ending(stop));
    timeout(
        WAIT,
        BranchExecutionRuntime::end_route(
            context,
            stop,
            &mut input,
            &mut branches,
            &mut lanes,
            &mut None,
        ),
    )
    .await
    .expect("the route ends");

    assert_eq!(relay.receive(1).await, [RuntimeValue::U32(1)]);
    assert_eq!(outcome(in_hand.completion).await, AckOutcome::Ack);
    for later in [waiting.completion, untaken.completion] {
        assert_eq!(
            outcome(later).await,
            AckOutcome::NoAck(UNNAMED_BRANCH_AT_ROUTE_STOP.to_string())
        );
    }
}

/// A partition lists a branch that it gave to the one claiming the key until that one has it forget
/// the key. The route ends its part of such a branch at once. It keeps the part of a branch that
/// drains, which still delivers what it has in motion.
#[nervix_primitives::test]
async fn a_route_ends_its_part_of_a_branch_that_its_partition_gave_away() {
    let (runtime, domain) = running_domain();
    schedule_parametrizer(&runtime, &domain);
    let partition = runtime.install_test_branch_partition(
        &domain,
        &named("by_tenant"),
        Unit::SINGLE,
        named("node-1"),
        [(tenant_key("acme"), 3)],
    );
    let relay = TenantRelay::start(&runtime, &domain, ModelKind::Reingestor);
    let acme = Some(tenant_key("acme"));
    let part = relay
        .template
        .instantiate(
            &runtime,
            &domain,
            acme.clone(),
            3,
            BranchWasmGeneration::Recorded,
            &RetainedStateOpening::OnNodeExecutor,
        )
        .await
        .expect("the route's template instantiates on the test domain");
    let mut branches = EntrypointBranches::new();
    branches.insert_restored(acme.clone(), Timestamp::from_unix_nanos(1), 3, part);

    let decisions = [
        (2, BranchDecisionKind::Drain, Some(3)),
        (3, BranchDecisionKind::Release, None),
    ];
    let mut lanes = BranchDispatchLanes::default();
    for (version, decision, left) in decisions {
        partition.publish(version, [(tenant_key("acme"), 3, decision)]);
        BranchExecutionRuntime::remove_branches_absent_from_owner(
            &runtime,
            &domain,
            &relay.template,
            &mut branches,
            &mut lanes,
        )
        .await;
        assert_eq!(branches.incarnation_of(&acme), left, "after {decision:?}");
    }
}

/// The tasks of an ingestor's source end only once the unit's routes have taken their last record,
/// and the unit waits for them first. A route that waits for an owner which left the cluster gives
/// the question up as soon as the unit stops, so the source's tasks end, and the unit with them.
#[nervix_primitives::test]
async fn an_ingestor_unit_ends_while_its_route_waits_for_an_owner_that_left_the_cluster() {
    let (runtime, domain) = running_domain();
    let mut owner = SilentOwner::beside(&runtime).await;
    schedule_parametrizer(&runtime, &domain);
    let _partition = runtime.install_test_branch_partition(
        &domain,
        &named("by_tenant"),
        Unit::SINGLE,
        owner.node.clone(),
        [],
    );
    let tenants = TenantRoute::start(&runtime, &domain, ModelKind::Ingestor);
    let records = [1, 2, 3, 4].map(|value| TenantRecord::new("acme", value));
    let mut batches = Vec::new();
    let mut completions = Vec::new();
    for record in records {
        batches.push(record.batch);
        completions.push(record.completion);
    }
    let (shutdown, _stopping) = watch::channel(false);
    runtime.inner.ingestors.insert(
        DomainNodeUnitRef::new(
            DomainNodeRef::node_in(
                domain.clone(),
                ModelKind::Ingestor,
                named::<IngestorName>(ENTRY),
            ),
            Unit::SINGLE,
        ),
        IngestorRuntime {
            shutdown: StdArc::new(shutdown),
            cut: CancellationToken::new(),
            parametrized: vec![tenants.route.clone()],
            tasks: vec![feed(tenants.route.sender(), batches)],
            endpoint_intake: None,
            domain_offsets: None,
        },
    );
    owner.until_asked().await;
    owner.leave();

    timeout(
        WAIT,
        runtime.stop_domain_ingestors(&domain, RouteStop::Finish, runtime.graceful_task_stop()),
    )
    .await
    .expect("the unit ends although its partition's owner left the cluster");

    for completion in completions {
        assert_refused(completion).await;
    }
}

#[cfg(feature = "shuttle")]
mod shuttle_checks {
    use nervix_model_harness::shuttle::{check_pct, check_random};

    use super::*;
    use crate::runtime::test_fixtures::let_the_raced_work_go_on;

    const PCT_DEPTH: usize = 3;
    const PCT_ITERATIONS: usize = 1_000;
    const RANDOM_ITERATIONS: usize = 1_000;

    /// A teardown takes the domain's plan from the node, tells a route how it ends, waits for the
    /// task that feeds the route and then ends the route. Every question fails in this model, which
    /// has no owner to ask, and the pause before the next one ends at once. So a route that missed
    /// its stop would ask without end and hold up its feeder and the teardown, which the check's
    /// step limit reports. Wherever the stop finds the question, the teardown ends, and the source
    /// of every record of a branch the node does not know learns to send it again.
    #[test]
    fn shuttle_a_stop_ends_a_routes_question_about_a_branch_wherever_it_waits() {
        for stop in [RouteStop::FinishWithDomain, RouteStop::Now] {
            // The raced teardown starts after a random number of turns, which a depth-first search
            // refuses, so random and PCT schedules explore the race.
            let race = move || shuttle::future::block_on(a_teardown_racing_a_routes_question(stop));
            check_random(race, RANDOM_ITERATIONS);
            check_pct(race, PCT_ITERATIONS, PCT_DEPTH);
        }
    }

    async fn a_teardown_racing_a_routes_question(stop: RouteStop) {
        let (runtime, domain) = running_domain();
        schedule_parametrizer(&runtime, &domain);
        let _partition = runtime.install_test_branch_partition(
            &domain,
            &named("by_tenant"),
            Unit::SINGLE,
            named("node-1"),
            [],
        );
        let tenants = TenantRoute::start(&runtime, &domain, ModelKind::Reingestor);
        let mut batches = Vec::new();
        let mut completions = Vec::new();
        for value in 1..=3 {
            let record = TenantRecord::new("globex", value);
            batches.push(record.batch);
            completions.push(record.completion);
        }
        let feeder = feed(tenants.route.sender(), batches);

        let teardown = nervix_primitives::task::spawn({
            let route = tenants.route.clone();
            async move {
                let_the_raced_work_go_on().await;
                drop(runtime.inner.executions.remove(&domain));
                route.begin_stop(stop);
                feeder
                    .await
                    .assured("the route takes what its feeder still brings");
                route.stop(stop).await;
            }
        });
        teardown
            .await
            .assured("a panicking check task fails its Shuttle execution");

        for completion in completions {
            assert!(
                matches!(completion.wait().await, AckOutcome::NoAck(_)),
                "the source of a record whose branch the node does not know sends it again"
            );
        }
    }
}
