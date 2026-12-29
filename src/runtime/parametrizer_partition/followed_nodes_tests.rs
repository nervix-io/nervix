//! Which nodes the owner of a partition tells its decisions, and asks before it ends a branch.
//!
//! Layer: test harness.
//! - **Owns.** The claims that an owner's answers wait for no node that only listens for its domain's
//!   input or only has sessions that read it, that the owner ends no branch while it cannot ask a
//!   listening node, what becomes of a record and of a table on such a node, and that the nodes with
//!   sessions hear how a branch ends. Also the two nodes that the relay's tests share with these.
//! - **Depends on.** The installation of a partition's service from a schedule, loopback clusters
//!   of one and of two nodes, and the subscription interests a cluster announces.
//! - **Must not know.** How a listener takes input, or how a session reads a relay.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{net::SocketAddr, pin::pin, time::Duration};

use ahash::HashMap;
use futures_util::poll;
use nervix_execution::Executor;
use nervix_interconnect::{
    BranchPublicationResponse, Envelope, IncomingEnvelopes, Transport, TransportOptions,
};
use nervix_models::{
    ClusterNodeIdentity, ClusterNodeIncarnation, CreateEndpoint, CreateIngestor, CreateVhost,
    EndpointIngestMode, EndpointKind, EndpointPauseResponse, ErrorArms, FlushPolicy,
    HttpEndpointIngestor, HttpIngestor, IngestQuiesceMode, IngestorEntity, IngestorInput, Model,
    ParseAsType, ProcessorOutputs, RelayName, ResolvedParametrization, TransportIngestorInput,
};
use nervix_primitives::{
    sync::atomic::{AtomicBool, Ordering},
    task::{consume_budget, spawn},
    time::{sleep, timeout},
};

use super::{
    reader_notices::nodes_with_readers,
    tests::{at, tenant},
    *,
};
use crate::{
    application::test_fixtures::TestCertificateAuthority,
    cluster::{start_cluster, tests::loopback_member_settings},
    runtime::{
        DomainRoutingSnapshot, RelayBoundaryServices, SubscriptionInterestIndex,
        remote_dispatch::RemoteDispatcher,
        test_fixtures::{
            EntrypointTestDomain, domain, install_test_domain_revision,
            install_unpaced_test_domain, named, parametrized_by, test_relay_boundary_services,
            test_schema, with_inherit_all,
        },
    },
};

/// The node that runs every part of the graph but the listeners, and owns the partition.
pub(in crate::runtime) const LOCAL: &str = "node-1";

/// A node without any part but a listener, if the schedule gives it one. Only [`TwoNodes`] starts
/// it.
const ELSEWHERE: &str = "node-2";

/// How long a test waits for something before it reports that it never happens. Far longer than any
/// of it takes on a loaded host.
const HANG_GUARD: Duration = Duration::from_secs(30);

/// The relay `events`, which `by_events` parametrizes by tenant.
const EVENTS: EntrypointTestDomain<'static> = EntrypointTestDomain {
    relays: &["events"],
    fields: &[("tenant", ParseAsType::String)],
    branch_fields: &[("tenant", ParseAsType::String)],
};

fn by_events() -> BranchPartitionSubject {
    BranchPartitionSubject {
        domain: domain("default"),
        parametrizer: named("by_events"),
        unit: Unit::SINGLE,
        epoch: PartitionEpochNumber::FIRST,
    }
}

/// `default` with [`EVENTS`], which an HTTP listener on each of `listeners` fills. Everything but
/// the listener runs on [`LOCAL`] alone.
fn taking_input_on(listeners: &[&str]) -> Arc<ExecutionRevision> {
    let outputs = with_inherit_all(ProcessorOutputs::single(named("events")))
        .with_flush_policy(FlushPolicy::Immediate)
        .with_parametrization(parametrized_by("events", &["tenant"]));
    let mut scheduled = EVENTS
        .plans(
            &domain("default"),
            vec![
                Model::Vhost(CreateVhost {
                    labels: Default::default(),
                    name: named("edge"),
                    hostnames: vec!["events.example.com".to_string()],
                    tls: None,
                }),
                Model::Endpoint(CreateEndpoint {
                    labels: Default::default(),
                    name: named("receive"),
                    on_vhost: named("edge"),
                    path: "/events".to_string(),
                    kind: EndpointKind::Http,
                }),
                Model::Ingestor(CreateIngestor {
                    labels: Default::default(),
                    memory_request: None,
                    name: named("events_in"),
                    output_routes: outputs,
                    input: IngestorInput::Transport(TransportIngestorInput {
                        source: IngestorEntity::Http(HttpIngestor::Endpoint(
                            HttpEndpointIngestor {
                                endpoint: named("receive"),
                                mode: EndpointIngestMode::NoAck,
                                quiesce: IngestQuiesceMode::EndpointBuffer {
                                    max_size: "1MiB".to_string(),
                                    response: EndpointPauseResponse::Immediate,
                                },
                            },
                        )),
                        codec: named("payload_codec"),
                    }),
                    timestamp_source: None,
                    error_arms: ErrorArms::NONE,
                    filter_where: None,
                }),
            ],
        )
        .scheduled;
    for node in scheduled.schedule.nodes.keys() {
        let runs_on = if node.kind == ModelKind::Ingestor {
            listeners
        } else {
            &[LOCAL]
        };
        if let Some(placement) = scheduled.placement.of_mut(node) {
            let runs_on: Vec<ClusterNodeName> = runs_on.iter().map(|name| named(name)).collect();
            placement.place_every_unit(runs_on.first().cloned(), runs_on);
        }
    }
    ExecutionRevision::from_scheduled(&scheduled).expect("the fixture schedules a complete domain")
}

/// What another node asked this one about the partition's branches.
#[derive(Default)]
struct Requests {
    heard: blocking::Mutex<Vec<BranchOwnershipRequest>>,
    arrived: Notify,
    /// What is heard while this is set gets no answer.
    withheld: AtomicBool,
}

impl Requests {
    /// Lets `request` through to this node's partition, or keeps it for good.
    async fn arrive(&self, request: &BranchOwnershipRequest) {
        self.heard.lock().push(request.clone());
        self.arrived.notify_one();
        if self.withheld.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
    }

    /// How many of the requests asked for the branch of a key.
    fn places(&self) -> usize {
        let heard = self.heard.lock();
        let places = heard
            .iter()
            .filter(|request| matches!(request, BranchOwnershipRequest::Place { .. }));
        places.count()
    }

    /// How many of the requests asked what this node has in motion.
    fn questions(&self) -> usize {
        let heard = self.heard.lock();
        let questions = heard
            .iter()
            .filter(|request| matches!(request, BranchOwnershipRequest::ReadWork { .. }));
        questions.count()
    }
}

/// Has `transport` answer what other nodes ask of the partition on `runtime`, as a server does.
/// `asked` hears each question about its branches first.
fn answer_for_the_partition(runtime: &Runtime, transport: &Transport, asked: &Arc<Requests>) {
    let once = "the fixture registers each handler once";
    transport
        .register_handler::<BranchOwnershipRequest, _, _>({
            let runtime = runtime.clone();
            let asked = asked.clone();
            move |context, request| {
                let runtime = runtime.clone();
                let asked = asked.clone();
                let peer = context.peer_node_id().clone();
                async move {
                    asked.arrive(&request).await;
                    let answer = runtime.answer_branch_ownership(&peer, request).await;
                    BranchOwnershipResponse {
                        result: answer.map_err(BranchExchangeRefusal::Operation),
                    }
                }
            }
        })
        .expect(once);
    transport
        .register_handler::<BranchTablePageRequest, _, _>({
            let runtime = runtime.clone();
            move |_context, request| {
                let runtime = runtime.clone();
                async move {
                    let answer = runtime.answer_branch_table_page(&request);
                    BranchOwnershipResponse {
                        result: answer.map_err(BranchExchangeRefusal::Operation),
                    }
                }
            }
        })
        .expect(once);
    transport
        .register_handler::<BranchPublicationRequest, _, _>({
            let runtime = runtime.clone();
            move |context, request| {
                let runtime = runtime.clone();
                let peer = context.peer_node_id().clone();
                async move {
                    let answer = runtime.answer_branch_publication(&peer, request).await;
                    BranchPublicationResponse {
                        result: answer.map_err(BranchExchangeRefusal::Operation),
                    }
                }
            }
        })
        .expect(once);
}

/// Hands `runtime` the rows and the answers that its node receives, as a server does.
async fn take_in(runtime: Runtime, mut incoming: IncomingEnvelopes) {
    while let Some(received) = incoming.recv().await {
        consume_budget().await;
        match received.envelope {
            Envelope::RelayPayload(payload) => {
                let mut routing = runtime
                    .domain_routing_cache(&payload.domain)
                    .expect("the node runs the domain of the rows");
                let admission = received
                    .relay_admission
                    .expect("a relay batch arrives with its admission");
                runtime
                    .handle_remote_stream(payload, admission, &mut routing)
                    .await
                    .expect("the node takes in rows of its relay");
            }
            Envelope::Ack(resolution) => {
                runtime
                    .apply_remote_ack(&received.peer_node_id, resolution)
                    .await;
            }
            Envelope::Control(_) => {}
        }
    }
}

/// A node that installed its service for the partition of `by_events`, which [`LOCAL`] owns, as its
/// schedule asks. The service does nothing by itself, so a test decides when the owner looks at its
/// branches.
pub(in crate::runtime) struct InstalledPartition {
    pub(in crate::runtime) runtime: Runtime,
    transport: Transport,
    asked: Arc<Requests>,
    _application: AbortOnDropHandle<()>,
}

impl InstalledPartition {
    /// The partition on [`LOCAL`], the only node of its cluster, while the schedule has an HTTP
    /// listener on each of `listeners`.
    async fn taking_input_on(listeners: &[&str]) -> Self {
        Self::join(
            &TestCertificateAuthority::generate(),
            LOCAL,
            None,
            listeners,
        )
        .await
    }

    /// The partition on the node `name`, which joins the cluster of `seed`, if there is one.
    async fn join(
        authority: &TestCertificateAuthority,
        name: &str,
        seed: Option<&Self>,
        listeners: &[&str],
    ) -> Self {
        let name = named::<ClusterNodeName>(name);
        let runtime = Runtime::default();
        let (transport, incoming) = authority
            .interconnect_at(
                "test",
                &name,
                SocketAddr::from(([127, 0, 0, 1], 0)),
                TransportOptions::default(),
                Executor::default(),
            )
            .await;
        let asked = Arc::new(Requests::default());
        answer_for_the_partition(&runtime, &transport, &asked);
        let application = AbortOnDropHandle::new(spawn(take_in(runtime.clone(), incoming)));
        let seed = seed.map(|seed| seed.transport.local_addr());
        let member = start_cluster(loopback_member_settings(&name, &transport, seed))
            .await
            .expect("a node of a loopback cluster should start");
        runtime.attach_remote_dispatcher(Arc::new(member), transport.clone());

        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        let revision = taking_input_on(listeners);
        runtime.install_state_identities(&revision);
        let events = named::<RelayName>("events");
        let routing = DomainRoutingSnapshot {
            relay_schemas: HashMap::from_iter([(events.clone(), test_schema(EVENTS.fields))]),
            relay_services: HashMap::from_iter([(events.clone(), test_relay_boundary_services())]),
            relay_parametrizations: HashMap::from_iter([(
                events,
                EVENTS.parametrization("events"),
            )]),
            ..DomainRoutingSnapshot::default()
        };
        install_test_domain_revision(&runtime, &domain, revision.clone(), routing);
        runtime
            .install_parametrizer_partitions(&domain, &revision, &name)
            .await
            .expect("the node installs its service for the partition");
        let node = Self {
            runtime,
            transport,
            asked,
            _application: application,
        };
        drop(node.service().maintenance.lock().take());
        node
    }

    fn service(&self) -> Arc<ParametrizerPartitionService> {
        self.runtime
            .inner
            .parametrizer_partitions
            .get(&partition_key(&by_events()))
            .expect("the partition's service is installed")
    }

    /// This node's view of the partition, for a test that decides what the owner said.
    pub(in crate::runtime) fn partition(&self) -> TestBranchPartition {
        TestBranchPartition {
            service: self.service(),
        }
    }

    pub(in crate::runtime) fn dispatcher(&self) -> StdArc<RemoteDispatcher> {
        self.runtime
            .inner
            .remote_dispatcher
            .load_full()
            .expect("a node of a cluster has its dispatcher")
    }

    /// The relay `events` as this node serves it.
    pub(in crate::runtime) fn events(&self) -> Arc<RelayBoundaryServices> {
        let routing = self
            .runtime
            .domain_routing(&domain("default"))
            .expect("the node runs the domain");
        let routing = routing.load();
        routing.relay_services[&named::<RelayName>("events")].clone()
    }

    /// Waits until this node counts `peer` among the live members of its cluster.
    async fn until_live(&self, peer: &str) {
        let peer = named::<ClusterNodeName>(peer);
        let dispatcher = self.dispatcher();
        timeout(HANG_GUARD, async {
            while dispatcher.cluster.live_node_incarnation(&peer).is_none() {
                consume_budget().await;
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap_or_else(|elapsed| panic!("'{peer}' joins the cluster: {elapsed}"));
    }

    /// The nodes the owner tells its decisions.
    async fn followers(&self) -> Vec<ClusterNodeName> {
        let service = self.service();
        let owner = service.owner.lock().await;
        let owner = owner.as_ref().expect("this node owns the partition");
        owner.followers.nodes().cloned().collect()
    }

    /// Has the owner on this node create the branch of tenant `name` for a record accepted at
    /// `accepted_at`, and returns the branch's incarnation.
    pub(in crate::runtime) async fn place(&self, name: &str, accepted_at: Timestamp) -> u64 {
        self.partition().place(&tenant(name), accepted_at).await
    }

    /// Asks the owner for the branch of a record of tenant `name`, as an entry point on this node
    /// does.
    async fn ask_for_branch(
        &self,
        name: &str,
        accepted_at: Timestamp,
    ) -> error_stack::Result<u64, BranchOwnershipError> {
        let domain = domain("default");
        let parametrizer = named("by_events");
        self.runtime
            .place_entrypoint_branch(&domain, &parametrizer, &tenant(name), accepted_at, 1)
            .await
    }

    /// Input for tenant `name` at an entry point on this node.
    pub(in crate::runtime) fn take_input(
        &self,
        name: &str,
    ) -> error_stack::Result<Option<BranchHold>, BranchOwnershipError> {
        let domain = domain("default");
        let parametrizer = named("by_events");
        self.runtime
            .count_entrypoint_input(&domain, &parametrizer, &tenant(name))
    }

    /// Leaves the owner on this node room for one branch.
    async fn allow_one_branch(&self) {
        let service = self.service();
        let mut owner = service.owner.lock().await;
        let owner = owner.as_mut().expect("this node owns the partition");
        owner.limit = Some(NonZeroUsize::MIN);
    }

    /// Has the owner on this node look at its branches between two scans.
    async fn look(&self) {
        self.runtime.expire_branches(&self.service(), None).await;
    }

    /// Has the owner on this node scan its branches at the end of the `TTL` of one that is idle
    /// since `idle_since`.
    async fn scan_after_ttl(&self, idle_since: Timestamp) {
        let service = self.service();
        let ttl = {
            let owner = service.owner.lock().await;
            owner.as_ref().expect("this node owns the partition").ttl
        };
        let ended = idle_since.checked_add(ttl).expect("the test instants fit");
        self.runtime.expire_branches(&service, Some(ended)).await;
    }

    /// Whether this node's table has a branch of tenant `name`.
    fn has_branch(&self, name: &str) -> bool {
        self.service().view.load().entry(&tenant(name)).is_some()
    }

    /// Whether a branch without anything in motion is still there after a scan at the end of its
    /// `TTL`.
    async fn keeps_an_idle_branch(&self) -> bool {
        self.place("acme", at(1)).await;
        self.scan_after_ttl(at(1)).await;
        self.has_branch("acme")
    }
}

/// [`LOCAL`] and [`ELSEWHERE`] as members of one cluster.
pub(in crate::runtime) struct TwoNodes {
    pub(in crate::runtime) owning: InstalledPartition,
    pub(in crate::runtime) elsewhere: InstalledPartition,
}

impl TwoNodes {
    /// Starts both nodes with a schedule that has an HTTP listener on each of `listeners`.
    pub(in crate::runtime) async fn taking_input_on(listeners: &[&str]) -> Self {
        let authority = TestCertificateAuthority::generate();
        let owning = InstalledPartition::join(&authority, LOCAL, None, listeners).await;
        let elsewhere =
            InstalledPartition::join(&authority, ELSEWHERE, Some(&owning), listeners).await;
        owning.until_live(ELSEWHERE).await;
        elsewhere.until_live(LOCAL).await;
        Self { owning, elsewhere }
    }

    /// Has [`ELSEWHERE`] announce a session that reads `events`, until the owner's node knows it.
    pub(in crate::runtime) async fn read_events_elsewhere(&self) {
        let reading = self.elsewhere.dispatcher();
        let reading = &reading.cluster;
        reading
            .reconcile_local_subscription_interest("default", "events", || true)
            .await;
        let reader = reading.local_node_identity().await;
        let version = reading
            .local_subscription_interest_version("default", "events")
            .await
            .expect("the node announces the interest it just took");
        let owning = self.owning.dispatcher();
        let heard = owning
            .cluster
            .wait_for_subscription_interest(&reader, "default", "events", version);
        timeout(HANG_GUARD, heard)
            .await
            .expect("the owner's node hears of the session");
    }

    /// The count by which a session on [`ELSEWHERE`] hears that a branch of tenant `name` ends,
    /// whose rows it has yet to read.
    fn count_unread_rows(&self, name: &str, incarnation: u64) -> BranchWork {
        let domain = domain("default");
        let parametrizer = named("by_events");
        let key = tenant(name);
        self.elsewhere
            .runtime
            .branch_work_for_readers(&domain, &parametrizer, Unit::SINGLE, &key, incarnation)
            .expect("the node has a view of the partition of these rows")
    }
}

/// An HTTP listener takes input on every node, and a record can wait there while the rest of the
/// graph runs elsewhere. An owner that is new, or whose node restarted, has never heard of such a
/// node by a request. It asks the node all the same before it ends a branch, and ends none while
/// the node cannot answer.
#[nervix_primitives::test]
async fn an_owner_ends_no_branch_before_it_asked_every_node_that_listens_for_input() {
    let beside_a_listener = InstalledPartition::taking_input_on(&[LOCAL, ELSEWHERE]).await;
    assert!(
        beside_a_listener.followers().await.is_empty(),
        "none of the owner's answers waits for the listener's node"
    );
    assert!(
        beside_a_listener.keeps_an_idle_branch().await,
        "nobody can tell whether a record of the branch waits at the other listener"
    );

    let alone = InstalledPartition::taking_input_on(&[LOCAL]).await;
    assert!(
        alone.followers().await.is_empty(),
        "the owner's own node needs no news"
    );
    assert!(
        !alone.keeps_an_idle_branch().await,
        "the owner asked every node that can hold something of the branch"
    );
}

/// A server that is stopped takes no connection any more, and the cluster notices it a while later.
/// An HTTP listener runs on every server, so each new key would wait for as long if the owner had to
/// reach the listener's server before it answers.
#[nervix_primitives::test]
async fn a_new_key_waits_for_no_node_that_only_listens_for_input() {
    let partition = InstalledPartition::taking_input_on(&[LOCAL, ELSEWHERE]).await;

    let placed = timeout(HANG_GUARD, partition.ask_for_branch("acme", at(1)))
        .await
        .expect("the owner answers although the listener's node takes no connection");

    assert!(placed.is_ok(), "the owner places the key: {placed:?}");
}

/// An owner that starts again does not know which nodes have a table of its former process. It
/// follows none of them, so nobody would tell them what becomes of the branches. They give the table
/// back when the owner first looks at its partition, even if it has no branch to ask them about.
#[nervix_primitives::test]
async fn an_owner_takes_back_the_tables_that_nobody_keeps_up_to_date() {
    let nodes = TwoNodes::taking_input_on(&[LOCAL, ELSEWHERE]).await;
    nodes
        .elsewhere
        .partition()
        .replace(7, [(tenant("acme"), 5)]);

    nodes.owning.look().await;

    assert_eq!(
        nodes.elsewhere.service().view.load().owner,
        None,
        "an entry point there asks the owner about every key from now on"
    );
    assert!(
        nodes.owning.followers().await.is_empty(),
        "none of the owner's answers waits for that node"
    );
    nodes.owning.look().await;
    assert_eq!(
        nodes.elsewhere.asked.questions(),
        1,
        "nothing changed since the owner asked"
    );
}

/// A record waits while this node's table says that its branch drains. If the owner started again
/// since, it has the branch as living and does not end it. The record goes on all the same: the
/// node gives the table back, and asks the owner for the branch.
#[nervix_primitives::test]
async fn a_record_waits_no_longer_for_what_a_former_owner_said() {
    let nodes = TwoNodes::taking_input_on(&[LOCAL, ELSEWHERE]).await;
    let acme = tenant("acme");
    let incarnation = nodes.owning.place("acme", at(1)).await;
    let former = nodes.elsewhere.partition();
    former.replace(incarnation, [(acme.clone(), incarnation)]);
    former.publish(
        incarnation + 1,
        [(acme.clone(), incarnation, BranchDecisionKind::Drain)],
    );
    let domain = domain("default");
    let parametrizer = named("by_events");
    let runtime = &nodes.elsewhere.runtime;
    let mut record = pin!(runtime.place_entrypoint_input(&domain, &parametrizer, &acme, at(2), 1));
    assert!(
        poll!(&mut record).is_pending(),
        "a draining branch gets nothing new"
    );

    nodes.owning.look().await;

    let taken = timeout(HANG_GUARD, record)
        .await
        .expect("the record does not wait for a removal that never comes")
        .expect("the owner has the branch as living");
    assert_eq!(taken.branch().incarnation(), incarnation);
    assert_eq!(nodes.owning.asked.places(), 1);
    assert_eq!(
        nodes.owning.followers().await,
        [named::<ClusterNodeName>(ELSEWHERE)],
        "the owner tells its decisions to a node that asked for a branch"
    );
}

/// An entry point can have taken a record by a table that the owner knows nothing of. The owner asks
/// that node before it ends the branch, and the record keeps its branch until it is through.
#[nervix_primitives::test]
async fn a_record_on_a_node_that_its_owner_does_not_follow_keeps_its_branch() {
    let nodes = TwoNodes::taking_input_on(&[LOCAL, ELSEWHERE]).await;
    let incarnation = nodes.owning.place("acme", at(1)).await;
    nodes
        .elsewhere
        .partition()
        .replace(incarnation, [(tenant("acme"), incarnation)]);
    let record = nodes
        .elsewhere
        .take_input("acme")
        .expect("the node goes by the table it has")
        .expect("the table says that the branch lives");

    nodes.owning.scan_after_ttl(at(1)).await;
    assert!(
        nodes.owning.has_branch("acme"),
        "the branch still has a record in motion"
    );

    drop(record);
    let idle_since = nodes
        .elsewhere
        .runtime
        .bind_domain_clock(&domain("default"))
        .expect("a running domain has its clock")
        .snapshot()
        .expect("a running domain's clock can be read")
        .now();
    nodes.owning.scan_after_ttl(idle_since).await;
    assert!(
        !nodes.owning.has_branch("acme"),
        "nothing of the branch was in motion for its whole `TTL`"
    );
    let late = nodes
        .elsewhere
        .take_input("acme")
        .expect_err("the table that names the branch is gone");
    assert!(
        matches!(late.current_context(), BranchOwnershipError::Unavailable),
        "the entry point asks the owner for a new branch then, found {late:?}"
    );
}

/// A `BLOCKING` session that stopped reading holds back its relay until the branch of the rows it
/// has yet to read takes nothing new any more. Its node can be one that runs no part of the graph.
/// The owner tells that node too, whether the branch's `TTL` passed or the limit took its place.
#[nervix_primitives::test]
async fn a_session_on_a_node_that_runs_no_part_hears_how_a_branch_ends() {
    let nodes = TwoNodes::taking_input_on(&[LOCAL]).await;
    nodes.read_events_elsewhere().await;
    let owner = nodes.owning.service();
    let _notices = nodes.owning.runtime.start_reader_notices(&owner);

    let acme = nodes.owning.place("acme", at(1)).await;
    let rows_of_acme = nodes.count_unread_rows("acme", acme);
    assert!(rows_of_acme.is_living());
    nodes.owning.scan_after_ttl(at(1)).await;
    timeout(HANG_GUARD, rows_of_acme.drains())
        .await
        .expect("the session's node hears that the `TTL` of the branch passed");

    let beta = nodes.owning.place("beta", at(2)).await;
    let rows_of_beta = nodes.count_unread_rows("beta", beta);
    assert!(rows_of_beta.is_living());
    nodes.owning.allow_one_branch().await;
    nodes
        .owning
        .ask_for_branch("gamma", at(3))
        .await
        .expect("the limit makes room for a new key");
    timeout(HANG_GUARD, rows_of_beta.drains())
        .await
        .expect("the session's node hears that the limit ended the branch");
}

/// The node of such a session can be slow, or be stopping. The owner tells it beside its other work,
/// so the next key gets its branch all the same.
#[nervix_primitives::test]
async fn a_new_key_waits_for_no_node_whose_sessions_hear_of_a_branch() {
    let nodes = TwoNodes::taking_input_on(&[LOCAL]).await;
    nodes.read_events_elsewhere().await;
    let slow = &nodes.elsewhere.asked;
    slow.withheld.store(true, Ordering::SeqCst);
    nodes.owning.allow_one_branch().await;
    let owner = nodes.owning.service();
    let _notices = nodes.owning.runtime.start_reader_notices(&owner);

    nodes.owning.place("acme", at(1)).await;
    let ends_acme = nodes.owning.ask_for_branch("beta", at(2)).await;
    assert!(ends_acme.is_ok(), "the limit makes room: {ends_acme:?}");
    timeout(HANG_GUARD, slow.arrived.notified())
        .await
        .expect("the owner tells the session's node that the branch of `acme` ended");

    let placed = timeout(HANG_GUARD, nodes.owning.ask_for_branch("gamma", at(3)))
        .await
        .expect("the owner answers although that node does not");
    assert!(placed.is_ok(), "the owner places the key: {placed:?}");
}

/// A session can read a branch's rows on a node that runs no part of the graph. The owner takes
/// such nodes from what the cluster announces, for every relay of its branches and for no other.
#[test]
fn an_owner_finds_the_nodes_whose_sessions_read_its_branches() {
    let relays = [
        ("events", EVENTS.parametrization("events")),
        ("shipped", EVENTS.parametrization("events")),
        ("payments", EVENTS.parametrization("payments")),
        ("totals", ResolvedParametrization::unparametrized()),
    ];
    let mut routing = DomainRoutingSnapshot::default();
    for (relay, parametrization) in relays {
        let relay = named::<RelayName>(relay);
        routing
            .relay_parametrizations
            .insert(relay, parametrization);
    }
    let mut interests = SubscriptionInterestIndex::default();
    for (domain, relay, node) in [
        ("default", "events", "node-2"),
        ("default", "shipped", "node-3"),
        ("default", "payments", "node-4"),
        ("default", "totals", "node-5"),
        ("another", "events", "node-6"),
    ] {
        let reader = ClusterNodeIdentity::new(named(node), ClusterNodeIncarnation::new(1));
        interests.record(domain, relay, &reader, 1);
    }

    let readers = nodes_with_readers(&by_events(), &routing, &interests);

    let expected = ["node-2", "node-3"].map(named::<ClusterNodeName>);
    assert_eq!(readers, expected.iter().collect());
}
