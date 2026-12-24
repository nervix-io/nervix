//! Which nodes the owner of a partition tells its decisions, and asks before it ends a branch.
//!
//! Layer: test harness.
//! - **Owns.** The claims that an owner's answers wait for no node that only listens for its domain's
//!   input, that it ends no branch while it cannot ask one of them, and that it finds the nodes
//!   whose sessions read its branches.
//! - **Depends on.** The installation of a partition's service from a schedule, a loopback cluster
//!   of one node, and the subscription interests a cluster announces.
//! - **Must not know.** How a listener takes input, or how a session reads a relay.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use nervix_models::{
    ClusterNodeIdentity, ClusterNodeIncarnation, CreateEndpoint, CreateIngestor, CreateVhost,
    EndpointIngestMode, EndpointKind, EndpointPauseResponse, ErrorArms, FlushPolicy,
    HttpEndpointIngestor, HttpIngestor, IngestQuiesceMode, IngestorEntity, IngestorInput, Model,
    ParseAsType, ProcessorOutputs, RelayName, ResolvedParametrization, TransportIngestorInput,
};
use nervix_primitives::time::timeout;

use super::{
    reader_notices::nodes_with_readers,
    tests::{at, tenant},
    *,
};
use crate::runtime::{
    DomainRoutingSnapshot, SubscriptionInterestIndex,
    test_fixtures::{
        EntrypointTestDomain, attach_loopback_cluster, domain, install_test_domain_revision,
        install_unpaced_test_domain, named, parametrized_by, with_inherit_all,
    },
};

/// The node that runs every part of the graph, and the only one in the cluster.
const LOCAL: &str = "node-1";

/// A node the schedule names and these tests never start.
const ELSEWHERE: &str = "node-2";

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

/// The partition of `by_events`, which [`LOCAL`] owns and installed as its schedule asks.
struct InstalledPartition {
    runtime: Runtime,
}

impl InstalledPartition {
    async fn taking_input_on(listeners: &[&str]) -> Self {
        let runtime = Runtime::default();
        let local = named::<ClusterNodeName>(LOCAL);
        attach_loopback_cluster(&runtime, &local).await;
        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        let revision = taking_input_on(listeners);
        runtime.install_state_identities(&revision);
        install_test_domain_revision(
            &runtime,
            &domain,
            revision.clone(),
            DomainRoutingSnapshot::default(),
        );
        runtime
            .install_parametrizer_partitions(&domain, &revision, &local)
            .await
            .expect("the node installs the partition it owns");
        Self { runtime }
    }

    fn service(&self) -> Arc<ParametrizerPartitionService> {
        self.runtime
            .inner
            .parametrizer_partitions
            .get(&partition_key(&by_events()))
            .expect("the partition's service is installed")
    }

    /// The nodes the owner tells its decisions.
    async fn followers(&self) -> Vec<ClusterNodeName> {
        let service = self.service();
        let owner = service.owner.lock().await;
        let owner = owner.as_ref().expect("this node owns the partition");
        owner.followers.nodes().cloned().collect()
    }

    /// Whether a branch without anything in motion is still there after a scan at the end of its
    /// `TTL`.
    async fn keeps_an_idle_branch(&self) -> bool {
        let service = self.service();
        let partition = TestBranchPartition {
            service: service.clone(),
        };
        partition.place(&tenant("acme"), at(1)).await;
        let ttl = {
            let owner = service.owner.lock().await;
            owner.as_ref().expect("this node owns the partition").ttl
        };
        let ended = at(1).checked_add(ttl).expect("the test instants fit");
        self.runtime.expire_branches(&service, Some(ended)).await;
        service.view.load().entry(&tenant("acme")).is_some()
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
    let domain = domain("default");
    let parametrizer = named("by_events");
    let key = tenant("acme");
    let placing = partition
        .runtime
        .place_entrypoint_branch(&domain, &parametrizer, &key, at(1), 1);

    let placed = timeout(Duration::from_secs(30), placing)
        .await
        .expect("the owner answers although the listener's node takes no connection");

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
