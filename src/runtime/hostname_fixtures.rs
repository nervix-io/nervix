//! Domains that serve hostnames, for tests of how a hostname passes from one to another.
//!
//! Layer: test harness.
//!
//! - **Owns.** Small domains with a relay, VHOSTs, endpoints and endpoint ingestors, the committed
//!   state that runs them, one node to run them on, and what a request finds there on each route.
//! - **Depends on.** Vocabulary Models, the runtime's published routes and its test fixtures.
//! - **Must not know.** How a revision is planned or installed, or when a hostname passes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_models::{
    CodecJaqFormat, CodecJaqTransformations, CodecWireFormat, CreateCodec, CreateEndpoint,
    CreateVhost, EndpointIngestMode, HttpEndpointIngestor, ProcessorOutputs, RouteParametrization,
    ScheduledDomain,
};

use super::*;

pub(crate) const SHOP: &str = "shop.example.com";
pub(crate) const DEPOT: &str = "depot.example.com";

/// Every path that a domain below declares.
pub(crate) const PATHS: [&str; 4] = ["/shared", "/given", "/claimed", "/idle"];

/// Where a revision places the ingestor that reads an endpoint.
#[derive(Clone, Copy)]
pub(crate) enum Reader {
    Here,
    /// On this node, by the ingestor of this name.
    Named(&'static str),
    /// On another node alone, as a revision places it that was planned while this node was away.
    Elsewhere,
    /// No ingestor reads the endpoint.
    Nobody,
}

/// One endpoint a domain declares on its VHOST for a hostname.
#[derive(Clone, Copy)]
pub(crate) struct Site {
    hostname: &'static str,
    path: &'static str,
    reader: Reader,
}

/// The endpoints of the domain that has `hostname` first, one of them without an ingestor.
pub(crate) fn given(hostname: &'static str) -> [Site; 3] {
    [
        Site {
            hostname,
            path: "/shared",
            reader: Reader::Here,
        },
        Site {
            hostname,
            path: "/given",
            reader: Reader::Here,
        },
        Site {
            hostname,
            path: "/idle",
            reader: Reader::Nobody,
        },
    ]
}

/// The endpoints of the domain that takes `hostname` over, whose ingestors run where `reader` says.
pub(crate) fn claimed(hostname: &'static str, reader: Reader) -> [Site; 2] {
    [
        Site {
            hostname,
            path: "/shared",
            reader,
        },
        Site {
            hostname,
            path: "/claimed",
            reader,
        },
    ]
}

/// The endpoint `/shared` of `hostname`, which the ingestor `intake` reads on this node.
pub(crate) fn shared(hostname: &'static str, intake: &'static str) -> [Site; 1] {
    [Site {
        hostname,
        path: "/shared",
        reader: Reader::Named(intake),
    }]
}

/// The name of the VHOST for `hostname`, its first label.
fn vhost_of(hostname: &str) -> &str {
    match hostname.split_once('.') {
        Some((label, _)) => label,
        None => hostname,
    }
}

/// The domain `name`, with one relay `events` on this node and an endpoint for each of `sites`,
/// whose ingestor delivers into that relay.
pub(crate) fn graph(name: &str, sites: &[Site]) -> ScheduledDomain {
    let mut nodes = test_event_relays(&["events"]);
    // Each payload is unfolded behind the node's data-path semaphore, where a test can hold it.
    nodes.push(scheduled_model(Model::Codec(CreateCodec {
        labels: Default::default(),
        name: named("event_json"),
        wire_format: CodecWireFormat::JaqNative {
            format: CodecJaqFormat::Json,
            transformations: CodecJaqTransformations {
                on_ingestion: Some(".".to_string()),
                on_emitting: None,
                on_emitting_batch: None,
            },
        },
        schema: named("event"),
        encoding_rules: Vec::new(),
    })));
    let mut hostnames = BTreeSet::new();
    for site in sites {
        if hostnames.insert(site.hostname) {
            nodes.push(scheduled_model(Model::Vhost(CreateVhost {
                labels: Default::default(),
                name: named(vhost_of(site.hostname)),
                hostnames: vec![site.hostname.to_string()],
                tls: None,
            })));
        }
    }
    for site in sites {
        let vhost = vhost_of(site.hostname);
        let endpoint = format!("{vhost}_{}", site.path.trim_start_matches('/'));
        nodes.push(scheduled_model(Model::Endpoint(CreateEndpoint {
            labels: Default::default(),
            name: named(&endpoint),
            on_vhost: named(vhost),
            path: site.path.to_string(),
            kind: nervix_models::EndpointKind::Http,
        })));
        let place = match site.reader {
            Reader::Here | Reader::Named(_) => named::<ClusterNodeName>("node-1"),
            Reader::Elsewhere => named::<ClusterNodeName>("node-2"),
            Reader::Nobody => continue,
        };
        let intake = match site.reader {
            Reader::Named(intake) => intake.to_string(),
            Reader::Here | Reader::Elsewhere | Reader::Nobody => format!("{endpoint}_intake"),
        };
        let ingestor = scheduled_model(Model::Ingestor(CreateIngestor {
            labels: Default::default(),
            memory_request: None,
            name: named(&intake),
            output_routes: with_inherit_all(ProcessorOutputs::single(named("events")))
                .with_flush_policy(FlushPolicy::Immediate)
                .with_parametrization(RouteParametrization::Unparametrized),
            input: nervix_models::IngestorInput::Transport(nervix_models::TransportIngestorInput {
                source: IngestorEntity::from(HttpEndpointIngestor {
                    endpoint: named(&endpoint),
                    mode: EndpointIngestMode::NoAck,
                    quiesce: IngestQuiesceMode::Reject {
                        retry_after: "1s".to_string(),
                    },
                }),
                codec: named("event_json"),
            }),
            timestamp_source: None,
            error_arms: nervix_models::ErrorArms::NONE,
            filter_where: None,
        }));
        nodes.push(ingestor.placed_on(Some(place.clone()), vec![place]));
    }
    ScheduledDomain::new(domain(name), nodes, Vec::new())
}

/// What a request finds on each of [`PATHS`] while the domain `owner` alone has the hostname with
/// the endpoints [`given`] declares.
pub(crate) fn given_answers(owner: &str) -> Vec<String> {
    vec![
        format!("/shared {owner}"),
        format!("/given {owner}"),
        "/claimed missing".to_string(),
        "/idle unavailable".to_string(),
    ]
}

/// What a request finds on each of [`PATHS`] while the hostname has the endpoints [`given`] declares
/// and none of their ingestors runs.
pub(crate) fn given_unavailable() -> Vec<&'static str> {
    vec![
        "/shared unavailable",
        "/given unavailable",
        "/claimed missing",
        "/idle unavailable",
    ]
}

/// What a request finds on each of [`PATHS`] while the domain `owner` alone has the hostname with
/// the endpoints [`claimed`] declares.
pub(crate) fn claimed_answers(owner: &str) -> Vec<String> {
    vec![
        format!("/shared {owner}"),
        "/given missing".to_string(),
        format!("/claimed {owner}"),
        "/idle missing".to_string(),
    ]
}

pub(crate) fn hostnames(hostnames: &[&str]) -> BTreeSet<String> {
    hostnames
        .iter()
        .map(|hostname| hostname.to_string())
        .collect()
}

/// Every domain of `graphs`, running.
pub(crate) fn running_domains(graphs: &[ScheduledDomain]) -> BTreeMap<DomainName, DomainState> {
    let mut domains = BTreeMap::new();
    for graph in graphs {
        domains.insert(
            graph.domain().clone(),
            unpaced_domain_state(graph.domain().as_str()),
        );
    }
    domains
}

/// One node of a cluster of its own, whose data path has a single CPU permit.
pub(crate) struct Node {
    pub(crate) runtime: Runtime,
    pub(crate) executor: Executor,
    pub(crate) name: ClusterNodeName,
}

impl Node {
    pub(crate) async fn start() -> Self {
        let executor = single_worker_executor();
        let runtime = Runtime::with_executor(executor.clone());
        let name = named::<ClusterNodeName>("node-1");
        attach_loopback_cluster(&runtime, &name).await;
        Self {
            runtime,
            executor,
            name,
        }
    }

    /// What a request finds on each of [`PATHS`] of `hostname`: the domain whose ingestor takes it,
    /// or why none does.
    pub(crate) fn answers(&self, hostname: &str) -> Vec<String> {
        let mut answers = Vec::new();
        for path in PATHS {
            let answer = match self.runtime.resolve_endpoint(hostname, path) {
                EndpointResolution::Uninstalled => "uninstalled".to_string(),
                EndpointResolution::Unrouted => "missing".to_string(),
                EndpointResolution::Routed(route) => {
                    let mut owners = Vec::new();
                    for seat in route.seats() {
                        if seat.answers() {
                            owners.push(seat.identity().domain.as_str().to_string());
                        }
                    }
                    if owners.is_empty() {
                        "unavailable".to_string()
                    } else {
                        owners.join(" and ")
                    }
                }
            };
            answers.push(format!("{path} {answer}"));
        }
        answers
    }
}
