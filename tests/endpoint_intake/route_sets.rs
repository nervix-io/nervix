//! What one node serves for every path of a hostname at one moment, and which domain's intake took
//! each request.
//!
//! Layer: test harness.
//! - **Owns.** Tagged requests posted to every route of a hostname at once, over HTTP or over HTTPS
//!   under one certificate, the domain whose relay delivered each, and the wait for a node to hold a
//!   committed change of a hostname's owner or of where a domain's ingestors run.
//! - **Depends on.** The public HTTP and HTTPS listeners, named client subscriptions and the
//!   committed state each node applied.
//! - **Must not know.** The runtime's route table or how an installation publishes routes.

use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

use cucumber::then;
use futures_util::future::join_all;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{DomainName, DomainStatus, ModelKind, parse_duration_text};
use serde::{Deserialize, Serialize};

use crate::{
    ScenarioWorld,
    common::{cluster::node_name, phase_deadline::PhaseDeadline},
    expand_placeholders, next_named_client_payload, resource_directory_ca_pem,
};

/// How long one request of a route set may take to answer.
const ANSWER_BOUND: Duration = Duration::from_secs(30);
/// How long the domain that took a request may take to deliver it to its subscriber.
const DELIVERY_BOUND: Duration = Duration::from_secs(30);
/// How often a wait on a node's applied state reads it again.
const POLL_INTERVAL: Duration = Duration::from_millis(50);

/// What a route set expects of one path.
#[derive(Debug, Clone, PartialEq, Eq)]
enum ExpectedAnswer {
    /// No domain publishes the path: HTTP 404.
    Missing,
    /// A domain publishes the path, and no intake of it admits requests: HTTP 503.
    Unavailable,
    /// A domain publishes the path for WebSocket connections alone: HTTP 426.
    Websocket,
    /// The intake of the domain the named client subscribes to accepted the request.
    TakenBy(String),
}

impl From<&str> for ExpectedAnswer {
    fn from(answer: &str) -> Self {
        match answer {
            "missing" => Self::Missing,
            "unavailable" => Self::Unavailable,
            "websocket" => Self::Websocket,
            client => Self::TakenBy(client.to_owned()),
        }
    }
}

impl ExpectedAnswer {
    fn status(&self) -> reqwest::StatusCode {
        match self {
            Self::Missing => reqwest::StatusCode::NOT_FOUND,
            Self::Unavailable => reqwest::StatusCode::SERVICE_UNAVAILABLE,
            Self::Websocket => reqwest::StatusCode::UPGRADE_REQUIRED,
            Self::TakenBy(_) => reqwest::StatusCode::ACCEPTED,
        }
    }
}

/// One path of a route set, with the tag of the request that asks it.
#[derive(Debug)]
struct AskedRoute {
    path: String,
    expected: ExpectedAnswer,
    tag: u64,
}

/// The listener of a node that a route set is asked through.
enum RouteSetListener {
    Http,
    /// The HTTPS listener, which has to present a certificate for the hostname that the authority
    /// in this PEM text signed.
    Https {
        authority: String,
    },
}

/// Posts one tagged record to every path of the table at once and requires the whole set to answer
/// as the table says. A path a domain takes names the client that subscribes to that domain's
/// relay, and that client's next payloads have to be the records of its paths, in whichever order
/// its ingestors handed them on, so a request another domain's intake took fails the step, whatever
/// the endpoint answered.
#[then(expr = "node {string} answers for host {string} with this route set")]
async fn answers_with_route_set(
    world: &mut ScenarioWorld,
    node: String,
    host: String,
    #[step] step: &cucumber::gherkin::Step,
) {
    require_route_set(world, &node, &host, &RouteSetListener::Http, step).await;
}

/// Asks the same over HTTPS. Every directory's certificate has an authority of its own, so no
/// request succeeds where the node presents the certificate of another directory.
#[then(
    expr = "node {string} answers for host {string} with the certificate from resource directory \
            {string} and this route set"
)]
async fn answers_with_certificate_and_route_set(
    world: &mut ScenarioWorld,
    node: String,
    host: String,
    resource_directory: String,
    #[step] step: &cucumber::gherkin::Step,
) {
    let listener = RouteSetListener::Https {
        authority: resource_directory_ca_pem(world, &resource_directory),
    };
    require_route_set(world, &node, &host, &listener, step).await;
}

async fn require_route_set(
    world: &mut ScenarioWorld,
    node: &str,
    host: &str,
    listener: &RouteSetListener,
    step: &cucumber::gherkin::Step,
) {
    let node = expand_placeholders(world, node);
    let host = expand_placeholders(world, host);
    let table = step
        .table
        .as_ref()
        .assured("the step carries a table of paths and answers");
    let mut routes = Vec::with_capacity(table.rows.len());
    for row in table.rows.iter().skip(1) {
        let [path, answer] = row.as_slice() else {
            panic!("a route set names one path and one answer in every row, not {row:?}");
        };
        world.route_set_tag = world
            .route_set_tag
            .checked_add(1)
            .assured("a scenario asks far fewer routes than a u64 counts");
        routes.push(AskedRoute {
            path: path.clone(),
            expected: ExpectedAnswer::from(answer.as_str()),
            tag: world.route_set_tag,
        });
    }
    let cluster = world.cluster();
    let mut client = reqwest::Client::builder().timeout(ANSWER_BOUND);
    if let RouteSetListener::Https { authority } = listener {
        let authority = reqwest::Certificate::from_pem(authority.as_bytes())
            .assured("the resource directory holds the PEM text of its own authority");
        let address = cluster
            .https_address(&node)
            .unwrap_or_else(|error| panic!("endpoint node '{node}' is unavailable: {error}"));
        client = client
            .add_root_certificate(authority)
            .resolve(&host, address);
    }
    let client = client
        .build()
        .unwrap_or_else(|error| panic!("failed to build the route set client: {error}"));
    let mut requests = Vec::with_capacity(routes.len());
    for route in &routes {
        let uri = match listener {
            RouteSetListener::Http => cluster.http_uri(&node, &route.path),
            RouteSetListener::Https { .. } => cluster.https_uri(&node, &host, &route.path),
        };
        let uri =
            uri.unwrap_or_else(|error| panic!("endpoint node '{node}' is unavailable: {error}"));
        let mut request = client.post(uri).json(&TaggedRecord { tag: route.tag });
        if let RouteSetListener::Http = listener {
            // The URI names the node's address, so the request names the hostname itself.
            request = request.header(reqwest::header::HOST, &host);
        }
        requests.push(request.send());
    }
    let answers = join_all(requests).await;
    let mut found = Vec::with_capacity(routes.len());
    for (route, answer) in routes.iter().zip(answers) {
        let answer = answer.unwrap_or_else(|error| {
            panic!(
                "node '{node}' did not answer '{host}{}': {error:?}",
                route.path
            )
        });
        found.push(format!("{} {}", route.path, answer.status().as_u16()));
    }
    let expected = routes
        .iter()
        .map(|route| format!("{} {}", route.path, route.expected.status().as_u16()))
        .collect::<Vec<_>>();
    assert_eq!(
        found, expected,
        "node '{node}' answers for host '{host}' with another route set"
    );
    let mut taken = BTreeMap::<&str, BTreeSet<u64>>::new();
    for route in &routes {
        if let ExpectedAnswer::TakenBy(owner) = &route.expected {
            taken.entry(owner).or_default().insert(route.tag);
        }
    }
    for (owner, tags) in taken {
        let mut delivered = BTreeSet::new();
        for _ in 0..tags.len() {
            nervix_primitives::task::consume_budget().await;
            let payload = next_named_client_payload(world, owner, DELIVERY_BOUND).await;
            let record = serde_json::from_str::<TaggedRecord>(&payload).unwrap_or_else(|error| {
                panic!("'{owner}' received no tagged record: {payload:?}: {error}")
            });
            delivered.insert(record.tag);
        }
        assert_eq!(
            delivered, tags,
            "'{owner}' did not deliver exactly the requests its paths of '{host}' took on node \
             '{node}'"
        );
    }
}

/// The record a request of a route set carries, and the row its domain's relay delivers.
#[derive(Debug, Serialize, Deserialize)]
struct TaggedRecord {
    tag: u64,
}

/// The committed state `node` applied holds no VHOST and no endpoint of `domain`, so whatever the
/// node installs next takes the domain's hostnames away.
#[then(expr = "within {string} node {string} holds domain {string} committed without any route")]
async fn holds_committed_release(
    world: &mut ScenarioWorld,
    within: String,
    node: String,
    domain: String,
) {
    let deadline =
        PhaseDeadline::after(parse_duration_text(&within).assured("the step names a duration"));
    let node = expand_placeholders(world, &node);
    let domain =
        DomainName::parse(&expand_placeholders(world, &domain)).assured("the step names a domain");
    let observer = world.fault_injection.consensus_observer(&node_name(&node));
    loop {
        nervix_primitives::task::consume_budget().await;
        let inputs = observer.domain_planning_inputs(&domain).await;
        let mut routes = Vec::new();
        if let Some(schedule) = inputs.schedule() {
            for entity in schedule.nodes.keys() {
                if let ModelKind::Vhost | ModelKind::Endpoint = entity.kind {
                    routes.push(entity.clone());
                }
            }
        }
        if routes.is_empty() {
            return;
        }
        assert!(
            !deadline.has_passed(),
            "node '{node}' still holds routes of '{domain}' committed after {within}: {routes:?}"
        );
        deadline.pause(POLL_INTERVAL).await;
    }
}

/// The committed state `node` applied places every ingestor of `domain` on `on`, so whatever the
/// node installs next runs the domain's ingestors there. A revision planned while `on` counted as
/// lost places none on it, and the first one planned after it returned does.
#[then(
    expr = "within {string} node {string} holds every ingestor of domain {string} committed on \
            node {string}"
)]
async fn holds_ingestors_committed_on(
    world: &mut ScenarioWorld,
    within: String,
    node: String,
    domain: String,
    on: String,
) {
    wait_for_committed_ingestors(world, &within, &node, &domain, &on, IngestorsOn::Every).await;
}

/// The committed state `node` applied places no ingestor of `domain` on `on`, as the cluster has
/// it once it moved the domain off a node it counts as lost. A transaction planned before that
/// commits against other inputs than it was planned from.
#[then(
    expr = "within {string} node {string} holds no ingestor of domain {string} committed on node \
            {string}"
)]
async fn holds_no_ingestor_committed_on(
    world: &mut ScenarioWorld,
    within: String,
    node: String,
    domain: String,
    on: String,
) {
    wait_for_committed_ingestors(world, &within, &node, &domain, &on, IngestorsOn::None).await;
}

/// Which ingestors of a domain a wait wants to run on a node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum IngestorsOn {
    Every,
    None,
}

/// Waits until the committed state `node` applied places the ingestors of `domain` on `on` as
/// `wanted` says.
async fn wait_for_committed_ingestors(
    world: &mut ScenarioWorld,
    within: &str,
    node: &str,
    domain: &str,
    on: &str,
    wanted: IngestorsOn,
) {
    let deadline =
        PhaseDeadline::after(parse_duration_text(within).assured("the step names a duration"));
    let node = expand_placeholders(world, node);
    let domain =
        DomainName::parse(&expand_placeholders(world, domain)).assured("the step names a domain");
    let on = node_name(&expand_placeholders(world, on));
    let observer = world.fault_injection.consensus_observer(&node_name(&node));
    loop {
        nervix_primitives::task::consume_budget().await;
        let inputs = observer.domain_planning_inputs(&domain).await;
        let mut placed_on = Vec::new();
        let mut placed_elsewhere = Vec::new();
        if let Some(scheduled) = inputs.scheduled() {
            for ingestor in scheduled.nodes() {
                if ingestor.identity().kind != ModelKind::Ingestor {
                    continue;
                }
                if ingestor.execution_nodes().contains(&on) {
                    placed_on.push(ingestor.identity());
                } else {
                    placed_elsewhere.push(ingestor.identity());
                }
            }
        }
        let reached = match wanted {
            IngestorsOn::Every => !placed_on.is_empty() && placed_elsewhere.is_empty(),
            IngestorsOn::None => placed_on.is_empty(),
        };
        if reached {
            return;
        }
        assert!(
            !deadline.has_passed(),
            "node '{node}' does not hold {wanted:?} ingestor of '{domain}' committed on '{on}' \
             after {within}: on it {placed_on:?}, elsewhere {placed_elsewhere:?}"
        );
        deadline.pause(POLL_INTERVAL).await;
    }
}

/// The committed state `node` applied holds `domain` running, whatever the node installed of it.
#[then(expr = "within {string} node {string} holds domain {string} committed as running")]
async fn holds_committed_running(
    world: &mut ScenarioWorld,
    within: String,
    node: String,
    domain: String,
) {
    let deadline =
        PhaseDeadline::after(parse_duration_text(&within).assured("the step names a duration"));
    let node = expand_placeholders(world, &node);
    let domain =
        DomainName::parse(&expand_placeholders(world, &domain)).assured("the step names a domain");
    let observer = world.fault_injection.consensus_observer(&node_name(&node));
    loop {
        nervix_primitives::task::consume_budget().await;
        let committed = observer.current_domain(&domain).await;
        if let Some(state) = &committed
            && let DomainStatus::Running = state.status
        {
            return;
        }
        assert!(
            !deadline.has_passed(),
            "node '{node}' does not hold '{domain}' committed as running after {within}: \
             {committed:?}"
        );
        deadline.pause(POLL_INTERVAL).await;
    }
}
