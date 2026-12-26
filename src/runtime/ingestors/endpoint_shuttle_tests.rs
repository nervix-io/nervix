//! A request meeting the stop of its domain under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The invariants of both kinds of stop, however the stop interleaves with the
//!   admission of a request, the replay of one a pause kept, and the dispatch. A stop's reading of a
//!   node counts every request the node's endpoint ingestor let in, from its admission until its
//!   rows are in the graph: once a stopping domain reads as holding nothing in motion, the request
//!   has its rows in the graph, or none of it ever enters. The teardown of an enforced stop ends a
//!   request in hand although nothing else ends its wait: its sender hears that nothing took it in
//!   or that its outcome is unknown, nothing of it stays counted, and none of it enters the graph
//!   afterwards.
//! - **Depends on.** The production endpoint ingestor, its routes, request path and quiesce
//!   control, the stop's reading of a node, the teardown of a domain's ingestors, the composing-node
//!   fixture and Shuttle.
//! - **Must not know.** HTTP or WebSocket listeners, relays, or the owner that carries the stop.
//!
//! Shuttle ends every sleep of less than a year at once, so an acknowledged request is given a
//! deadline beyond that: only its rows or the stop end its wait.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_connector::{IngestMetadataRow, NoIngestHeaders, NoIngestMetadata};
use nervix_model_harness::shuttle::{check_pct, check_random};
use nervix_models::{EndpointPauseResponse, IngestQuiesceMode};
use nonzero_ext::nonzero;

use super::{
    super::{
        composition_fixture::{ComposingNode, HostedUnit, payload},
        composition_shuttle_tests::unit_work,
        connector::IngestorStart,
    },
    *,
};
use crate::runtime::{
    endpoint::RoutedEndpoint,
    endpoint_route_table::{DomainRoutes, RevisionRoutes, RouteVisibility},
    test_fixtures::let_the_raced_work_go_on,
};

const HOST: &str = "edge.example.com";
const PATH: &str = "/events";

/// Longer than any sleep Shuttle ends at once.
const UNREACHED_DEADLINE: Duration = Duration::from_secs(2 * 365 * 24 * 60 * 60);

/// How often the check looks at the node before it takes what it waits for as never coming.
const LOOKS: usize = 1024;

const ITERATIONS: usize = 200;
const PCT_DEPTH: usize = 3;

const JOIN: &str = "a task of the check that panics fails the execution before its join returns";

/// The start plan of an endpoint ingestor whose routes the check published.
struct RoutedRequests(EndpointIntakePlan);

impl IngestorComposition for RoutedRequests {
    type Connector = HttpEndpointIngestor;
    type Loop = RequestLoop;
    type Client = NoClient;

    async fn connector_plan(
        self,
        _unit: &ComposedUnit<'_>,
        _client: NoClient,
        _host: &IngestorHost,
    ) -> error_stack::Result<EndpointIntakePlan, IngestorStartError> {
        Ok(self.0)
    }
}

/// How the request reaches the ingestor.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Arrives {
    /// As the stop begins.
    WithTheStop,
    /// During a pause, which keeps it and ends as the stop begins.
    DuringAPause,
}

/// Looks at `node` until `reached` holds, giving every other task turns in between.
async fn look_until(node: &ComposingNode, what: &str, reached: impl Fn(&ComposingNode) -> bool) {
    let mut looks = 0;
    while !reached(node) {
        nervix_primitives::task::consume_budget().await;
        looks += 1;
        assert!(looks < LOOKS, "{what} never came");
        nervix_primitives::task::yield_now().await;
    }
}

/// An endpoint ingestor composed on a node that publishes its route, before it runs.
struct RoutedIngestor {
    node: ComposingNode,
    quiesce: Arc<IngestorQuiesceControl>,
    start: IngestorStart,
}

impl RoutedIngestor {
    /// The ingestor of the mode `mode`, whose statement declares that a pause keeps its requests.
    async fn composed(mode: EndpointRequestPlan) -> Self {
        let node = ComposingNode::resolving().await;
        let key = HttpRouteKey {
            host: HOST.to_string(),
            path: PATH.to_string(),
        };
        let endpoint = RoutedEndpoint::Http;
        let mut published = RevisionRoutes::default();
        published.domains.insert(
            node.domain.clone(),
            DomainRoutes {
                visibility: RouteVisibility::Published,
                definitions: [(key.clone(), endpoint)].into_iter().collect(),
            },
        );
        node.runtime
            .inner
            .endpoint_intake_routes
            .install_revision(&published);
        let quiesce = node.quiesce(IngestQuiesceMode::EndpointBuffer {
            max_size: "1MiB".to_string(),
            response: EndpointPauseResponse::AfterResume,
        });
        node.register_quiesce(&quiesce);
        let start = node
            .compose(RoutedRequests(EndpointIntakePlan {
                runtime: node.runtime.clone(),
                routes: vec![key],
                mode,
            }))
            .await;
        Self {
            node,
            quiesce,
            start,
        }
    }
}

impl Arrives {
    /// Sends the request to the ingestor `node` runs. A pause that keeps it has ended once this
    /// returns.
    async fn send(
        self,
        node: &ComposingNode,
        quiesce: &IngestorQuiesceControl,
    ) -> nervix_primitives::task::JoinHandle<EndpointDispatchOutcome> {
        let route = node
            .runtime
            .resolve_endpoint(HOST, PATH)
            .into_route()
            .assured("the running ingestor's route is published");
        if self == Self::DuringAPause {
            quiesce.engage(IngestorQuiesceCause::EntityHold);
        }
        let runtime = node.runtime.clone();
        let request = nervix_primitives::task::spawn(async move {
            let body = payload(1);
            let size = NoIngestMetadata(body.len());
            route
                .dispatch(
                    &runtime,
                    &body,
                    IngestMetadataRow::headers(&NoIngestHeaders, &size),
                    &CancellationToken::new(),
                )
                .await
        });
        if self == Self::DuringAPause {
            look_until(node, "the request the pause keeps", |_| {
                quiesce.counters().buffered_records == 1
            })
            .await;
            quiesce.release(IngestorQuiesceCause::EntityHold);
        }
        request
    }
}

/// One request to a running endpoint ingestor of the mode `mode`, whose domain stops.
///
/// The check takes the stop's place: it stops the domain's intake, as every node does once it
/// applies the stop, and looks at the node until nothing is in motion there, which is what lets a
/// stop end. The channel the ingestor's route sends to stands for the graph.
fn a_stop_meets_a_request(mode: EndpointRequestPlan, arrives: Arrives) {
    shuttle::future::block_on(async move {
        let RoutedIngestor {
            mut node,
            quiesce,
            start,
        } = RoutedIngestor::composed(mode).await;
        let runtime = node.runtime.clone();
        let domain = node.domain.clone();
        node.run(&start);
        let (shutdown, signal) = watch::channel(false);
        let HostedUnit { instance, host } =
            node.host::<RoutedRequests>(start, quiesce.clone(), signal.clone());
        let unit = nervix_primitives::task::spawn(instance.start(host, signal).run);
        let mut request = arrives.send(&node, &quiesce).await;

        let_the_raced_work_go_on().await;
        runtime.engage_domain_stop_intake(&domain);
        look_until(&node, "a stopping domain with nothing in motion", |node| {
            !node.runtime.observe_stopping_domain(&node.domain).moving()
        })
        .await;
        let in_the_graph = node.delivered_now();

        // The stop's teardown ends the quiesce, which answers a request it still keeps.
        let ingestor = node.ingestor();
        runtime
            .remove_ingestor_quiescence(
                &domain,
                &ingestor.name,
                ingestor.unit,
                IngestorQuiesceEnd::Stopped,
            )
            .await;
        let mut late = Vec::new();
        let answer = loop {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::select! {
                biased;
                answer = &mut request => break answer.assured(JOIN),
                rows = node.delivered(1) => late.extend(rows),
            }
        };
        shutdown.send_replace(true);
        unit.await.assured(JOIN);
        late.extend(node.delivered_now());

        assert!(
            late.is_empty(),
            "the stopping domain had nothing in motion, and then the row of a request it had let \
             in entered the graph: {arrives:?}, {answer:?}"
        );
        let entered: &[i64] = if answer.is_accepted() { &[1] } else { &[] };
        assert_eq!(
            in_the_graph, entered,
            "the request's answer says what became of its row: {arrives:?}, {answer:?}"
        );
    });
}

/// One request to a running endpoint ingestor of the mode `mode`, whose route takes no row, meets
/// the enforced stop of its domain. Nothing but the stop's teardown ends the wait of the request's
/// row.
fn an_enforced_stop_meets_a_request(mode: EndpointRequestPlan, arrives: Arrives) {
    shuttle::future::block_on(async move {
        let RoutedIngestor {
            mut node,
            quiesce,
            start,
        } = RoutedIngestor::composed(mode).await;
        let work = unit_work(&node);
        let places = node.occupy_route();
        node.run_hosted::<RoutedRequests>(start, quiesce.clone());
        let request = arrives.send(&node, &quiesce).await;

        let_the_raced_work_go_on().await;
        node.runtime.engage_domain_stop_intake(&node.domain);
        node.end_by_an_enforced_stop();
        node.runtime
            .stop_domain_ingestors(
                &node.domain,
                RouteStop::Now,
                node.runtime.graceful_task_stop(),
            )
            .await;
        // The teardown ends the quiesce last, which answers a request it still keeps.
        let ingestor = node.ingestor();
        node.runtime
            .remove_ingestor_quiescence(
                &node.domain,
                &ingestor.name,
                ingestor.unit,
                IngestorQuiesceEnd::Stopped,
            )
            .await;
        let answer = request.await.assured(JOIN);

        let cut_or_kept_out = match answer {
            EndpointDispatchOutcome::Ack(reply) => matches!(
                reply.outcome,
                EndpointRequestOutcome::Interrupted | EndpointRequestOutcome::NotAdmitted(_)
            ),
            EndpointDispatchOutcome::NoAck(admission) => !admission.is_accepted(),
        };
        assert!(
            cut_or_kept_out,
            "the sender of a request an enforced stop met heard neither that its outcome is \
             unknown nor that nothing took it in: {arrives:?}, {answer:?}"
        );
        assert_eq!(
            work.admitted_work(),
            0,
            "a request the stop cut stayed in hand: {arrives:?}, {answer:?}"
        );
        drop(places);
        nervix_primitives::task::yield_now().await;
        assert!(
            node.delivered_now().is_empty(),
            "the row of a request the stop cut entered the graph afterwards: {arrives:?}, \
             {answer:?}"
        );
    });
}

/// Explores `check` for a request that arrives as `arrives` says, in both modes an endpoint
/// ingestor declares.
fn explore(check: fn(EndpointRequestPlan, Arrives), arrives: Arrives) {
    for mode in [
        EndpointRequestPlan::Ack {
            max: nonzero!(8usize),
            timeout: UNREACHED_DEADLINE,
            retry_after: None,
        },
        EndpointRequestPlan::NoAck,
    ] {
        let random = mode.clone();
        check_random(move || check(random.clone(), arrives), ITERATIONS);
        check_pct(move || check(mode.clone(), arrives), ITERATIONS, PCT_DEPTH);
    }
}

/// A request racing the stop is either let in, and then counted until its row is in the graph, or
/// kept out, and then nothing of it enters.
#[test]
fn shuttle_a_stop_counts_a_request_let_in_before_it_until_its_row_is_in_the_graph() {
    explore(a_stop_meets_a_request, Arrives::WithTheStop);
}

/// A request a pause kept, whose replay races the stop, is either let in by the replay, and then
/// counted until its row is in the graph, or still kept when the stop ends the pause buffer, and
/// then nothing of it enters.
#[test]
fn shuttle_a_stop_counts_a_replayed_request_until_its_row_is_in_the_graph() {
    explore(a_stop_meets_a_request, Arrives::DuringAPause);
}

/// A request racing an enforced stop is cut wherever it is once it was let in.
#[test]
fn shuttle_an_enforced_stop_answers_a_request_in_hand_and_lets_none_of_it_in_afterwards() {
    explore(an_enforced_stop_meets_a_request, Arrives::WithTheStop);
}

/// A request a pause kept, whose replay an enforced stop meets, is cut with the replay that has it
/// in hand, or answered from the pause buffer that still keeps it.
#[test]
fn shuttle_an_enforced_stop_answers_a_replayed_request_and_lets_none_of_it_in_afterwards() {
    explore(an_enforced_stop_meets_a_request, Arrives::DuringAPause);
}
