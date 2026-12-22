//! WebSocket connections of an endpoint while a statement replaces its ingestor's copy.
//!
//! Layer: test harness.
//! - **Owns.** What becomes of each frame of a connection, and of a new upgrade, from before one
//!   copy of the ingestor stops until after the next one starts.
//! - **Depends on.** The endpoint ingestor's fixture domain and the production route dispatch.
//! - **Must not know.** WebSocket framing or the listener.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_connector::{IngestMetadataRow, NoIngestHeaders};
use nervix_models::{
    ClusterNodeName, DomainStatus, EndpointIngestMode, EndpointPauseResponse, IngestQuiesceMode,
};
use nonzero_ext::nonzero;

use super::{
    tests::{
        EndpointIngestorFixture, apply_endpoint_ingestors, event_wire_format, fixture_domain,
        next_user_ids, pause_fixture_domain, reject_quiesce, start_endpoint_ingestors,
        subscribe_to_fixture_events,
    },
    *,
};
use crate::runtime::endpoint::{EndpointAdmission, EndpointDispatchOutcome};

/// The ingestor every fixture domain runs.
fn event_ingestor() -> IngestorName {
    named("event_ingestor")
}

/// `name` as an ingestor that keeps the frames of a pause and answers none.
fn buffering(name: &IngestorName) -> EndpointIngestorFixture<'_> {
    EndpointIngestorFixture {
        name,
        mode: EndpointIngestMode::NoAck,
        quiesce: IngestQuiesceMode::EndpointBuffer {
            max_size: "1MiB".to_string(),
            response: EndpointPauseResponse::Immediate,
        },
    }
}

/// `name` as an ingestor that keeps the frames of a pause and answers each once it was delivered.
fn answering(name: &IngestorName) -> EndpointIngestorFixture<'_> {
    EndpointIngestorFixture {
        name,
        mode: EndpointIngestMode::Ack {
            max: nonzero!(8u16),
            timeout: "30s".to_string(),
        },
        quiesce: IngestQuiesceMode::EndpointBuffer {
            max_size: "1MiB".to_string(),
            response: EndpointPauseResponse::AfterResume,
        },
    }
}

/// A client's connection, which keeps the route its upgrade resolved for life.
struct Connection {
    runtime: Runtime,
    route: ResolvedEndpointRoute,
}

impl Connection {
    /// What the client's upgrade is refused with, or `None` where it is let in.
    fn refusal(&self) -> Option<EndpointDispatchOutcome> {
        self.route.refusal()
    }

    /// Sends one frame that carries `user_id`.
    async fn send(&self, user_id: i64) -> EndpointDispatchOutcome {
        self.route
            .dispatch(
                &self.runtime,
                format!(r#"{{"user_id":{user_id}}}"#).as_bytes(),
                IngestMetadataRow::headers(
                    &NoIngestHeaders,
                    &nervix_connector::NoIngestMetadata(0),
                ),
                &CancellationToken::new(),
            )
            .await
    }
}

/// A running domain whose WebSocket endpoint's ingestors write one relay, with a subscription to
/// that relay.
struct WebsocketDomain {
    runtime: Runtime,
    domain: DomainName,
    delivered: RelaySubscriptionReceiver<RelayRecordBatch>,
}

impl WebsocketDomain {
    async fn running(ingestors: &[EndpointIngestorFixture<'_>]) -> Self {
        let domain = domain("default");
        let runtime = Runtime::default();
        attach_loopback_cluster(
            &runtime,
            &ClusterNodeName::parse("node-1").expect("valid node name"),
        )
        .await;
        let runtime = start_endpoint_ingestors(
            runtime,
            &domain,
            EndpointType::Websockets,
            ingestors,
            event_wire_format(),
        )
        .await;
        let delivered = subscribe_to_fixture_events(&runtime, &domain).await;
        Self {
            runtime,
            domain,
            delivered,
        }
    }

    async fn buffering() -> Self {
        Self::running(&[buffering(&event_ingestor())]).await
    }

    /// Opens a connection to the endpoint.
    fn upgrade(&self) -> Connection {
        let route = self
            .runtime
            .resolve_endpoint("edge.example.com", "/events")
            .into_route()
            .expect("the endpoint is installed");
        Connection {
            runtime: self.runtime.clone(),
            route,
        }
    }

    /// Sends the frame of `connection` that carries `user_id`, and checks that its client is told it
    /// was taken and that each of the endpoint's `ingestors` ingestors delivers it once. The relay's
    /// subscriber holds one batch at a time, and an ingestor that answers does so only once the
    /// relay handed on the frame's rows, so they are read meanwhile.
    async fn deliver(&mut self, connection: &Connection, user_id: i64, ingestors: usize) {
        let (told, rows) = futures_util::future::join(
            connection.send(user_id),
            next_user_ids(&mut self.delivered, ingestors, "the frame's rows"),
        )
        .await;
        assert!(told.is_accepted(), "the frame's client is told {told:?}");
        assert_eq!(rows, vec![user_id; ingestors]);
    }

    /// Pauses the domain as a statement does before it changes anything.
    fn pause(&self) {
        pause_fixture_domain(&self.runtime, &self.domain);
    }

    /// Stops the running copy of the ingestor, as the change of the paused domain does.
    async fn stop_copy(&self) {
        self.runtime
            .stop_ingestor_unit(
                &self.domain,
                &event_ingestor(),
                Unit::SINGLE,
                RouteStop::Finish,
            )
            .await
            .expect("the ingestor's copy stops");
    }

    /// Installs a schedule in which exactly `ingestors` read the endpoint, as a statement that
    /// alters or drops one does.
    async fn declare(&self, ingestors: &[EndpointIngestorFixture<'_>]) {
        apply_endpoint_ingestors(
            &self.runtime,
            &self.domain,
            EndpointType::Websockets,
            ingestors,
            event_wire_format(),
        )
        .await;
    }

    /// Ends the pause on this node, as installing the revision that runs the domain again does.
    fn end_pause(&self) {
        self.runtime
            .sync_domains(&fixture_domain(&self.domain, DomainStatus::Running));
        self.runtime.release_domain_ingestor_quiesce(&self.domain);
    }

    /// Starts the next copy of each ingestor that has no running one.
    async fn start_next_copy(&self) {
        self.runtime
            .sync_domains(&fixture_domain(&self.domain, DomainStatus::Running));
        self.runtime
            .start_missing_domain_ingestors(&self.domain)
            .await
            .expect("the ingestor's next copy starts");
    }
}

/// A statement that pauses the domain and rebuilds it stops the endpoint's ingestor inside its
/// quiesce, and the ingestor's next copy starts only after the pause has ended. A connection opened
/// before the statement stays open throughout: a frame it sends before the pause, while the pause
/// holds on either side of the stop, after the pause and once the next copy runs is taken each
/// time, and the frames reach the relay once each, in the order the connection sent them.
#[nervix_primitives::test]
async fn a_connection_streams_on_through_a_paused_rebuild_of_its_domain() {
    let mut websocket = WebsocketDomain::buffering().await;
    let connection = websocket.upgrade();
    assert!(connection.send(1).await.is_accepted());

    websocket.pause();
    assert!(
        connection.send(2).await.is_accepted(),
        "the running copy's quiesce keeps a frame"
    );
    websocket.stop_copy().await;
    assert!(
        connection.send(3).await.is_accepted(),
        "the quiesce keeps a frame while the ingestor has no running copy"
    );
    websocket.end_pause();
    {
        let mut waiting = std::pin::pin!(connection.send(4));
        assert_eq!(
            futures_util::poll!(waiting.as_mut()),
            std::task::Poll::Pending,
            "a frame sent between the pause and the next copy waits for that copy"
        );
        websocket.start_next_copy().await;
        assert!(waiting.await.is_accepted());
    }
    assert!(
        connection.send(5).await.is_accepted(),
        "the ingestor's next copy takes the connection's later frames"
    );
    assert_eq!(
        next_user_ids(&mut websocket.delivered, 5, "the connection's frames").await,
        vec![1, 2, 3, 4, 5]
    );
    websocket.runtime.shutdown().await;
}

/// Altering an ingestor pauses only it, and its next copy starts before the pause ends. A
/// connection opened before the statement stays open, and its frames reach the relay once each, in
/// order.
#[nervix_primitives::test]
async fn a_connection_streams_on_when_its_ingestors_next_copy_starts_inside_the_pause() {
    let mut websocket = WebsocketDomain::buffering().await;
    let connection = websocket.upgrade();
    assert!(connection.send(1).await.is_accepted());

    websocket.pause();
    websocket.stop_copy().await;
    assert!(connection.send(2).await.is_accepted());
    websocket.start_next_copy().await;
    assert!(
        connection.send(3).await.is_accepted(),
        "the pause still keeps a frame once the next copy has started"
    );
    websocket.end_pause();
    assert!(
        connection.send(4).await.is_accepted(),
        "the ingestor's next copy takes the connection's later frames"
    );
    assert_eq!(
        next_user_ids(&mut websocket.delivered, 4, "the connection's frames").await,
        vec![1, 2, 3, 4]
    );
    websocket.runtime.shutdown().await;
}

/// A client that connects between the end of a pause and the start of the ingestor's next copy is
/// let in, and that copy delivers what it sends.
#[nervix_primitives::test]
async fn an_upgrade_between_a_pause_and_the_next_copy_is_let_in() {
    let mut websocket = WebsocketDomain::buffering().await;
    websocket.pause();
    websocket.stop_copy().await;
    websocket.end_pause();

    let connection = websocket.upgrade();
    assert_eq!(connection.refusal(), None);
    {
        let mut waiting = std::pin::pin!(connection.send(1));
        assert_eq!(
            futures_util::poll!(waiting.as_mut()),
            std::task::Poll::Pending,
            "the frame waits for the ingestor's next copy"
        );
        websocket.start_next_copy().await;
        assert!(waiting.await.is_accepted());
    }
    assert!(connection.send(2).await.is_accepted());
    assert_eq!(
        next_user_ids(&mut websocket.delivered, 2, "the connection's frames").await,
        vec![1, 2]
    );
    websocket.runtime.shutdown().await;
}

/// An ingestor that declares `REJECT RETRY AFTER` turns a new client away with that delay for as
/// long as it has no running copy, also once the pause has ended. A connection that sent nothing
/// meanwhile carries on with the next copy.
#[nervix_primitives::test]
async fn a_rejecting_ingestor_names_its_delay_until_its_next_copy_runs() {
    let mut websocket = WebsocketDomain::running(&[EndpointIngestorFixture {
        name: &event_ingestor(),
        mode: EndpointIngestMode::NoAck,
        quiesce: reject_quiesce(),
    }])
    .await;
    let quiet = websocket.upgrade();
    assert!(quiet.send(1).await.is_accepted());
    let declared = Some(EndpointDispatchOutcome::NoAck(EndpointAdmission {
        rejected: 1,
        retry_after: Some(Duration::from_secs(1)),
        ..EndpointAdmission::default()
    }));

    websocket.pause();
    websocket.stop_copy().await;
    assert_eq!(websocket.upgrade().refusal(), declared);
    websocket.end_pause();
    assert_eq!(websocket.upgrade().refusal(), declared);

    websocket.start_next_copy().await;
    assert_eq!(websocket.upgrade().refusal(), None);
    assert!(
        quiet.send(2).await.is_accepted(),
        "the ingestor's next copy takes the quiet connection's next frame"
    );
    assert_eq!(
        next_user_ids(&mut websocket.delivered, 2, "the quiet connection's frames").await,
        vec![1, 2]
    );
    websocket.runtime.shutdown().await;
}

/// A statement can drop an ingestor inside a pause, such as one that also changes something the
/// domain has to pause for. No copy follows the dropped one, so nothing is taken in the ingestor's
/// name from then on: what its quiesce kept would reach no relay, although its sender was told that
/// it was taken.
#[nervix_primitives::test]
async fn an_ingestor_dropped_inside_a_pause_leaves_nothing_that_takes_frames() {
    let mut websocket = WebsocketDomain::buffering().await;
    let connection = websocket.upgrade();
    assert!(connection.send(1).await.is_accepted());
    assert_eq!(
        next_user_ids(&mut websocket.delivered, 1, "the connection's frame").await,
        vec![1]
    );

    websocket.pause();
    websocket.declare(&[]).await;
    let refused = EndpointDispatchOutcome::NoAck(EndpointAdmission::default());
    assert_eq!(
        websocket.upgrade().refusal(),
        Some(refused),
        "a new client finds no ingestor while the pause holds"
    );
    assert!(!connection.send(2).await.is_accepted());

    websocket.end_pause();
    assert_eq!(websocket.upgrade().refusal(), Some(refused));
    assert!(!connection.send(3).await.is_accepted());
    websocket.runtime.shutdown().await;
}

/// A frame sent after a pause waits for the ingestor's next copy. A statement that drops the
/// ingestor before that copy has started leaves the frame nothing to wait for: it is refused at
/// once, so its connection closes and the client can send it elsewhere.
#[nervix_primitives::test]
async fn a_frame_waiting_for_a_copy_its_ingestors_drop_calls_off_is_refused() {
    let websocket = WebsocketDomain::buffering().await;
    let connection = websocket.upgrade();
    websocket.pause();
    websocket.stop_copy().await;
    websocket.end_pause();
    {
        let mut waiting = std::pin::pin!(connection.send(1));
        assert_eq!(
            futures_util::poll!(waiting.as_mut()),
            std::task::Poll::Pending,
            "the frame waits for the ingestor's next copy"
        );
        websocket.declare(&[]).await;
        let refused = nervix_primitives::time::timeout(Duration::from_secs(10), waiting)
            .await
            .expect("the frame's wait ends with its ingestor");
        assert!(!refused.is_accepted());
    }
    websocket.runtime.shutdown().await;
}

/// Two ingestors can read one endpoint, and each takes every frame of a connection. A statement
/// that makes one of them answer its frames gives that ingestor another seat, which a connection
/// opened before does not reach. The connection's next frame is then refused whole: if the other
/// ingestor took it, the frame its client sends again on a new connection would reach that
/// ingestor twice.
#[nervix_primitives::test]
async fn a_frame_reaches_each_ingestor_of_its_endpoint_or_none() {
    let changing = event_ingestor();
    let steady = named::<IngestorName>("steady_ingestor");
    let mut websocket = WebsocketDomain::running(&[buffering(&changing), buffering(&steady)]).await;
    let connection = websocket.upgrade();
    websocket.deliver(&connection, 1, 2).await;

    websocket.pause();
    websocket
        .declare(&[answering(&changing), buffering(&steady)])
        .await;
    websocket.end_pause();
    websocket.start_next_copy().await;
    assert!(!connection.send(2).await.is_accepted());

    let reopened = websocket.upgrade();
    for user_id in [2, 3] {
        websocket.deliver(&reopened, user_id, 2).await;
    }
    websocket.runtime.shutdown().await;
}

/// Dropping one of an endpoint's ingestors leaves its connections open for the others, whose next
/// copies take the later frames.
#[nervix_primitives::test]
async fn a_connection_goes_on_with_the_ingestors_a_drop_leaves() {
    let dropped = event_ingestor();
    let staying = named::<IngestorName>("staying_ingestor");
    let mut websocket = WebsocketDomain::running(&[buffering(&dropped), buffering(&staying)]).await;
    let connection = websocket.upgrade();
    assert!(connection.send(1).await.is_accepted());

    websocket.pause();
    websocket.declare(&[buffering(&staying)]).await;
    assert!(connection.send(2).await.is_accepted());
    websocket.end_pause();
    websocket.start_next_copy().await;
    assert!(connection.send(3).await.is_accepted());

    let mut users = next_user_ids(&mut websocket.delivered, 4, "the frames").await;
    users.sort_unstable();
    assert_eq!(users, vec![1, 1, 2, 3]);
    websocket.runtime.shutdown().await;
}

/// A frame sent during a pause waits at every ingestor of its endpoint. A statement that drops one of
/// them inside the pause leaves the frame to the others: once they delivered it, its client is told
/// that it completed. A client told that it failed would send it again, and the others would deliver
/// it twice.
#[nervix_primitives::test]
async fn a_frame_waiting_at_a_dropped_ingestor_is_answered_by_the_others() {
    let dropped = event_ingestor();
    let staying = named::<IngestorName>("staying_ingestor");
    let mut websocket = WebsocketDomain::running(&[answering(&dropped), answering(&staying)]).await;
    let connection = websocket.upgrade();
    websocket.deliver(&connection, 1, 2).await;

    websocket.pause();
    {
        let mut waiting = std::pin::pin!(connection.send(2));
        assert_eq!(
            futures_util::poll!(waiting.as_mut()),
            std::task::Poll::Pending,
            "the frame waits for the pause to end"
        );
        websocket.declare(&[answering(&staying)]).await;
        websocket.end_pause();
        websocket.start_next_copy().await;
        let (told, rows) = futures_util::future::join(
            waiting,
            next_user_ids(&mut websocket.delivered, 1, "the frame's rows"),
        )
        .await;
        assert_eq!(rows, vec![2]);
        assert!(told.is_accepted(), "the frame's client is told {told:?}");
    }
    websocket.deliver(&connection, 3, 1).await;
    websocket.runtime.shutdown().await;
}

/// Each ingestor that answers has a part in what a connection's client is told, until it ends: once
/// a statement dropped one, a frame that the others deliver completes. After the last one was
/// dropped, the connection's next frame is refused before any ingestor takes it. Its client would
/// wait for an answer that never comes, and sends the frame again on a connection that opens without
/// one.
#[nervix_primitives::test]
async fn a_connection_ends_with_the_last_ingestor_that_answers_it() {
    let quiet = event_ingestor();
    let steady = named::<IngestorName>("steady_ingestor");
    let dropped = named::<IngestorName>("dropped_ingestor");
    let mut websocket =
        WebsocketDomain::running(&[buffering(&quiet), answering(&steady), answering(&dropped)])
            .await;
    let connection = websocket.upgrade();
    websocket.deliver(&connection, 1, 3).await;

    websocket
        .declare(&[buffering(&quiet), answering(&steady)])
        .await;
    websocket.deliver(&connection, 2, 2).await;

    websocket.declare(&[buffering(&quiet)]).await;
    assert!(!connection.send(3).await.is_accepted());
    let reopened = websocket.upgrade();
    for user_id in [3, 4] {
        websocket.deliver(&reopened, user_id, 1).await;
    }
    websocket.runtime.shutdown().await;
}
