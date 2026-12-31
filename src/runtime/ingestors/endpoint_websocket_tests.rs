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

use std::task::Poll;

use nervix_connector::{IngestMetadataRow, NoIngestHeaders};
use nervix_interconnect::{
    EntityGatePurpose,
    entity_drop::{DropReportAnswer, NodeDropReport},
};
use nervix_models::{
    ClusterNodeName, ClusterSchedule, CodecWireFormat, CoordinationIdentity, DiscardedWork,
    DiscardedWorkKind, DomainStatus, EndpointIngestMode, EndpointPauseResponse, EntityGateTargets,
    IngestQuiesceMode, ModelKind, ModelName, NodeRef, ScheduledDomain,
};
use nervix_primitives::time::Instant;
use nonzero_ext::nonzero;

use super::{
    tests::{
        EndpointIngestorFixture, apply_endpoint_ingestors, endpoint_ingestor_schedule,
        event_wire_format, fixture_domain, fixture_node, next_user_ids, pause_fixture_domain,
        reject_quiesce, start_endpoint_ingestors, subscribe_to_fixture_events,
    },
    *,
};
use crate::runtime::{
    endpoint::{EndpointAdmission, EndpointDispatchOutcome, EndpointPayload},
    endpoint_pause::EndpointFramePause,
    entity_gate::EntityGateLease,
    execution_build_error::ExecutionBuildError,
    relay_readers::RelayTryRecv,
};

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
        self.send_frame(&[user_id], None).await
    }

    /// Sends one frame that carries each of `user_ids` as a value of its own, one after the other.
    #[cfg(feature = "testing")]
    async fn send_values(&self, user_ids: &[i64]) -> EndpointDispatchOutcome {
        self.send_frame(user_ids, None).await
    }

    /// Sends one frame that carries `user_id`, as a connection whose client expects an answer does:
    /// the ingestors that keep the frame waiting register that with `pause`, and the connection can
    /// call the frame off there when its client's next one arrives.
    async fn send_with(&self, user_id: i64, pause: &EndpointFramePause) -> EndpointDispatchOutcome {
        self.send_frame(&[user_id], Some(pause)).await
    }

    async fn send_frame(
        &self,
        user_ids: &[i64],
        pause: Option<&EndpointFramePause>,
    ) -> EndpointDispatchOutcome {
        let values = user_ids
            .iter()
            .map(|user_id| format!(r#"{{"user_id":{user_id}}}"#))
            .collect::<Vec<_>>();
        self.route
            .dispatch_received(
                &self.runtime,
                EndpointPayload {
                    bytes: values.join("\n").as_bytes(),
                    metadata: IngestMetadataRow::headers(
                        &NoIngestHeaders,
                        &nervix_connector::NoIngestMetadata(0),
                    ),
                    received_at: Instant::now(),
                },
                &CancellationToken::new(),
                pause,
            )
            .await
    }
}

/// A running domain whose WebSocket endpoint's ingestors write one relay, with a subscription to
/// that relay.
struct WebsocketDomain {
    runtime: Runtime,
    domain: DomainName,
    /// The format of the one codec its ingestors read frames through.
    wire_format: CodecWireFormat,
    delivered: RelaySubscriptionReceiver,
}

impl WebsocketDomain {
    async fn running(ingestors: &[EndpointIngestorFixture<'_>]) -> Self {
        Self::reading(event_wire_format(), ingestors).await
    }

    /// A running domain whose `ingestors` read each frame through a codec of `wire_format`.
    async fn reading(
        wire_format: CodecWireFormat,
        ingestors: &[EndpointIngestorFixture<'_>],
    ) -> Self {
        let domain = domain("default");
        let runtime = Runtime::default();
        attach_loopback_cluster(&runtime, &fixture_node()).await;
        let runtime = start_endpoint_ingestors(
            runtime,
            &domain,
            EndpointType::Websockets,
            ingestors,
            wire_format.clone(),
        )
        .await;
        let delivered = subscribe_to_fixture_events(&runtime, &domain).await;
        Self {
            runtime,
            domain,
            wire_format,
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

    /// Waits until the ingestor's pause buffer holds exactly `frames` frames.
    async fn wait_until_kept(&self, frames: usize) {
        nervix_primitives::time::timeout(Duration::from_secs(10), async {
            loop {
                let kept = self
                    .runtime
                    .ingestor_quiesce_control(&self.domain, &event_ingestor(), Unit::SINGLE)
                    .expect("the ingestor has its quiesce")
                    .counters()
                    .buffered_records;
                if kept == frames {
                    break;
                }
                nervix_primitives::task::yield_now().await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("the pause buffer holds {frames} frames within ten seconds"));
    }

    /// Stops the running copy of the ingestor, as the change of the paused domain does.
    async fn stop_copy(&self) {
        self.stop_copy_of(&event_ingestor()).await;
    }

    /// Stops the running copy of `ingestor` alone.
    async fn stop_copy_of(&self, ingestor: &IngestorName) {
        self.runtime
            .stop_ingestor_unit(&self.domain, ingestor, Unit::SINGLE, RouteStop::Finish)
            .await
            .expect("the ingestor's copy stops");
    }

    /// Holds the ingestor as the statement that alters it does before it changes anything.
    async fn hold(&self) -> nervix_models::GateOperation {
        let hold = nervix_models::GateOperation::Coordination(CoordinationIdentity::new(
            named("coordinator"),
            1,
            1,
        ));
        self.runtime
            .engage_entity_gate_operation(
                &hold,
                &self.domain,
                &[],
                &EntityGateTargets::Entities(vec![NodeRef::new(
                    ModelKind::Ingestor,
                    ModelName::from(&event_ingestor()),
                )]),
                EntityGatePurpose::ModelAlteration,
                EntityGateLease {
                    deadline: Instant::now() + Duration::from_secs(60),
                    reason: "an alteration's hold",
                },
            )
            .await
            .expect("the alteration's hold engages");
        hold
    }

    /// Ends `hold` on this node, as its deadline does.
    async fn end_hold(&self, hold: &nervix_models::GateOperation) {
        self.runtime
            .release_entity_gate_operation(hold, &self.domain)
            .await
            .expect("the alteration's hold ends");
    }

    /// Installs a schedule in which exactly `ingestors` read the endpoint, as a statement that
    /// alters or drops one does.
    async fn declare(&self, ingestors: &[EndpointIngestorFixture<'_>]) {
        apply_endpoint_ingestors(
            &self.runtime,
            &self.domain,
            EndpointType::Websockets,
            ingestors,
            self.wire_format.clone(),
        )
        .await;
    }

    /// The schedule in which exactly `ingestors` read the endpoint and `node` runs each of them.
    fn schedule(
        &self,
        ingestors: &[EndpointIngestorFixture<'_>],
        node: &ClusterNodeName,
    ) -> ScheduledDomain {
        endpoint_ingestor_schedule(
            &self.domain,
            EndpointType::Websockets,
            ingestors,
            self.wire_format.clone(),
            node,
        )
    }

    /// Applies the committed revision in which the domain has `status` and runs `schedule`, as this
    /// node does before every node activates it: no ingestor starts yet.
    async fn install(&self, status: DomainStatus, schedule: ScheduledDomain) -> u64 {
        // Newer than each lifecycle the fixture installed before it.
        let revision = 100;
        self.runtime
            .apply_cluster_state(
                &fixture_node(),
                revision,
                &fixture_domain(&self.domain, status),
                &BTreeMap::new(),
                &ClusterSchedule::from_iter([schedule]),
            )
            .await
            .expect("the committed revision applies");
        revision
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

    /// Stops the node, and checks that the endpoint's relay holds no row the test has not read: a
    /// frame reaches it once from each ingestor that took it.
    async fn finish(mut self) {
        self.runtime.shutdown().await;
        assert!(
            !matches!(self.delivered.try_recv(), RelayTryRecv::Batch(_)),
            "the relay holds a row the test did not expect"
        );
    }
}

/// A statement that pauses the domain and rebuilds it, such as one that creates another ingestor,
/// stops the endpoint's ingestor and builds the domain's execution anew inside the pause. The
/// ingestor's next copy starts only after the pause has ended. A connection opened before the
/// statement goes on with that copy alone: its frames reach the relay once each, in order, and the
/// ingestor created after it opened reads none of them.
#[nervix_primitives::test]
async fn a_connection_streams_on_through_a_rebuild_of_its_domain() {
    let mut websocket = WebsocketDomain::buffering().await;
    let connection = websocket.upgrade();
    assert!(connection.send(1).await.is_accepted());

    websocket.pause();
    assert!(connection.send(2).await.is_accepted());
    let created = named::<IngestorName>("created_ingestor");
    let rebuilt = websocket.schedule(
        &[buffering(&event_ingestor()), buffering(&created)],
        &fixture_node(),
    );
    websocket.install(DomainStatus::Running, rebuilt).await;
    {
        let mut waiting = std::pin::pin!(connection.send(3));
        assert_eq!(
            futures_util::poll!(waiting.as_mut()),
            Poll::Pending,
            "a frame sent between the pause and the next copy waits for that copy"
        );
        websocket.start_next_copy().await;
        assert!(waiting.await.is_accepted());
    }
    assert!(connection.send(4).await.is_accepted());
    assert_eq!(
        next_user_ids(&mut websocket.delivered, 4, "the connection's frames").await,
        vec![1, 2, 3, 4]
    );
    websocket.finish().await;
}

/// A connection opened before a pause stays open when the endpoint's ingestor stops inside it and
/// the ingestor's next copy starts only after it: a frame it sends before the pause, while the pause
/// holds on either side of the stop, after the pause and once the next copy runs is taken each
/// time, and the frames reach the relay once each, in the order the connection sent them.
#[nervix_primitives::test]
async fn a_connection_streams_on_when_its_ingestors_next_copy_starts_after_the_pause() {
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
            Poll::Pending,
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
    websocket.finish().await;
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
    websocket.finish().await;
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
            Poll::Pending,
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
    websocket.finish().await;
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
    websocket.finish().await;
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
    websocket.finish().await;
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
            Poll::Pending,
            "the frame waits for the ingestor's next copy"
        );
        websocket.declare(&[]).await;
        let refused = nervix_primitives::time::timeout(Duration::from_secs(10), waiting)
            .await
            .expect("the frame's wait ends with its ingestor");
        assert!(!refused.is_accepted());
    }
    websocket.finish().await;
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
    websocket.finish().await;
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
    websocket.finish().await;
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
            Poll::Pending,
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
    websocket.finish().await;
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
    websocket.finish().await;
}

/// The next copies of an endpoint's ingestors start one after another. Meanwhile one ingestor may
/// take a frame at once, while another keeps it for its next copy. The client's next frame then does
/// not call the first one off: an ingestor has it already, and a client whose connection closed
/// without an answer would send it again. The frame waits for the ingestor that starts last, reaches
/// each ingestor once and is answered.
#[nervix_primitives::test]
async fn a_frame_one_ingestor_took_is_not_called_off_while_another_starts() {
    let running = event_ingestor();
    let starting = named::<IngestorName>("starting_ingestor");
    let mut websocket =
        WebsocketDomain::running(&[answering(&running), answering(&starting)]).await;
    let connection = websocket.upgrade();
    websocket.deliver(&connection, 1, 2).await;

    websocket.pause();
    websocket.stop_copy_of(&starting).await;
    websocket.end_pause();
    {
        let pause = EndpointFramePause::default();
        let mut waiting = std::pin::pin!(connection.send_with(2, &pause));
        assert_eq!(
            futures_util::poll!(waiting.as_mut()),
            Poll::Pending,
            "the frame's answer waits for both ingestors"
        );
        assert!(
            !pause.call_off(),
            "the running ingestor has the frame already"
        );
        websocket.start_next_copy().await;
        let (told, rows) = futures_util::future::join(
            waiting,
            next_user_ids(&mut websocket.delivered, 2, "the frame's rows"),
        )
        .await;
        assert_eq!(rows, vec![2, 2]);
        assert!(told.is_accepted(), "the frame's client is told {told:?}");
    }
    websocket.finish().await;
}

/// An endpoint can have an ingestor that answers its frames beside one that does not. During a pause
/// the second one keeps a frame as it arrives, so the client's next frame cannot call it off, although
/// the client still waits for the first one's answer.
#[nervix_primitives::test]
async fn a_frame_an_ingestor_kept_without_an_answer_is_not_called_off() {
    let quiet = event_ingestor();
    let steady = named::<IngestorName>("steady_ingestor");
    let mut websocket = WebsocketDomain::running(&[buffering(&quiet), answering(&steady)]).await;
    let connection = websocket.upgrade();
    websocket.deliver(&connection, 1, 2).await;

    websocket.pause();
    {
        let pause = EndpointFramePause::default();
        let mut waiting = std::pin::pin!(connection.send_with(2, &pause));
        assert_eq!(
            futures_util::poll!(waiting.as_mut()),
            Poll::Pending,
            "the frame's answer waits for the pause to end"
        );
        assert!(
            !pause.call_off(),
            "the ingestor that does not answer has the frame already"
        );
        websocket.end_pause();
        let (told, rows) = futures_util::future::join(
            waiting,
            next_user_ids(&mut websocket.delivered, 2, "the frame's rows"),
        )
        .await;
        assert_eq!(rows, vec![2, 2]);
        assert!(told.is_accepted(), "the frame's client is told {told:?}");
    }
    websocket.finish().await;
}

/// While every ingestor of an endpoint still holds a frame, the client's next frame calls it off at
/// all of them. The connection closes, and the client sends the frame again on its next one, where
/// each ingestor takes it once.
#[nervix_primitives::test]
async fn a_frame_called_off_while_every_ingestor_holds_it_reaches_none() {
    let first = event_ingestor();
    let second = named::<IngestorName>("second_ingestor");
    let mut websocket = WebsocketDomain::running(&[answering(&first), answering(&second)]).await;
    let connection = websocket.upgrade();
    websocket.pause();
    {
        let pause = EndpointFramePause::default();
        let mut waiting = std::pin::pin!(connection.send_with(1, &pause));
        assert_eq!(
            futures_util::poll!(waiting.as_mut()),
            Poll::Pending,
            "the frame waits for the pause to end"
        );
        assert!(pause.call_off(), "no ingestor has the frame yet");
    }
    websocket.end_pause();
    let reopened = websocket.upgrade();
    websocket.deliver(&reopened, 1, 2).await;
    websocket.finish().await;
}

/// Altering an ingestor holds it only until the hold's deadline, which can pass before the
/// ingestor's next copy has started. What its quiesce kept belongs to the ingestor and not to the
/// hold: the next copy delivers it. The connection goes on, and a frame it sends in between waits for
/// that copy.
#[nervix_primitives::test]
async fn what_an_alteration_kept_outlives_its_hold() {
    let mut websocket = WebsocketDomain::buffering().await;
    let connection = websocket.upgrade();
    assert!(connection.send(1).await.is_accepted());

    let hold = websocket.hold().await;
    assert!(connection.send(2).await.is_accepted());
    websocket.stop_copy().await;
    assert!(connection.send(3).await.is_accepted());
    websocket.end_hold(&hold).await;
    {
        let mut waiting = std::pin::pin!(connection.send(4));
        assert_eq!(
            futures_util::poll!(waiting.as_mut()),
            Poll::Pending,
            "a frame sent between the hold and the next copy waits for that copy"
        );
        websocket.start_next_copy().await;
        assert!(waiting.await.is_accepted());
    }
    assert!(connection.send(5).await.is_accepted());
    assert_eq!(
        next_user_ids(&mut websocket.delivered, 5, "the connection's frames").await,
        vec![1, 2, 3, 4, 5]
    );
    websocket.finish().await;
}

/// An ingestor's copy can also stop outside any pause, as on a node that reaches an alteration only
/// after its hold has ended. Its connections stay with the ingestor: a frame waits for the next copy,
/// and its client is told that it completed only once every ingestor of the endpoint delivered it.
#[nervix_primitives::test]
async fn a_connection_keeps_an_ingestor_that_restarts_outside_a_pause() {
    let steady = event_ingestor();
    let restarting = named::<IngestorName>("restarting_ingestor");
    let mut websocket =
        WebsocketDomain::running(&[answering(&steady), answering(&restarting)]).await;
    let connection = websocket.upgrade();
    websocket.deliver(&connection, 1, 2).await;

    websocket.stop_copy_of(&restarting).await;
    {
        let mut waiting = std::pin::pin!(connection.send(2));
        assert_eq!(
            futures_util::poll!(waiting.as_mut()),
            Poll::Pending,
            "the frame's answer waits for both ingestors"
        );
        websocket.start_next_copy().await;
        let (told, rows) = futures_util::future::join(
            waiting,
            next_user_ids(&mut websocket.delivered, 2, "the frame's rows"),
        )
        .await;
        assert_eq!(rows, vec![2, 2]);
        assert!(told.is_accepted(), "the frame's client is told {told:?}");
    }
    websocket.deliver(&connection, 3, 2).await;
    websocket.finish().await;
}

/// A copy can stop outside any pause after it took a frame and before the graph acknowledged that
/// frame. The ingestor goes on, so the frame's client is told that it completed once it was
/// delivered.
#[nervix_primitives::test]
async fn a_frame_a_stopped_copy_took_is_answered_once_it_was_delivered() {
    let mut websocket = WebsocketDomain::running(&[answering(&event_ingestor())]).await;
    let connection = websocket.upgrade();
    let mut waiting = std::pin::pin!(connection.send(1));
    assert_eq!(
        futures_util::poll!(waiting.as_mut()),
        Poll::Pending,
        "the frame's answer waits until the relay handed on its row"
    );
    let (told, rows) = futures_util::future::join(waiting, async {
        websocket.stop_copy().await;
        next_user_ids(&mut websocket.delivered, 1, "the frame's row").await
    })
    .await;
    assert!(told.is_accepted(), "the frame's client is told {told:?}");
    assert_eq!(rows, vec![1]);
    websocket.finish().await;
}

/// A copy can also stop after it took a frame out of the pause buffer and before the graph
/// acknowledged that frame, as when the pause ended at its limit before the node stopped the copy.
/// The frame's client is told that it completed once it was delivered, as the client of a frame the
/// copy took live is.
#[nervix_primitives::test]
async fn a_kept_frame_a_stopped_copy_replayed_is_answered_once_it_was_delivered() {
    let mut websocket = WebsocketDomain::running(&[answering(&event_ingestor())]).await;
    // The rest of the graph, which acknowledges the frame's row once it has worked it off.
    let events = websocket
        .runtime
        .relay_fanout(&websocket.domain, &named("events"))
        .expect("the domain runs its relay");
    let mut graph = events.register_reader(&test_reader("after_events"), AckMode::Attached);
    let connection = websocket.upgrade();

    websocket.pause();
    {
        let mut waiting = std::pin::pin!(connection.send(1));
        assert_eq!(
            futures_util::poll!(waiting.as_mut()),
            Poll::Pending,
            "the pause keeps the frame"
        );
        websocket.wait_until_kept(1).await;
        websocket.end_pause();
        websocket.wait_until_kept(0).await;
        websocket.stop_copy().await;
        assert_eq!(
            futures_util::poll!(waiting.as_mut()),
            Poll::Pending,
            "the frame's answer waits until the graph acknowledged its row"
        );
        let working_off = async {
            graph
                .recv()
                .await
                .expect("the graph reads the frame's row")
                .ack_success();
            next_user_ids(&mut websocket.delivered, 1, "the connection's frame").await
        };
        let (told, rows) = futures_util::future::join(waiting, working_off).await;
        assert!(told.is_accepted(), "the frame's client is told {told:?}");
        assert_eq!(rows, vec![1]);
    }
    drop(graph);
    websocket.finish().await;
}

/// One frame can carry many values, which its ingestor decodes in pieces. A copy that stops between
/// two pieces of a frame it took out of the pause buffer delivers the rest of it first, since no
/// next copy finds that rest anywhere: neither when the client was told at once that the frame was
/// taken, nor when it still waits for the frame's outcome.
#[cfg(feature = "testing")]
#[nervix_primitives::test]
async fn a_stopping_copy_delivers_the_rest_of_a_kept_frame_it_decodes_in_pieces() {
    use super::tests::unfolding_wire_format;

    let codec = named::<ModelName>("event_json");
    let ingestor = event_ingestor();
    for fixture in [buffering(&ingestor), answering(&ingestor)] {
        let mode = fixture.mode.clone();
        let mut websocket = WebsocketDomain::reading(unfolding_wire_format(), &[fixture]).await;
        let connection = websocket.upgrade();
        websocket.pause();
        let sent =
            nervix_primitives::task::spawn(async move { connection.send_values(&[1, 2, 3]).await });
        websocket.wait_until_kept(1).await;

        let faults = &websocket.runtime.inner.fault_injection;
        faults.hold_payload_decoding(codec.clone(), 1);
        websocket.end_pause();
        nervix_primitives::time::timeout(
            Duration::from_secs(10),
            faults.wait_for_payload_decoding_hold(&codec),
        )
        .await
        .expect("the copy decodes the frame's first value");
        {
            let mut stopping = std::pin::pin!(websocket.stop_copy());
            assert!(
                nervix_primitives::time::timeout(Duration::from_millis(200), stopping.as_mut())
                    .await
                    .is_err(),
                "the stop waits until the copy delivered the rest of the frame: {mode:?}"
            );
            faults.release_payload_decoding_hold(&codec);
            stopping.await;
        }
        assert_eq!(
            next_user_ids(&mut websocket.delivered, 3, "the frame's values").await,
            vec![1, 2, 3],
            "{mode:?}"
        );
        let told = nervix_primitives::time::timeout(Duration::from_secs(10), sent)
            .await
            .expect("the frame's client is told within ten seconds")
            .expect("the connection's task does not panic");
        assert!(told.is_accepted(), "the frame's client is told {told:?}");
        websocket.finish().await;
    }
}

/// A rebuild that fails partway has already stopped the domain's execution, and a frame a pause kept
/// waits for the next attempt. Once the cluster schedules nothing of the domain any more, no attempt
/// follows, so the frame is refused and its client told.
#[nervix_primitives::test]
async fn a_frame_a_failed_rebuild_left_waiting_is_refused_once_its_domain_is_gone() {
    let websocket = WebsocketDomain::running(&[answering(&event_ingestor())]).await;
    let connection = websocket.upgrade();
    websocket.pause();
    {
        let mut waiting = std::pin::pin!(connection.send(1));
        assert_eq!(
            futures_util::poll!(waiting.as_mut()),
            Poll::Pending,
            "the pause keeps the frame"
        );

        // The next execution of a paced domain needs a committed clock, which this revision lacks.
        let paced = BTreeMap::from([(
            websocket.domain.clone(),
            paced_domain_state(websocket.domain.as_str()),
        )]);
        let created = named::<IngestorName>("created_ingestor");
        let unbuildable = websocket.schedule(
            &[answering(&event_ingestor()), buffering(&created)],
            &fixture_node(),
        );
        let failure = websocket
            .runtime
            .apply_cluster_state(
                &fixture_node(),
                100,
                &paced,
                &BTreeMap::new(),
                &ClusterSchedule::from_iter([unbuildable]),
            )
            .await
            .expect_err("the rebuild fails once it stopped the domain's execution");
        assert!(
            matches!(
                failure.downcast_ref::<ExecutionBuildError>(),
                Some(ExecutionBuildError::BindDomainClock)
            ),
            "the missing clock fails the rebuild: {failure:#}"
        );
        assert!(
            !websocket
                .runtime
                .inner
                .executions
                .contains_key(&websocket.domain)
        );
        assert_eq!(
            futures_util::poll!(waiting.as_mut()),
            Poll::Pending,
            "the frame waits for the next attempt"
        );

        websocket
            .runtime
            .apply_cluster_state(
                &fixture_node(),
                101,
                &paced,
                &BTreeMap::new(),
                &ClusterSchedule::from_iter([]),
            )
            .await
            .expect("a revision that schedules nothing applies");
        let refused = nervix_primitives::time::timeout(Duration::from_secs(10), waiting)
            .await
            .expect("no frame waits for a domain the cluster no longer schedules");
        assert!(!refused.is_accepted());
    }
    assert!(
        websocket
            .runtime
            .ingestor_quiesce_control(&websocket.domain, &event_ingestor(), Unit::SINGLE)
            .is_none()
    );
    websocket.finish().await;
}

/// A statement can drop an ingestor while a failed rebuild has left the domain no execution to drop it
/// from. The revision that is installed next runs no such ingestor, so what its pause kept ends
/// there, whatever the ingestor read: the pause of one that reads no endpoint ends with it as well.
#[nervix_primitives::test]
async fn an_ingestor_the_installed_revision_lacks_leaves_nothing_a_pause_kept() {
    let websocket = WebsocketDomain::buffering().await;
    let dropped = named::<IngestorName>("dropped_ingestor");
    let quiesce = test_ingestor_quiesce_control(
        &websocket.runtime,
        &websocket.domain,
        &dropped,
        IngestQuiesceMode::Buffer {
            max_size: "1KiB".to_string(),
            overflow: IngestQuiesceOverflow::DropOldest,
        },
    );
    websocket.runtime.inner.ingestor_quiescence.insert(
        DomainNodeUnitRef::new(
            DomainNodeRef::node_in(
                websocket.domain.clone(),
                ModelKind::Ingestor,
                dropped.clone(),
            ),
            Unit::SINGLE,
        ),
        quiesce.clone(),
    );
    websocket.pause();
    assert!(matches!(
        quiesce.intake(
            BufferedIngestPayload::new(
                b"kept",
                BufferedIngestMetadata::without_headers(),
                Timestamp::from_unix_nanos(1),
            ),
            false,
        ),
        IngestorQuiesceIntake::Buffered
    ));

    let created = named::<IngestorName>("created_ingestor");
    let rebuilt = websocket.schedule(
        &[buffering(&event_ingestor()), buffering(&created)],
        &fixture_node(),
    );
    websocket.install(DomainStatus::Running, rebuilt).await;
    let left = |ingestor: &IngestorName| {
        websocket
            .runtime
            .ingestor_quiesce_control(&websocket.domain, ingestor, Unit::SINGLE)
    };
    assert!(left(&event_ingestor()).is_some());
    assert!(
        left(&dropped).is_none(),
        "no copy of the dropped ingestor delivers what its pause kept"
    );
    assert_eq!(quiesce.counters().dropped_total, 1);
    websocket.start_next_copy().await;
    websocket.finish().await;
}

/// A client that connects while the endpoint's only ingestor restarts outside any pause is let in,
/// and the ingestor's next copy delivers what it sends.
#[nervix_primitives::test]
async fn an_upgrade_while_an_ingestor_restarts_outside_a_pause_is_let_in() {
    let mut websocket = WebsocketDomain::buffering().await;
    websocket.stop_copy().await;

    let connection = websocket.upgrade();
    assert_eq!(connection.refusal(), None);
    {
        let mut waiting = std::pin::pin!(connection.send(1));
        assert_eq!(
            futures_util::poll!(waiting.as_mut()),
            Poll::Pending,
            "the frame waits for the ingestor's next copy"
        );
        websocket.start_next_copy().await;
        assert!(waiting.await.is_accepted());
    }
    assert_eq!(
        next_user_ids(&mut websocket.delivered, 1, "the connection's frame").await,
        vec![1]
    );
    websocket.finish().await;
}

/// A change can leave this node without an ingestor another node goes on running. No copy of it
/// starts here again, so a connection is turned away at once and its client connects elsewhere.
#[nervix_primitives::test]
async fn a_node_an_ingestor_left_turns_its_connections_away() {
    let mut websocket = WebsocketDomain::buffering().await;
    let connection = websocket.upgrade();
    assert!(connection.send(1).await.is_accepted());
    assert_eq!(
        next_user_ids(&mut websocket.delivered, 1, "the connection's frame").await,
        vec![1]
    );

    websocket.pause();
    let elsewhere = ClusterNodeName::parse("node-2").expect("valid node name");
    let moved = websocket.schedule(&[buffering(&event_ingestor())], &elsewhere);
    websocket.install(DomainStatus::Running, moved).await;
    let refused = nervix_primitives::time::timeout(Duration::from_secs(10), connection.send(2))
        .await
        .expect("no frame waits here for a copy that runs on another node");
    assert!(!refused.is_accepted());
    assert_eq!(
        websocket.upgrade().refusal(),
        Some(EndpointDispatchOutcome::NoAck(EndpointAdmission::default()))
    );
    websocket.finish().await;
}

/// Stopping a domain ends the intake of its endpoints also while an ingestor of it has no running
/// copy: a frame is refused at once, since no next copy will deliver it.
#[nervix_primitives::test]
async fn a_stopping_domain_refuses_a_frame_its_ingestor_has_no_copy_for() {
    let websocket = WebsocketDomain::buffering().await;
    let connection = websocket.upgrade();
    websocket.pause();
    websocket.stop_copy().await;
    websocket.end_pause();

    websocket
        .runtime
        .engage_domain_stop_intake(&websocket.domain);
    let refused = nervix_primitives::time::timeout(Duration::from_secs(10), connection.send(1))
        .await
        .expect("a stopping domain keeps no frame for a next copy");
    assert!(!refused.is_accepted());
    websocket.finish().await;
}

/// A pause can begin before the next copy of an ingestor an earlier one stopped has started. The
/// ingestor's quiesce answers for it all the same: `RESPOND IMMEDIATE` tells the client at once that
/// its frame was taken.
#[nervix_primitives::test]
async fn a_pause_keeps_a_frame_while_its_ingestor_has_no_copy() {
    let mut websocket = WebsocketDomain::buffering().await;
    let connection = websocket.upgrade();
    websocket.pause();
    websocket.stop_copy().await;
    websocket.end_pause();

    websocket.pause();
    {
        let mut kept = std::pin::pin!(connection.send(1));
        let Poll::Ready(told) = futures_util::poll!(kept.as_mut()) else {
            panic!("the pause keeps the frame at once");
        };
        assert!(told.is_accepted(), "the frame's client is told {told:?}");
    }
    websocket.end_pause();
    websocket.start_next_copy().await;
    assert_eq!(
        next_user_ids(&mut websocket.delivered, 1, "the connection's frame").await,
        vec![1]
    );
    websocket.finish().await;
}

/// A statement that drops an ingestor reports what the ingestor had kept, also when it has no running
/// copy at that moment.
#[nervix_primitives::test]
async fn a_drop_reports_what_an_ingestor_without_a_copy_had_kept() {
    let websocket = WebsocketDomain::buffering().await;
    let connection = websocket.upgrade();
    websocket.pause();
    assert!(connection.send(1).await.is_accepted());
    websocket.stop_copy().await;

    let dropped = websocket.schedule(&[], &fixture_node());
    let revision = websocket.install(DomainStatus::Paused, dropped).await;
    let report = websocket
        .runtime
        .drop_report_once_applied(&websocket.domain, revision, None)
        .await;
    assert_eq!(
        report,
        DropReportAnswer::Reported(NodeDropReport {
            counts: vec![DiscardedWork {
                entity_kind: ModelKind::Ingestor,
                entity: ModelName::from(&event_ingestor()),
                kind: DiscardedWorkKind::RetainedPayloads,
                items: 1,
            }],
            relay_messages: Vec::new(),
        })
    );
    websocket.finish().await;
}
