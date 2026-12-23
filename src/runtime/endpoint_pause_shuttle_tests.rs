//! Interleavings of the endpoint pause buffer with resume, a client's departure and the next copy of
//! its ingestor.
//!
//! Layer: test harness.
//! - **Owns.** Evidence that expiry and disconnect cannot replay an unadmitted request, that a
//!   connection's frames cross a statement that replaces its ingestor's copy once and in order, that
//!   a frame is called off at every ingestor or at none, and that the ingestors a drop leaves answer
//!   a frame that waited at the dropped one too.
//! - **Depends on.** The production pause buffer, response owner, route table and Shuttle runner.
//! - **Must not know.** Listener sockets, graphs or elapsed wall time.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "checks the endpoint pause queue and its waiting response"
    )
)]

use std::collections::BTreeMap;

use ahash::HashMap;
use meticulous::OptionExt as _;
use nervix_connector::{IngestMetadataRow, NoIngestHeaders, NoIngestMetadata};
use nervix_model_harness::shuttle::check_interleavings;
use nervix_models::{
    DomainName, DomainNodeRef, EndpointPauseResponse, EndpointType, HttpIngestorEntity,
    IngestQuiesceMode, IngestorEntityKind, IngestorName, ModelKind, Timestamp, Unit,
};
use nervix_primitives::{
    sync::blocking::Mutex,
    task::{spawn, yield_now},
};

use super::*;
use crate::{
    metrics::RuntimeMetrics,
    runtime::{
        HttpRouteKey, NodeQuiesceCounters, RoutedEndpoint,
        endpoint::{EndpointDispatchOutcome, EndpointShare, dispatch_endpoint_bindings},
        endpoint_acknowledgement::{EndpointReplies, EndpointRequestReply},
        endpoint_route_table::{
            DomainRoutes, EndpointHandoff, EndpointIntakeRoute, EndpointIntakeRoutes,
            RevisionRoutes, RouteVisibility,
        },
        ingestor_quiesce::{EndpointPauseIntake, IngestorQuiesceCause, IngestorQuiesceEnd},
    },
};

#[derive(Clone, Copy)]
enum ClientEnding {
    Deadline,
    Disconnect,
}

/// The open quiesce of an ingestor that buffers a pause's requests and replies as `response` says.
fn buffering_control(response: EndpointPauseResponse) -> Arc<IngestorQuiesceControl> {
    let metrics = RuntimeMetrics::default();
    let labels = metrics.register_ingestor_quiesce(
        &DomainName::parse("endpoint_check").assured("a valid domain"),
        &IngestorName::parse("incoming").assured("a valid ingestor"),
        Unit::SINGLE,
        None,
        IngestorEntityKind::Http(HttpIngestorEntity::Endpoint),
    );
    Arc::new(IngestorQuiesceControl::new(
        IngestQuiesceMode::EndpointBuffer {
            max_size: "1KiB".to_owned(),
            response,
        },
        metrics,
        labels,
    ))
}

fn pause_control() -> Arc<IngestorQuiesceControl> {
    let control = buffering_control(EndpointPauseResponse::AfterResume);
    control.engage(IngestorQuiesceCause::EntityHold);
    control
}

fn ending_races_resume(ending: ClientEnding) {
    shuttle::future::block_on(async move {
        let control = pause_control();
        let (buffered, is_buffered) = oneshot::channel();
        let (finish, client_ends) = oneshot::channel();
        let client_control = control.clone();
        let client = spawn(async move {
            let metadata = IngestMetadataRow::headers(&NoIngestHeaders, &NoIngestMetadata(4));
            let EndpointPauseIntake::Waiting(wait) = client_control.pause_endpoint(
                &Arc::new(NodeQuiesceCounters::default()),
                b"held",
                metadata,
                Timestamp::from_unix_nanos(1),
                None,
                None,
            ) else {
                panic!("a body within capacity must wait behind the engaged hold");
            };
            buffered
                .send(())
                .assured("the replay task waits for the body");
            let shutdown = CancellationToken::new();
            let end = async {
                client_ends
                    .await
                    .assured("the harness ends the client wait");
            };
            match ending {
                ClientEnding::Deadline => Some(wait.finish_until(&shutdown, end).await),
                ClientEnding::Disconnect => nervix_primitives::select! {
                    biased;
                    reply = wait.finish_until(&shutdown, pending()) => Some(reply),
                    () = end => None,
                },
            }
        });
        is_buffered
            .await
            .assured("the client placed its body in the queue");
        let replay_control = control.clone();
        let replay = spawn(async move {
            replay_control.release(IngestorQuiesceCause::EntityHold);
            let Some(retained) = replay_control.take_buffered() else {
                return false;
            };
            let reply = retained
                .reply()
                .assured("the retained body has a waiting client");
            if !reply.admit() {
                retained.refuse_endpoint();
                return false;
            }
            let mut delivery = retained.into_endpoint(&replay_control);
            assert_eq!(delivery.payload.payload(), b"held");
            delivery
                .reply
                .take()
                .assured("the admitted body owns the reply")
                .answer(EndpointPauseOutcome::Finished(
                    EndpointRequestOutcome::Completed,
                ));
            true
        });
        // The replay may already have completed the session before the client event is sent.
        let _ = finish.send(());
        let outcome = client.await.assured("the client path must terminate");
        let admitted = replay.await.assured("the replay path must terminate");
        match outcome {
            Some(EndpointRequestOutcome::NotAdmitted(EndpointAdmissionRefusal::PauseExpired)) => {
                assert!(!admitted);
            }
            Some(
                EndpointRequestOutcome::Completed
                | EndpointRequestOutcome::ProcessingFailed(ClientProcessingFailure::AckTimedOut),
            ) => {
                assert!(admitted);
            }
            None => assert!(matches!(ending, ClientEnding::Disconnect)),
            other => panic!("unexpected outcome while racing a pause ending: {other:?}"),
        }
        assert_eq!(control.counters().buffered_records, 0);
        assert_eq!(control.counters().buffered_bytes, 0);
        assert_eq!(control.counters().dropped_total, u64::from(!admitted));
        assert!(control.take_buffered().is_none());
    });
}

#[test]
fn shuttle_endpoint_pause_deadline_and_resume_resolve_the_body_once() {
    check_interleavings(|| ending_races_resume(ClientEnding::Deadline));
}

#[test]
fn shuttle_endpoint_pause_disconnect_and_resume_resolve_the_body_once() {
    check_interleavings(|| ending_races_resume(ClientEnding::Disconnect));
}

fn disconnect_races_returning_the_body() {
    shuttle::future::block_on(async {
        let control = pause_control();
        let (buffered, is_buffered) = oneshot::channel();
        let (disconnect, disconnected) = oneshot::channel();
        let client_control = control.clone();
        let client = spawn(async move {
            let EndpointPauseIntake::Waiting(wait) = client_control.pause_endpoint(
                &Arc::new(NodeQuiesceCounters::default()),
                b"held",
                IngestMetadataRow::headers(&NoIngestHeaders, &NoIngestMetadata(4)),
                Timestamp::from_unix_nanos(1),
                None,
                None,
            ) else {
                panic!("the buffer has room for the request");
            };
            buffered.send(()).assured("the model waits for retention");
            disconnected.await.assured("the model ends the client wait");
            drop(wait);
        });
        is_buffered.await.assured("the client has retained a body");
        control.release(IngestorQuiesceCause::EntityHold);
        let (taken, is_taken) = oneshot::channel();
        let (interrupt, interrupted) = oneshot::channel();
        let replay_control = control.clone();
        let replay = spawn(async move {
            let retained = replay_control
                .take_buffered()
                .assured("replay takes the retained body after resume");
            replay_control.engage(IngestorQuiesceCause::EntityHold);
            taken
                .send(())
                .assured("the model waits for the second hold");
            interrupted.await.assured("the model interrupts replay");
            drop(retained);
        });
        is_taken
            .await
            .assured("the body is out while the ingestor pauses again");
        disconnect.send(()).assured("the client is still waiting");
        interrupt.send(()).assured("replay is held on interruption");
        client.await.assured("the client path terminates");
        replay.await.assured("the replay path terminates");
        assert_eq!(control.counters().buffered_records, 0);
        assert_eq!(control.counters().dropped_total, 1);
        control.release(IngestorQuiesceCause::EntityHold);
        assert!(control.take_buffered().is_none());
    });
}

#[test]
fn shuttle_endpoint_pause_disconnect_removes_the_body_when_replay_is_interrupted() {
    check_interleavings(disconnect_races_returning_the_body);
}

/// Invariant: a request its ingestor let in before a statement paused the domain takes its
/// ingestion time wherever the pause lands. Applying a pause publishes it in the domain's clock
/// and then engages the ingestors' quiesce, so a request can be let in live and read the clock
/// after the pause was published. The pause holds new intake through the quiesce alone: the
/// request is either let in live and takes its time, or kept in the pause buffer.
#[test]
fn shuttle_endpoint_a_request_admitted_before_a_pause_takes_its_ingestion_time() {
    check_interleavings(admitted_request_races_a_pause);
}

fn admitted_request_races_a_pause() {
    shuttle::future::block_on(async {
        let domain = DomainName::parse("endpoint_check").assured("a valid domain");
        let ingestor = IngestorName::parse("incoming").assured("a valid ingestor");
        let mut state = crate::runtime::unpaced_domain_state(domain.as_str());
        let lifecycle = crate::runtime::DomainClockLifecycle::new(domain.clone());
        lifecycle.synchronize(&state, &crate::runtime::test_domain_clock_authority());
        let metrics = RuntimeMetrics::default();
        let labels = metrics.register_ingestor_quiesce(
            &domain,
            &ingestor,
            Unit::SINGLE,
            None,
            IngestorEntityKind::Http(HttpIngestorEntity::Endpoint),
        );
        let control = Arc::new(IngestorQuiesceControl::new(
            IngestQuiesceMode::EndpointBuffer {
                max_size: "1KiB".to_owned(),
                response: EndpointPauseResponse::Immediate,
            },
            metrics,
            labels,
        ));

        state.status = nervix_models::DomainStatus::Paused;
        let pausing = {
            let lifecycle = lifecycle.clone();
            let control = control.clone();
            spawn(async move {
                lifecycle.synchronize(&state, &crate::runtime::test_domain_clock_authority());
                control.engage(IngestorQuiesceCause::DomainPause);
            })
        };
        let metadata = IngestMetadataRow::headers(&NoIngestHeaders, &NoIngestMetadata(8));
        let work = Arc::new(NodeQuiesceCounters::default());
        let arrived = Timestamp::from_unix_nanos(1);
        match control.pause_endpoint(&work, b"admitted", metadata, arrived, None, None) {
            EndpointPauseIntake::Live(_admitted) => {
                lifecycle.ingestion_time(&domain, &ingestor).assured(
                    "a request let in before the quiesce takes its ingestion time wherever the \
                     pause lands",
                );
            }
            EndpointPauseIntake::Buffered => {}
            EndpointPauseIntake::Waiting(_) | EndpointPauseIntake::Refused { .. } => {
                panic!("an open BUFFER RESPOND IMMEDIATE quiesce lets a request in or keeps it")
            }
        }
        pausing.await.assured("the pausing task terminates");
    });
}

/// Invariant: a request that a stand-in keeps once the quiesce has ended reaches the ingestor's next
/// copy wherever the request lands in that copy's replay loop. The copy registers
/// for the retention's notification before it looks at the buffer again, so the request never
/// waits for a later change; a missed notification would leave the replay parked with no runnable
/// task, which Shuttle reports as a deadlock.
#[test]
fn shuttle_endpoint_a_request_a_stand_in_keeps_wakes_the_next_copys_replay() {
    check_interleavings(a_request_a_stand_in_keeps_wakes_the_next_copys_replay);
}

fn a_request_a_stand_in_keeps_wakes_the_next_copys_replay() {
    shuttle::future::block_on(async {
        let control = buffering_control(EndpointPauseResponse::Immediate);
        let replay_control = control.clone();
        let replay = spawn(async move {
            let mut observation = replay_control.observation();
            loop {
                if let Some(retained) = replay_control.take_buffered() {
                    return retained.finish().payload().to_vec();
                }
                replay_control
                    .wait_for_change_or_delivery(&mut observation)
                    .await;
            }
        });
        let metadata = IngestMetadataRow::headers(&NoIngestHeaders, &NoIngestMetadata(4));
        let EndpointPauseIntake::Waiting(_waiting) =
            control.hold_endpoint(b"kept", metadata, Timestamp::from_unix_nanos(1), None, None)
        else {
            panic!("a stand-in keeps a request for the next copy once the quiesce has ended");
        };
        assert_eq!(
            replay.await.assured("the replay task terminates"),
            b"kept".to_vec(),
            "the next copy delivers the request the stand-in kept"
        );
    });
}

/// What takes the frames of the connection below at its ingestor's seat.
enum ConnectionIntake {
    /// A running copy of the ingestor.
    Copy,
    /// The stand-in a stopped copy left.
    StandIn,
}

/// The frames the connection sends, one after the other.
const FRAMES: [&[u8]; 3] = [b"first", b"second", b"third"];

/// The frames the ingestor's copies handed to the graph, in that order.
type DeliveredFrames = Arc<Mutex<Vec<Vec<u8>>>>;

/// Sends one frame of an open connection, as its endpoint does: through whoever has the ingestor's
/// seat when the frame arrives, and holding the next frame until this one is let in, kept or
/// answered.
async fn send_frame(
    opened: &EndpointIntakeRoute<ConnectionIntake>,
    control: &IngestorQuiesceControl,
    delivered: &DeliveredFrames,
    frame: &[u8],
) {
    let Some(EndpointHandoff { lease, token }) = opened.borrow_for_handoff().pop() else {
        panic!("a statement that replaces the ingestor's copy turns no frame away");
    };
    let measured = NoIngestMetadata(frame.len());
    let metadata = IngestMetadataRow::headers(&NoIngestHeaders, &measured);
    let arrived = Timestamp::from_unix_nanos(1);
    let work = Arc::new(NodeQuiesceCounters::default());
    let intake = match lease.intake() {
        ConnectionIntake::Copy => {
            control.pause_endpoint(&work, frame, metadata, arrived, None, None)
        }
        ConnectionIntake::StandIn => control.hold_endpoint(frame, metadata, arrived, None, None),
    };
    match intake {
        EndpointPauseIntake::Live(admitted) => {
            // The copy decodes the frame before it hands the records over, and its stop waits.
            yield_now().await;
            delivered.lock().push(frame.to_vec());
            drop(admitted);
            drop(token);
        }
        EndpointPauseIntake::Buffered => {}
        EndpointPauseIntake::Waiting(wait) => {
            drop(token);
            let outcome = wait
                .finish_until(&CancellationToken::new(), pending())
                .await;
            assert_eq!(outcome, EndpointRequestOutcome::Completed);
        }
        EndpointPauseIntake::Refused { cause, .. } => {
            panic!("the pause buffer has room for every frame, but refused one: {cause:?}")
        }
    }
}

/// Delivers what the quiesce kept, oldest first, as a copy of the ingestor does while it runs, until
/// the connection sent its last frame and nothing is left. A frame its connection no longer waits
/// for is discarded.
async fn replay_kept_frames(
    control: &Arc<IngestorQuiesceControl>,
    delivered: &DeliveredFrames,
    sent: &CancellationToken,
) {
    let mut observation = control.observation();
    loop {
        let all_sent = sent.is_cancelled();
        if let Some(retained) = control.take_buffered() {
            let frame = retained.payload().payload().to_vec();
            yield_now().await;
            let Some(reply) = retained.reply() else {
                delivered.lock().push(frame);
                retained.finish();
                continue;
            };
            if !reply.admit() {
                retained.refuse_endpoint();
                continue;
            }
            delivered.lock().push(frame);
            let mut delivery = retained.into_endpoint(control);
            delivery
                .reply
                .take()
                .assured("the admitted frame owns the reply")
                .answer(EndpointPauseOutcome::Finished(
                    EndpointRequestOutcome::Completed,
                ));
            continue;
        }
        if all_sent {
            return;
        }
        // The depth-first exploration admits no random choice, and both arms look again.
        nervix_primitives::select! {
            biased;
            () = control.wait_for_change_or_delivery(&mut observation) => {}
            () = sent.cancelled() => {}
        }
    }
}

/// How a statement replaces the copy of the connection's ingestor below.
#[derive(Clone, Copy)]
enum Replacement {
    /// The copy stops inside a pause that ends before the next copy starts.
    InsideAPause,
    /// No pause holds the ingestor, as when an alteration outlasts its hold.
    OutsideAPause,
}

/// Invariant: a statement that stops the copy of a connection's ingestor and later starts the next
/// one turns no frame of the connection away, and the ingestor delivers each once, in the order the
/// connection sent them. That holds wherever a frame lands: let in live by either copy, kept by the
/// pause, or kept by the stand-in while no pause holds the ingestor.
fn a_connections_frames_cross_a_rebuild_once_and_in_order(
    response: EndpointPauseResponse,
    replacement: Replacement,
) {
    shuttle::future::block_on(async move {
        let domain = DomainName::parse("endpoint_check").assured("a valid domain");
        let ingestor = IngestorName::parse("incoming").assured("a valid ingestor");
        let identity = DomainNodeRef::node_in(domain.clone(), ModelKind::Ingestor, ingestor);
        let key = HttpRouteKey {
            host: "edge.example.com".to_owned(),
            path: "/events".to_owned(),
        };
        let declared = DomainRoutes {
            visibility: RouteVisibility::Published,
            definitions: HashMap::from_iter([(
                key.clone(),
                RoutedEndpoint {
                    kind: nervix_models::EndpointKind::Websockets {
                        signaling_protocol: None,
                    },
                },
            )]),
        };
        let revision = RevisionRoutes {
            domains: BTreeMap::from([(domain.clone(), declared)]),
            ..RevisionRoutes::default()
        };
        let replies = match response {
            EndpointPauseResponse::Immediate => EndpointReplies::Unanswered,
            EndpointPauseResponse::AfterResume => EndpointReplies::Acknowledged,
        };
        let control = buffering_control(response);
        let routes = Arc::new(EndpointIntakeRoutes::default());
        routes.install_revision(&revision);
        let keys = [key];
        let stopping = routes.bind(identity.clone(), ConnectionIntake::Copy, replies, &keys);
        let opened = routes
            .resolve(&keys[0].host, &keys[0].path)
            .into_route()
            .assured("the connection opened on the published route");
        let delivered: DeliveredFrames = Arc::new(Mutex::new(Vec::new()));
        let sent = CancellationToken::new();

        let statement = {
            let control = control.clone();
            let delivered = delivered.clone();
            let sent = sent.clone();
            spawn(async move {
                if let Replacement::InsideAPause = replacement {
                    control.engage(IngestorQuiesceCause::DomainPause);
                }
                routes.hand_over(&stopping, ConnectionIntake::StandIn);
                stopping.wait_for_handoffs().await;
                routes.end_sources(&domain);
                routes.install_revision(&revision);
                if let Replacement::InsideAPause = replacement {
                    control.release(IngestorQuiesceCause::DomainPause);
                }
                routes.bind(identity, ConnectionIntake::Copy, replies, &keys);
                replay_kept_frames(&control, &delivered, &sent).await;
            })
        };
        let connection = {
            let control = control.clone();
            let delivered = delivered.clone();
            spawn(async move {
                for frame in FRAMES {
                    send_frame(&opened, &control, &delivered, frame).await;
                }
                sent.cancel();
            })
        };
        connection.await.assured("the connection terminates");
        statement.await.assured("the statement terminates");
        assert_eq!(*delivered.lock(), FRAMES);
        assert_eq!(control.counters().buffered_records, 0);
        assert_eq!(control.counters().dropped_total, 0);
        assert_eq!(control.counters().rejected_total, 0);
    });
}

#[test]
fn shuttle_endpoint_an_unacknowledged_connections_frames_cross_a_rebuild_once_and_in_order() {
    for replacement in [Replacement::InsideAPause, Replacement::OutsideAPause] {
        check_interleavings(move || {
            a_connections_frames_cross_a_rebuild_once_and_in_order(
                EndpointPauseResponse::Immediate,
                replacement,
            );
        });
    }
}

#[test]
fn shuttle_endpoint_an_acknowledged_connections_frames_cross_a_rebuild_once_and_in_order() {
    for replacement in [Replacement::InsideAPause, Replacement::OutsideAPause] {
        check_interleavings(move || {
            a_connections_frames_cross_a_rebuild_once_and_in_order(
                EndpointPauseResponse::AfterResume,
                replacement,
            );
        });
    }
}

/// What an ingestor that answers makes of a frame, as its endpoint's dispatch asks its quiesce. The
/// connection reads ahead through `pause`, if it does, while the frame waits.
async fn answered_share(
    control: &IngestorQuiesceControl,
    delivered: &DeliveredFrames,
    frame: &[u8],
    pause: Option<&EndpointFramePause>,
) -> EndpointShare {
    let measured = NoIngestMetadata(frame.len());
    let metadata = IngestMetadataRow::headers(&NoIngestHeaders, &measured);
    let arrived = Timestamp::from_unix_nanos(1);
    let work = Arc::new(NodeQuiesceCounters::default());
    let outcome = match control.pause_endpoint(&work, frame, metadata, arrived, None, pause) {
        EndpointPauseIntake::Live(_admitted) => {
            delivered.lock().push(frame.to_vec());
            EndpointRequestOutcome::Completed
        }
        EndpointPauseIntake::Waiting(wait) => {
            if let Some(pause) = pause {
                pause.observe(&wait);
            }
            wait.finish_until(&CancellationToken::new(), pending())
                .await
        }
        EndpointPauseIntake::Refused { cause, .. } => EndpointRequestOutcome::NotAdmitted(cause),
        EndpointPauseIntake::Buffered => {
            panic!("an ingestor that answers a frame answers it once it was delivered")
        }
    };
    EndpointShare::from(EndpointRequestReply {
        outcome,
        retry_after: None,
    })
}

/// Invariant: a statement that drops one of an endpoint's ingestors inside a pause leaves a frame of
/// that pause to the ingestor that stays. Wherever the frame lands, before or after the drop ended
/// the quiesce of the ingestor that leaves and before or after the pause ended for the other one,
/// the ingestor that stays delivers it once, the one that leaves never does, and its client is told
/// that it completed.
fn a_frame_is_answered_by_the_ingestor_a_drop_leaves() {
    shuttle::future::block_on(async {
        let leaving = pause_control();
        let staying = pause_control();
        let delivered: DeliveredFrames = Arc::new(Mutex::new(Vec::new()));
        let sent = CancellationToken::new();
        let dropping = {
            let leaving = leaving.clone();
            spawn(async move { leaving.terminate(IngestorQuiesceEnd::InputRetired) })
        };
        let resuming = {
            let staying = staying.clone();
            let delivered = delivered.clone();
            let sent = sent.clone();
            spawn(async move {
                staying.release(IngestorQuiesceCause::EntityHold);
                replay_kept_frames(&staying, &delivered, &sent).await;
            })
        };
        let told = dispatch_endpoint_bindings(
            EndpointType::Websockets,
            [&leaving, &staying]
                .map(|control| answered_share(control, &delivered, FRAMES[0], None)),
        )
        .await;
        sent.cancel();
        dropping.await.assured("the drop terminates");
        resuming.await.assured("the staying ingestor terminates");
        assert_eq!(
            told,
            EndpointDispatchOutcome::Ack(EndpointRequestReply {
                outcome: EndpointRequestOutcome::Completed,
                retry_after: None,
            })
        );
        assert_eq!(*delivered.lock(), FRAMES[..1]);
        assert_eq!(leaving.counters().buffered_records, 0);
        assert_eq!(staying.counters().buffered_records, 0);
        assert_eq!(staying.counters().dropped_total, 0);
    });
}

#[test]
fn shuttle_endpoint_a_frame_is_answered_by_the_ingestor_a_drop_leaves() {
    check_interleavings(a_frame_is_answered_by_the_ingestor_a_drop_leaves);
}

/// Invariant: a frame that waits out a pause at both ingestors of its route is delivered by both or
/// by neither, wherever its connection's next frame lands while both deliver what they kept. The
/// client of a frame that was called off sends it again, so an ingestor that delivered it as well
/// would deliver it twice. The client of one that was not called off learns that it completed.
fn a_frame_is_called_off_at_every_ingestor_or_at_none() {
    shuttle::future::block_on(async {
        let controls = [pause_control(), pause_control()];
        let delivered = [(); 2].map(|()| DeliveredFrames::new(Mutex::new(Vec::new())));
        let pause = EndpointFramePause::default();
        let mut shares = Vec::new();
        for (control, delivered) in controls.iter().zip(&delivered) {
            shares.push(answered_share(control, delivered, FRAMES[0], Some(&pause)));
        }
        let mut dispatch = Box::pin(dispatch_endpoint_bindings(EndpointType::Websockets, shares));
        nervix_primitives::select! {
            biased;
            _ = &mut dispatch => panic!("a paused ingestor answers no frame"),
            () = pause.wait_until_buffered() => {}
        }
        let sent = CancellationToken::new();
        let mut replays = Vec::new();
        for (control, delivered) in controls.iter().zip(&delivered) {
            let control = control.clone();
            let delivered = delivered.clone();
            let sent = sent.clone();
            replays.push(spawn(async move {
                control.release(IngestorQuiesceCause::EntityHold);
                replay_kept_frames(&control, &delivered, &sent).await;
            }));
        }
        yield_now().await;
        let told = if pause.call_off() {
            drop(dispatch);
            None
        } else {
            Some(dispatch.await)
        };
        sent.cancel();
        for replay in replays {
            replay.await.assured("a replay terminates");
        }
        let times_delivered = delivered.each_ref().map(|delivered| delivered.lock().len());
        match told {
            Some(told) => {
                assert_eq!(
                    told,
                    EndpointDispatchOutcome::Ack(EndpointRequestReply {
                        outcome: EndpointRequestOutcome::Completed,
                        retry_after: None,
                    })
                );
                assert_eq!(times_delivered, [1, 1]);
            }
            None => assert_eq!(times_delivered, [0, 0]),
        }
        for control in &controls {
            assert_eq!(control.counters().buffered_records, 0);
        }
    });
}

#[test]
fn shuttle_endpoint_a_frame_is_called_off_at_every_ingestor_or_at_none() {
    check_interleavings(a_frame_is_called_off_at_every_ingestor_or_at_none);
}
