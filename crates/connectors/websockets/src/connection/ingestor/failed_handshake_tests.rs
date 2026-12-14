//! Real-transport checks of how the outbound connection ends when its signaling handshake fails:
//! the Close each failure earns its peer, the messages the client wrote before it, the resume
//! failure and its typed causes, and the frames the failed attempt accepted; and the largest
//! signaling message the client still writes.
//!
//! Layer: test harness.
//! - **Owns.** Playing the peer of a failing handshake through a local protocol peer, and reading
//!   again through the WebSocket driver what a peer that stopped reading was sent.
//! - **Depends on.** The ingestor's fixture, the compiled signaling engine, the connector contract
//!   and execution primitives.
//! - **Must not know.** Registry, graph or host synchronization internals.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test boundary declared above")
)]

use futures_util::SinkExt as _;
use nervix_jaq::{JaqNativeFormat, StatefulJaqProgram};
use nervix_models::SignalingProtocolName;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{
        Error as WebsocketError,
        error::CapacityError,
        protocol::{
            CloseFrame, Role,
            frame::{
                Frame,
                coding::{CloseCode, Data, OpCode},
            },
        },
    },
};

use super::{connection::ConnectionEnding, *};
use crate::{
    SignalingPlan, SignalingPlanStep, SignalingPlanWait, SignalingProgram,
    SignalingRejectionReason, SignalingWire, UnsatisfiedMatchers, WebsocketSignalingError,
};

/// How long a handshake may take whose failure is not its time limit.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);

/// The program `source` compiled, as the protocol holds it.
fn compiled_program(source: &str) -> Arc<StatefulJaqProgram> {
    Arc::new(StatefulJaqProgram::compile(source).assured("the fixture program compiles"))
}

/// The program `source`, as a failure names it.
fn program(source: &str) -> SignalingProgram {
    SignalingProgram::of(&compiled_program(source))
}

/// The text of each matcher a timeout names, in order.
fn sources(matchers: &UnsatisfiedMatchers) -> Vec<&str> {
    let mut sources = Vec::new();
    for matcher in matchers.programs() {
        sources.push(matcher.source());
    }
    sources
}

/// The handshake the peer fails, compiled as the host compiles a planned protocol.
fn compiled(plan: SignalingPlan) -> Arc<CompiledSignalingProtocol> {
    let compiled =
        CompiledSignalingProtocol::compile(plan).assured("the fixture protocol compiles");
    Arc::new(compiled)
}

/// The client sends `subscription` as JSON, then waits for `.ready`, which `fails` guard and
/// `capture` reads once it arrives.
fn subscribing(subscription: &str, fails: &[&str], capture: Option<&str>) -> SignalingPlan {
    SignalingPlan {
        protocol: SignalingProtocolName::parse("handshake")
            .assured("handshake is a Plexus identifier"),
        wire: SignalingWire::Native(JaqNativeFormat::Json),
        accept_data: false,
        steps: vec![
            SignalingPlanStep::Send(vec![subscription.to_string()]),
            SignalingPlanStep::Wait(SignalingPlanWait {
                matchers: vec![".ready".to_string()],
                capture: capture.map(str::to_string),
                fail_matchers: fails.iter().map(|matcher| matcher.to_string()).collect(),
                accept_data: false,
            }),
        ],
        fail_matchers: Vec::new(),
        timeout: HANDSHAKE_TIMEOUT,
    }
}

/// How the client ended a connection whose peer stopped reading it.
enum UnreadEnding {
    /// A Close frame, with the status it carried, came before the end of TCP.
    Closed(Option<CloseFrame<'static>>),
    /// TCP ended with no Close frame before it.
    WithoutClose,
}

/// What the client wrote on a connection whose peer stopped reading it.
struct UnreadConnection {
    /// The handshake messages before the connection's ending.
    messages: usize,
    ending: UnreadEnding,
}

async fn unread_ending(peer: WebSocketStream<TcpStream>) -> UnreadEnding {
    unread_connection(peer).await.ending
}

/// Reads everything TCP delivered to a peer that stopped reading its connection, once the client
/// has released it, then reads it again through the WebSocket driver: the client's handshake
/// messages, then how the connection ended. Nothing is written back. The calling test bounds the
/// wait for the client's release.
async fn unread_connection(mut peer: WebSocketStream<TcpStream>) -> UnreadConnection {
    let mut delivered = Vec::new();
    peer.get_mut()
        .read_to_end(&mut delivered)
        .await
        .assured("the client read everything the peer sent, so TCP ends in order");
    let mut replay = WebSocketStream::from_raw_socket(
        tokio::io::join(std::io::Cursor::new(delivered), tokio::io::sink()),
        Role::Server,
        None,
    )
    .await;
    let mut messages = 0_usize;
    loop {
        nervix_primitives::task::consume_budget().await;
        let ending = match replay.next().await {
            Some(Ok(Message::Close(frame))) => UnreadEnding::Closed(frame),
            // The subscription the client sent before its handshake failed.
            Some(Ok(Message::Text(_))) => {
                messages += 1;
                continue;
            }
            Some(Err(WebsocketError::Protocol(ProtocolError::ResetWithoutClosingHandshake))) => {
                UnreadEnding::WithoutClose
            }
            other => {
                panic!("a failed handshake carries its subscription and a Close, not {other:?}")
            }
        };
        return UnreadConnection { messages, ending };
    }
}

/// A frame RFC 6455 section 5 forbids a peer to send: a data frame with a reserved bit set.
fn reserved_bit_frame() -> Frame {
    let mut frame = Frame::message(b"payload".to_vec(), OpCode::Data(Data::Binary), true);
    frame.header_mut().rsv1 = true;
    frame
}

/// One way the client's signaling handshake fails, scripted through its peer.
struct FailedHandshake {
    /// What fails the handshake, for assertion messages.
    failure: &'static str,
    /// Client configuration beside the endpoint.
    config: Vec<ClientConfigEntry>,
    plan: SignalingPlan,
    /// What the peer sends once the upgrade completes. It never reads the connection.
    answers: Vec<Message>,
    /// Whether the resume failure keeps this typed handshake cause.
    cause: fn(&WebsocketSignalingError) -> bool,
    /// The messages the client writes before its Close: its subscription, unless a failure of its
    /// own program comes first.
    messages: usize,
    /// The status of the Close the peer reads before TCP ends.
    status: CloseCode,
}

fn failed_handshakes() -> Vec<FailedHandshake> {
    let subscription = "{op: \"subscribe\"}";
    vec![
        FailedHandshake {
            failure: "a frame a FAIL JAQ guard rejects",
            config: Vec::new(),
            plan: subscribing(subscription, &[".error"], None),
            answers: vec![Message::Text(
                "{\"error\":\"subscription refused\"}".to_string(),
            )],
            cause: |cause| {
                matches!(
                    cause,
                    WebsocketSignalingError::Rejected { matcher, reason }
                        if matcher.source() == ".error" && reason.text() == "subscription refused"
                )
            },
            messages: 1,
            status: CloseCode::Policy,
        },
        FailedHandshake {
            failure: "the protocol's TIMEOUT",
            config: Vec::new(),
            plan: SignalingPlan {
                timeout: Duration::from_millis(200),
                ..subscribing(subscription, &[], None)
            },
            answers: Vec::new(),
            cause: |cause| {
                matches!(
                    cause,
                    WebsocketSignalingError::Timeout { unsatisfied, .. }
                        if sources(unsatisfied) == [".ready"]
                )
            },
            messages: 1,
            status: CloseCode::Away,
        },
        FailedHandshake {
            failure: "a message beyond max_message_size",
            // The 19-byte subscription fits the limit, and the peer's 32-byte answer does not.
            config: vec![ClientConfigEntry {
                key: "max_message_size".to_string(),
                value: "19".to_string(),
            }],
            plan: subscribing(subscription, &[], None),
            answers: vec![Message::Binary(vec![0; 32])],
            cause: |cause| {
                let WebsocketSignalingError::Receive(failure) = cause else {
                    return false;
                };
                matches!(
                    **failure,
                    WebsocketError::Capacity(CapacityError::MessageTooLong {
                        size: 32,
                        max_size: 19,
                    })
                )
            },
            messages: 1,
            status: CloseCode::Size,
        },
        FailedHandshake {
            failure: "a framing violation",
            config: Vec::new(),
            plan: subscribing(subscription, &[], None),
            answers: vec![Message::Frame(reserved_bit_frame())],
            cause: |cause| {
                let WebsocketSignalingError::Receive(failure) = cause else {
                    return false;
                };
                matches!(
                    **failure,
                    WebsocketError::Protocol(ProtocolError::NonZeroReservedBits)
                )
            },
            messages: 1,
            status: CloseCode::Protocol,
        },
        FailedHandshake {
            failure: "message text that is not UTF-8",
            config: Vec::new(),
            plan: subscribing(subscription, &[], None),
            answers: vec![Message::Frame(Frame::message(
                vec![0xC3, 0x28],
                OpCode::Data(Data::Text),
                true,
            ))],
            cause: |cause| {
                let WebsocketSignalingError::Receive(failure) = cause else {
                    return false;
                };
                matches!(**failure, WebsocketError::Utf8)
            },
            messages: 1,
            status: CloseCode::Invalid,
        },
        FailedHandshake {
            failure: "a CAPTURE that produces no object",
            config: Vec::new(),
            plan: subscribing(subscription, &[], Some(".session")),
            answers: vec![Message::Text("{\"ready\":true,\"session\":5}".to_string())],
            cause: |cause| {
                matches!(
                    cause,
                    WebsocketSignalingError::CaptureNotObject { capture }
                        if capture.source() == ".session"
                )
            },
            messages: 1,
            status: CloseCode::Error,
        },
        FailedHandshake {
            failure: "a SEND JAQ program that produces no frame",
            config: Vec::new(),
            plan: subscribing("empty", &[], None),
            answers: Vec::new(),
            cause: |cause| matches!(cause, WebsocketSignalingError::SendProgram { index: 1, .. }),
            messages: 0,
            status: CloseCode::Error,
        },
        FailedHandshake {
            failure: "a SEND JAQ output RAW cannot carry",
            config: Vec::new(),
            plan: SignalingPlan {
                wire: SignalingWire::Native(JaqNativeFormat::Raw),
                ..subscribing(subscription, &[], None)
            },
            answers: Vec::new(),
            cause: |cause| matches!(cause, WebsocketSignalingError::SendEncode { index: 1, .. }),
            messages: 0,
            status: CloseCode::Error,
        },
        FailedHandshake {
            failure: "a SEND JAQ output above max_message_size",
            config: vec![ClientConfigEntry {
                key: "max_message_size".to_string(),
                value: "18".to_string(),
            }],
            plan: subscribing(subscription, &[], None),
            answers: Vec::new(),
            cause: |cause| {
                matches!(
                    cause,
                    WebsocketSignalingError::SendTooLarge {
                        index: 1,
                        bytes: 19,
                        maximum: 18,
                    }
                )
            },
            messages: 0,
            status: CloseCode::Error,
        },
    ]
}

#[nervix_primitives::test]
async fn a_failed_handshake_reads_the_close_its_failure_earns_before_the_connection_ends() {
    for case in failed_handshakes() {
        let (mut ingestor, listener) =
            tests::signaling_ingestor(case.config, compiled(case.plan)).await;
        let host = tests::host();
        let answers = case.answers;
        let peer = async {
            let (stream, _) = listener.accept().await.assured("the ingestor connects");
            let mut peer = tokio_tungstenite::accept_async(stream)
                .await
                .assured("the upgrade succeeds");
            for answer in answers {
                peer.send(answer)
                    .await
                    .assured("the peer's transport writes its answer as given");
            }
            unread_connection(peer).await
        };
        let (resumed, connection) = timeout(Duration::from_secs(60), async {
            tokio::join!(ingestor.resume(&host), peer)
        })
        .await
        .assured("the handshake fails and the client releases its connection within the budget");
        let Err(report) = resumed else {
            panic!("{} fails the handshake", case.failure);
        };
        assert_eq!(
            connection.messages, case.messages,
            "the messages {} lets the client write before its Close",
            case.failure
        );
        let ending = connection.ending;
        assert!(
            matches!(report.current_context(), IngestorError::Resume { .. }),
            "{}: {report:#}",
            case.failure
        );
        let Some(cause) = report.downcast_ref::<WebsocketSignalingError>() else {
            panic!(
                "{} keeps the handshake's typed cause: {report:#}",
                case.failure
            );
        };
        assert!((case.cause)(cause), "{}: {report:#}", case.failure);
        assert!(ingestor.needs_resume(), "{}", case.failure);
        let UnreadEnding::Closed(Some(frame)) = ending else {
            panic!(
                "{} ends the connection with a Close frame before TCP ends",
                case.failure
            );
        };
        assert_eq!(frame.code, case.status, "{}", case.failure);
    }
}

#[nervix_primitives::test]
async fn a_peer_close_during_signaling_is_answered_before_the_connection_is_released() {
    for frame in [
        Some(CloseFrame {
            code: CloseCode::Policy,
            reason: "subscription refused".into(),
        }),
        Some(CloseFrame {
            code: CloseCode::Restart,
            reason: "service restart".into(),
        }),
        None,
    ] {
        let protocol = compiled(SignalingPlan {
            accept_data: true,
            ..subscribing("{op: \"subscribe\"}", &[], None)
        });
        let (mut ingestor, listener) = tests::signaling_ingestor(Vec::new(), protocol).await;
        let host = tests::host();
        let expected = frame.clone();
        let peer = async {
            let (stream, _) = listener.accept().await.assured("the ingestor connects");
            let mut peer = tokio_tungstenite::accept_async(stream)
                .await
                .assured("the upgrade succeeds");
            let subscription = peer
                .next()
                .await
                .assured("the client sends its subscription")
                .assured("the subscription is a valid frame");
            assert!(matches!(subscription, Message::Text(_)));
            peer.send(Message::Text("{\"user_id\":1}".to_string()))
                .await
                .assured("the failed attempt accepts a payload before the Close");
            peer.send(Message::Close(frame))
                .await
                .assured("the peer writes its Close");
            unread_ending(peer).await
        };
        let (resumed, ending) = timeout(Duration::from_secs(60), async {
            tokio::join!(ingestor.resume(&host), peer)
        })
        .await
        .assured("the client answers the Close and releases the connection within the budget");
        let Err(report) = resumed else {
            panic!("a peer Close leaves the signaling handshake unfinished");
        };
        let UnreadEnding::Closed(answer) = ending else {
            panic!("the client answers the peer's Close before releasing the connection");
        };
        assert_eq!(
            answer, expected,
            "the reply echoes the exact status and reason"
        );
        match &expected {
            Some(frame) => {
                let Some(WebsocketSignalingError::PeerClosed { code, reason }) =
                    report.downcast_ref::<WebsocketSignalingError>()
                else {
                    panic!(
                        "the resume failure retains the typed peer status and reason: {report:#}"
                    );
                };
                assert_eq!(*code, frame.code);
                assert_eq!(reason, frame.reason.as_ref());
            }
            None => assert!(matches!(
                report.downcast_ref::<WebsocketSignalingError>(),
                Some(WebsocketSignalingError::PeerClosedWithoutStatus)
            )),
        }
        let connector = WEBSOCKETS.keyword();
        let context = match &expected {
            Some(frame) if frame.code == CloseCode::Policy => {
                IngestorError::Misconfigured { connector }
            }
            Some(_) | None => IngestorError::Resume { connector },
        };
        assert_eq!(*report.current_context(), context, "{expected:?}");
        assert!(ingestor.needs_resume());
        assert!(ingestor.pending.is_empty());
    }
}

#[nervix_primitives::test]
async fn a_handshake_whose_peer_ended_tcp_first_is_released_without_a_close() {
    let protocol = compiled(subscribing("{op: \"subscribe\"}", &[], None));
    let (mut ingestor, listener) = tests::signaling_ingestor(Vec::new(), protocol).await;
    let host = tests::host();
    let peer = async {
        let (stream, _) = listener.accept().await.assured("the ingestor connects");
        let mut peer = tokio_tungstenite::accept_async(stream)
            .await
            .assured("the upgrade succeeds");
        // The peer ends its half of TCP and keeps reading what the client sends after.
        peer.get_mut()
            .shutdown()
            .await
            .assured("a connected socket ends its sending half");
        unread_ending(peer).await
    };
    let (resumed, ending) = timeout(Duration::from_secs(60), async {
        tokio::join!(ingestor.resume(&host), peer)
    })
    .await
    .assured("the handshake fails and the client releases its connection within the budget");
    let Err(report) = resumed else {
        panic!("TCP ended before the handshake completed");
    };
    let Some(WebsocketSignalingError::Receive(failure)) =
        report.downcast_ref::<WebsocketSignalingError>()
    else {
        panic!("the resume failure keeps the handshake's typed read failure: {report:#}");
    };
    assert!(
        matches!(
            **failure,
            WebsocketError::Protocol(ProtocolError::ResetWithoutClosingHandshake)
        ),
        "{report:#}"
    );
    assert!(ingestor.needs_resume());
    assert!(
        matches!(ending, UnreadEnding::WithoutClose),
        "a connection whose TCP already ended is released without a Close"
    );
}

#[nervix_primitives::test]
async fn a_failed_handshake_discards_the_frames_it_accepted() {
    // Payload streams from the first frame, so the refused attempt accepts one before it fails.
    let protocol = compiled(SignalingPlan {
        accept_data: true,
        ..subscribing("{op: \"subscribe\"}", &[".error"], None)
    });
    let (mut ingestor, listener) = tests::signaling_ingestor(Vec::new(), protocol).await;
    let host = tests::host();
    let refusing = async {
        let (stream, _) = listener.accept().await.assured("the ingestor connects");
        let mut peer = tokio_tungstenite::accept_async(stream)
            .await
            .assured("the upgrade succeeds");
        for answer in ["{\"user_id\":1}", "{\"error\":\"subscription refused\"}"] {
            peer.send(Message::Text(answer.to_string()))
                .await
                .assured("the peer writes its answer");
        }
        unread_ending(peer).await
    };
    let (refused, ending) = timeout(Duration::from_secs(60), async {
        tokio::join!(ingestor.resume(&host), refusing)
    })
    .await
    .assured("the handshake fails and the client releases its connection within the budget");
    let Err(report) = refused else {
        panic!("the FAIL JAQ guard rejects the handshake");
    };
    assert!(
        matches!(
            report.downcast_ref::<WebsocketSignalingError>(),
            Some(WebsocketSignalingError::Rejected { .. })
        ),
        "{report:#}"
    );
    let UnreadEnding::Closed(Some(frame)) = ending else {
        panic!("a rejected handshake ends the connection with a Close frame before TCP ends");
    };
    assert_eq!(frame.code, CloseCode::Policy);
    assert!(ingestor.pending.is_empty());
    assert!(ingestor.needs_resume());

    let answering = async {
        let (stream, _) = listener.accept().await.assured("the ingestor reconnects");
        let mut peer = tokio_tungstenite::accept_async(stream)
            .await
            .assured("the upgrade succeeds");
        for answer in ["{\"ready\":true}", "{\"user_id\":2}"] {
            peer.send(Message::Text(answer.to_string()))
                .await
                .assured("the peer writes its answer");
        }
        peer
    };
    let (resumed, _answering_peer) = timeout(Duration::from_secs(60), async {
        tokio::join!(ingestor.resume(&host), answering)
    })
    .await
    .assured("the next handshake completes within the budget");
    assert!(matches!(
        resumed.assured("the next handshake completes"),
        IngestorResume::Ready
    ));
    let batch = ingestor
        .next_batch(
            &host,
            IngestorBatchRequest {
                max_messages: std::num::NonZeroUsize::MIN,
                batch_timeout: None,
            },
            &IngestorReadCancellation::new(),
        )
        .await
        .assured("the replacement connection delivers its payload");
    let IngestorBatch::Messages(messages) = batch else {
        panic!("the replacement connection delivers a data frame");
    };
    let payloads: Vec<&[u8]> = messages.iter().map(|message| message.payload()).collect();
    assert_eq!(
        payloads,
        [b"{\"user_id\":2}".as_slice()],
        "the refused attempt's accepted frame never reaches a read"
    );
}

#[nervix_primitives::test]
async fn a_failed_handshake_never_waits_for_a_transport_that_cannot_take_its_close() {
    // A subscription larger than the socket buffers on both sides of a peer that reads nothing
    // leaves its write pending, and the transport full, until the protocol's TIMEOUT.
    let protocol = compiled(SignalingPlan {
        timeout: Duration::from_millis(200),
        ..subscribing("\"x\" * 16777216", &[], None)
    });
    let (mut ingestor, listener) = tests::signaling_ingestor(Vec::new(), protocol).await;
    let host = tests::host();
    let holding = async {
        let (stream, _) = listener.accept().await.assured("the ingestor connects");
        tokio_tungstenite::accept_async(stream)
            .await
            .assured("the upgrade succeeds")
    };
    let (resumed, _unread_peer) = timeout(Duration::from_secs(60), async {
        tokio::join!(ingestor.resume(&host), holding)
    })
    .await
    .assured("the failed handshake returns although its transport cannot take the Close");
    let Err(report) = resumed else {
        panic!("a peer that reads nothing cannot complete the handshake");
    };
    // No step was waiting yet: the TIMEOUT ended the handshake while the subscription's write was
    // still pending, so the Close met a transport that could take nothing more.
    assert!(
        matches!(
            report.downcast_ref::<WebsocketSignalingError>(),
            Some(WebsocketSignalingError::Timeout { unsatisfied, .. })
                if unsatisfied.programs().is_empty()
        ),
        "{report:#}"
    );
    assert!(ingestor.needs_resume());
}

#[nervix_primitives::test]
async fn a_signaling_message_of_exactly_max_message_size_is_written() {
    let config = vec![ClientConfigEntry {
        key: "max_message_size".to_string(),
        value: "19".to_string(),
    }];
    let protocol = compiled(subscribing("{op: \"subscribe\"}", &[], None));
    let (mut ingestor, listener) = tests::signaling_ingestor(config, protocol).await;
    let host = tests::host();
    let answering = async {
        let (stream, _) = listener.accept().await.assured("the ingestor connects");
        let mut peer = tokio_tungstenite::accept_async(stream)
            .await
            .assured("the upgrade succeeds");
        let subscription = peer
            .next()
            .await
            .assured("the client sends its subscription")
            .assured("the subscription is a valid frame");
        // Exactly the limit: JSON writes a space after the colon.
        assert_eq!(
            subscription,
            Message::Text("{\"op\": \"subscribe\"}".to_string())
        );
        peer.send(Message::Text("{\"ready\":true}".to_string()))
            .await
            .assured("the peer answers the subscription");
        peer
    };
    let (resumed, _answering_peer) = timeout(Duration::from_secs(60), async {
        tokio::join!(ingestor.resume(&host), answering)
    })
    .await
    .assured("the handshake completes within the budget");
    assert!(matches!(
        resumed.assured("a message within max_message_size completes the handshake"),
        IngestorResume::Ready
    ));
}

#[test]
fn every_handshake_failure_names_the_close_it_earns() {
    let close_bearing = [
        // A read that fails while signaling keeps the read's own classification.
        (
            WebsocketSignalingError::Receive(Box::new(WebsocketError::Capacity(
                CapacityError::MessageTooLong {
                    size: 8,
                    max_size: 4,
                },
            ))),
            CloseCode::Size,
        ),
        (
            WebsocketSignalingError::Receive(Box::new(WebsocketError::Utf8)),
            CloseCode::Invalid,
        ),
        (
            WebsocketSignalingError::Receive(Box::new(WebsocketError::Protocol(
                ProtocolError::NonZeroReservedBits,
            ))),
            CloseCode::Protocol,
        ),
        (
            WebsocketSignalingError::Rejected {
                matcher: program(".error"),
                reason: SignalingRejectionReason::of(&serde_json::json!("subscription refused")),
            },
            CloseCode::Policy,
        ),
        (
            WebsocketSignalingError::Timeout {
                timeout: Duration::from_secs(1),
                unsatisfied: UnsatisfiedMatchers::waited_for(&[&compiled_program(".ready")]),
            },
            CloseCode::Away,
        ),
        // This client's own programs failed the handshake.
        (
            WebsocketSignalingError::SendProgram { index: 1 },
            CloseCode::Error,
        ),
        (
            WebsocketSignalingError::SendEncode {
                index: 1,
                format: "RAW",
            },
            CloseCode::Error,
        ),
        (
            WebsocketSignalingError::SendTooLarge {
                index: 1,
                bytes: 19,
                maximum: 18,
            },
            CloseCode::Error,
        ),
        (
            WebsocketSignalingError::Capture {
                capture: program(".session"),
            },
            CloseCode::Error,
        ),
        (
            WebsocketSignalingError::CaptureNotObject {
                capture: program(".session"),
            },
            CloseCode::Error,
        ),
    ];
    for (failure, status) in close_bearing {
        assert_eq!(
            ConnectionEnding::from(&failure),
            ConnectionEnding::Close(status),
            "{failure:?}"
        );
    }
    // These endings offer no new Close. Resume flushes a peer Close's queued reply separately.
    let released = [
        WebsocketSignalingError::Receive(Box::new(WebsocketError::Protocol(
            ProtocolError::ResetWithoutClosingHandshake,
        ))),
        WebsocketSignalingError::Receive(Box::new(WebsocketError::Io(std::io::Error::from(
            std::io::ErrorKind::ConnectionReset,
        )))),
        WebsocketSignalingError::Send(Box::new(WebsocketError::Io(std::io::Error::from(
            std::io::ErrorKind::BrokenPipe,
        )))),
        WebsocketSignalingError::Send(Box::new(WebsocketError::WriteBufferFull(Message::Ping(
            Vec::new(),
        )))),
        WebsocketSignalingError::Send(Box::new(WebsocketError::Protocol(
            ProtocolError::SendAfterClosing,
        ))),
        WebsocketSignalingError::Send(Box::new(WebsocketError::AlreadyClosed)),
        WebsocketSignalingError::PeerClosed {
            code: CloseCode::Policy,
            reason: "subscription refused".to_string(),
        },
        WebsocketSignalingError::PeerClosedWithoutStatus,
        WebsocketSignalingError::Ended,
    ];
    for failure in released {
        assert_eq!(
            ConnectionEnding::from(&failure),
            ConnectionEnding::Release,
            "{failure:?}"
        );
    }
}
