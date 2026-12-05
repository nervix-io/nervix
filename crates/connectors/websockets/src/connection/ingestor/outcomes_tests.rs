//! What each answer of a server means for a connection, and how the host is told of it.
//!
//! Layer: test harness.
//! - **Owns.** An oracle of the declared outcomes that reads no declaration, over every HTTP status
//!   and close code, and the failure the host is told of when a live peer closes.
//! - **Depends on.** The ingestor's fixture, the connector contract and a local WebSocket peer.
//! - **Must not know.** Registry, graph or host synchronization internals.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test boundary declared above")
)]

use nervix_jaq::StatefulJaqProgram;
use nervix_models::ConnectorOutcome;
use tokio_tungstenite::tungstenite::{
    http::StatusCode,
    protocol::{CloseFrame, frame::coding::CloseCode},
};

use super::{outcomes::ServerAnswer, *};
use crate::{
    SignalingProgram, SignalingRejectionReason, UnsatisfiedMatchers, WebsocketSignalingError,
};

/// What the alignment's table says each answer means, written without reading the declaration.
fn expected(answer: ServerAnswer) -> ConnectorOutcome {
    let misconfigured = match answer {
        ServerAnswer::RefusedUpgrade(status) => matches!(status.as_u16(), 401 | 403),
        ServerAnswer::TlsFailure => true,
        ServerAnswer::Closed(code) => u16::from(code) == 1008,
    };
    if misconfigured {
        ConnectorOutcome::Misconfiguration
    } else {
        ConnectorOutcome::Transient
    }
}

#[test]
fn every_answer_has_the_outcome_the_entity_declares_and_no_other() {
    for status in 100..1000 {
        let status = StatusCode::from_u16(status).assured("every number below 1000 is a status");
        let answer = ServerAnswer::RefusedUpgrade(status);
        assert_eq!(answer.outcome(), expected(answer), "HTTP status {status}");
    }
    for code in 0..=u16::MAX {
        let answer = ServerAnswer::Closed(CloseCode::from(code));
        assert_eq!(answer.outcome(), expected(answer), "close code {code}");
    }
    assert_eq!(
        ServerAnswer::TlsFailure.outcome(),
        ConnectorOutcome::Misconfiguration
    );
}

/// The host is told of the external setup where only an operator repairs it, and of the operation
/// otherwise.
#[test]
fn only_a_misconfiguration_changes_the_failure_of_the_operation_it_ended() {
    let read = IngestorError::Read {
        connector: WEBSOCKETS.keyword(),
    };
    let setup = IngestorError::Misconfigured {
        connector: WEBSOCKETS.keyword(),
    };
    for (answer, failure) in [
        (ServerAnswer::RefusedUpgrade(StatusCode::FORBIDDEN), setup),
        (ServerAnswer::RefusedUpgrade(StatusCode::BAD_GATEWAY), read),
        (ServerAnswer::TlsFailure, setup),
        (ServerAnswer::Closed(CloseCode::Policy), setup),
        (ServerAnswer::Closed(CloseCode::Restart), read),
        (ServerAnswer::Closed(CloseCode::Normal), read),
    ] {
        assert_eq!(answer.failure_of(read), failure, "{answer:?}");
    }
}

/// A peer's Close is an answer of the transport. What the protocol's own matchers reject, and what
/// the client's programs or transport did, is not.
#[test]
fn only_a_peer_close_is_an_answer_of_a_failed_handshake() {
    let closed = WebsocketSignalingError::PeerClosed {
        code: CloseCode::Policy,
        reason: "subscription refused".to_string(),
    };
    assert_eq!(
        ServerAnswer::of_signaling(&closed),
        Some(ServerAnswer::Closed(CloseCode::Policy))
    );
    let error_guard =
        Arc::new(StatefulJaqProgram::compile(".error").assured("the fixture program compiles"));
    let ready =
        Arc::new(StatefulJaqProgram::compile(".ready").assured("the fixture program compiles"));
    let session =
        Arc::new(StatefulJaqProgram::compile(".session").assured("the fixture program compiles"));
    for failure in [
        WebsocketSignalingError::Rejected {
            matcher: SignalingProgram::of(&error_guard),
            reason: SignalingRejectionReason::of(&serde_json::json!("subscription refused")),
        },
        WebsocketSignalingError::Timeout {
            timeout: Duration::from_secs(1),
            unsatisfied: UnsatisfiedMatchers::waited_for(&[&ready]),
        },
        WebsocketSignalingError::CaptureNotObject {
            capture: SignalingProgram::of(&session),
        },
        WebsocketSignalingError::PeerClosedWithoutStatus,
        WebsocketSignalingError::Ended,
        WebsocketSignalingError::SendTooLarge {
            index: 1,
            bytes: 2,
            maximum: 1,
        },
    ] {
        assert_eq!(ServerAnswer::of_signaling(&failure), None, "{failure}");
    }
}

/// Reads one batch of `ingestor`, whose peer just closed, and returns the failure the host is told of.
async fn read_failure(ingestor: &mut WebsocketsConnectionIngestor) -> Report<IngestorError> {
    ingestor
        .next_batch(
            &tests::host(),
            IngestorBatchRequest {
                max_messages: std::num::NonZeroUsize::MIN,
                batch_timeout: None,
            },
            &IngestorReadCancellation::new(),
        )
        .await
        .err()
        .assured("a closed connection reaches the host as a failure")
}

/// A live peer closes with each of these codes, so the failure the host is told of and the text it
/// shows are those of the frame that arrived.
#[nervix_primitives::test]
async fn a_peer_close_is_a_misconfiguration_with_its_status_and_reason_only_for_1008() {
    use futures_util::StreamExt as _;

    for (code, reason) in [
        (1000_u16, "done"),
        (1001, "moving"),
        (1008, "subscribe first"),
        (1011, "server failure"),
        (1012, "service restart"),
        (1013, "try again later"),
        (3000, "policy of the application"),
        (4401, "log in again"),
    ] {
        for reads_while_held in [false, true] {
            let (mut ingestor, mut peer) =
                tests::connected_pair_with(Vec::new(), WebsocketsUpgradeHeaders::default()).await;
            peer.close(Some(CloseFrame {
                code: CloseCode::from(code),
                reason: reason.into(),
            }))
            .await
            .assured("the peer sends its Close");
            let failure = if reads_while_held {
                // The host holds the loop, which keeps the connection reading.
                ingestor.maintain(None).await
            } else {
                read_failure(&mut ingestor).await
            };
            let expected = if code == 1008 {
                IngestorError::Misconfigured {
                    connector: WEBSOCKETS.keyword(),
                }
            } else {
                IngestorError::Read {
                    connector: WEBSOCKETS.keyword(),
                }
            };
            assert_eq!(*failure.current_context(), expected, "code {code}");
            let peer_closed = failure
                .frames()
                .find_map(|frame| frame.downcast_ref::<WebsocketsConnectionIngestorFailure>())
                .assured("the peer's Close is the failure's typed cause");
            assert!(
                matches!(
                    peer_closed,
                    WebsocketsConnectionIngestorFailure::PeerClosed { code: received, reason: text }
                        if *received == code && text == reason
                ),
                "{peer_closed:?}"
            );
            assert!(ingestor.needs_resume());
            let answer = peer
                .next()
                .await
                .assured("the client answers the peer's Close")
                .assured("the closing frame is valid");
            assert!(matches!(answer, Message::Close(Some(_))), "{answer:?}");
        }
    }
}

#[nervix_primitives::test]
async fn a_close_without_a_status_and_an_ended_connection_are_transient_read_failures() {
    let (mut ingestor, mut peer) =
        tests::connected_pair_with(Vec::new(), WebsocketsUpgradeHeaders::default()).await;
    peer.close(None)
        .await
        .assured("the peer sends an empty Close");
    let closed = read_failure(&mut ingestor).await;
    assert!(matches!(
        closed.current_context(),
        IngestorError::Read { .. }
    ));

    let (mut ingestor, peer) =
        tests::connected_pair_with(Vec::new(), WebsocketsUpgradeHeaders::default()).await;
    drop(peer);
    let ended = read_failure(&mut ingestor).await;
    assert!(matches!(
        ended.current_context(),
        IngestorError::Read { .. }
    ));
}
