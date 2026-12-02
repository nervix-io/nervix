//! Real-transport qualification of the scenario-local WebSocket peer.
//!
//! Layer: test harness.
//! - **Owns.** Cancelled openings, replacement payload delivery, established-reset assertions,
//!   scripted subprotocol answers, a signaling handshake answered on every connection, ping reports
//!   ordered around a held signaling handshake, upgrades refused, connections closed and first
//!   messages answered until the client is let in, how a silent, oversized-message or
//!   failed-handshake peer reads the ending of the connection it never read and of its replacement,
//!   and what a peer that never reads reports the client wrote on each connection.
//! - **Depends on.** The shared WebSocket peer, execution primitives and the public protocol.
//! - **Must not know.** Scenario state, connector internals or runtime ownership handles.

use std::{
    io,
    net::{Ipv4Addr, SocketAddr},
    time::Duration,
};

use futures_util::{SinkExt as _, StreamExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_primitives::{
    net::{TcpListener, TcpStream},
    time::timeout,
};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{
        Error as WebsocketError, Message,
        client::IntoClientRequest as _,
        error::{ProtocolError, SubProtocolError},
        handshake::client::Request,
        http::StatusCode,
        protocol::{CloseFrame, frame::coding::CloseCode},
    },
};

use crate::websocket_peer::{
    FirstHandshake, PEER_WAIT, PeerEvent, ScriptedEnding, SubprotocolAnswer, UnreadEnding,
    WebsocketPeer,
};

async fn connect(address: SocketAddr) -> WebSocketStream<TcpStream> {
    let mut request = format!("ws://{address}/events")
        .into_client_request()
        .assured("the bound fixture publishes a WebSocket endpoint");
    request.headers_mut().insert(
        "authorization",
        "Bearer fixture"
            .parse()
            .assured("the fixture token is a header value"),
    );
    let stream = TcpStream::connect(address)
        .await
        .assured("the client reaches the listening fixture");
    let (socket, response) = tokio_tungstenite::client_async(request, stream)
        .await
        .assured("the fixture accepts its authorized upgrade");
    assert_eq!(
        response
            .headers()
            .get("x-upgrade")
            .assured("the fixture adds its response header"),
        "ready"
    );
    socket
}

async fn answer_probe(socket: &mut WebSocketStream<TcpStream>) {
    assert!(matches!(
        socket
            .next()
            .await
            .assured("the fixture sends its probe")
            .assured("the probe is a valid frame"),
        Message::Ping(_)
    ));
    socket
        .flush()
        .await
        .assured("the client flushes its queued Pong");
}

async fn receive_payload(socket: &mut WebSocketStream<TcpStream>) {
    let text = socket
        .next()
        .await
        .assured("the text payload arrives")
        .assured("the text frame is valid");
    let binary = socket
        .next()
        .await
        .assured("the binary payload arrives")
        .assured("the binary frame is valid");
    assert!(matches!(text, Message::Text(ref value) if value == "{\"user_id\":42}"));
    assert!(matches!(binary, Message::Binary(ref value) if value == b"{\"user_id\":43}"));
}

#[nervix_primitives::test]
async fn an_upgraded_opening_can_end_before_its_probe_without_taking_the_payload() {
    timeout(PEER_WAIT, async {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .assured("the fixture binds");
        let address = listener.local_addr().assured("the listener has an address");
        let mut peer = WebsocketPeer::declaration(listener);
        let opening = connect(address).await;
        drop(opening);
        assert!(matches!(peer.next().await, PeerEvent::OpeningCancelled));

        let mut socket = connect(address).await;
        answer_probe(&mut socket).await;
        peer.send_payload();
        receive_payload(&mut socket).await;
        socket.close(None).await.assured("the client sends Close");
        assert!(matches!(
            socket
                .next()
                .await
                .assured("the peer acknowledges the client Close")
                .assured("the Close acknowledgement is a valid frame"),
            Message::Close(_)
        ));
        assert!(matches!(peer.next().await, PeerEvent::ReceivedClose));
        peer.stop().await;
    })
    .await
    .assured("the fixture qualifies within its existing budget");
}

#[nervix_primitives::test]
async fn an_established_declaration_connection_reset_still_fails_the_fixture() {
    timeout(PEER_WAIT, async {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .assured("the fixture binds");
        let address = listener.local_addr().assured("the listener has an address");
        let mut peer = WebsocketPeer::declaration(listener);
        let mut socket = connect(address).await;
        answer_probe(&mut socket).await;
        peer.send_payload();
        receive_payload(&mut socket).await;
        drop(socket);
        let failure = peer
            .join()
            .await
            .assured("the fixture task joins")
            .expect_err("an established transport failure remains fatal");
        let cause = failure
            .get_ref()
            .and_then(|error| error.downcast_ref::<WebsocketError>())
            .assured("the fixture retains its typed protocol cause");
        match cause {
            WebsocketError::Protocol(ProtocolError::ResetWithoutClosingHandshake) => {}
            WebsocketError::Io(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::ConnectionReset
                        | io::ErrorKind::BrokenPipe
                        | io::ErrorKind::ConnectionAborted
                ) => {}
            other => panic!("unexpected transport ending: {other:?}"),
        }
    })
    .await
    .assured("the fixture qualifies within its existing budget");
}

fn offering(address: SocketAddr, offer: &str) -> Request {
    let mut request = format!("ws://{address}/events")
        .into_client_request()
        .assured("the bound fixture publishes a WebSocket endpoint");
    request.headers_mut().insert(
        "sec-websocket-protocol",
        offer.parse().assured("the offer is a header value"),
    );
    request
}

#[nervix_primitives::test]
async fn a_subprotocol_peer_reports_each_offer_and_answers_every_connection_as_scripted() {
    timeout(PEER_WAIT, async {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .assured("the fixture binds");
        let address = listener.local_addr().assured("the listener has an address");
        let mut peer =
            WebsocketPeer::subprotocol(listener, SubprotocolAnswer::Select("v1.events".into()));

        let stream = TcpStream::connect(address)
            .await
            .assured("the client reaches the listening fixture");
        let (mut socket, response) =
            tokio_tungstenite::client_async(offering(address, "v2.events,v1.events"), stream)
                .await
                .assured("the peer selects a subprotocol the client offered");
        assert_eq!(
            response
                .headers()
                .get("sec-websocket-protocol")
                .assured("the peer answers with its selection"),
            "v1.events"
        );
        let PeerEvent::Upgraded { offer } = peer.next().await else {
            panic!("the peer reports the completed upgrade");
        };
        assert_eq!(offer.as_deref(), Some("v2.events,v1.events"));
        let payload = socket
            .next()
            .await
            .assured("the peer sends its payload over a kept connection")
            .assured("the payload is a valid frame");
        assert!(matches!(payload, Message::Text(ref text) if text == "{\"user_id\":42}"));
        socket.close(None).await.assured("the client sends Close");

        // A client that did not offer the selection refuses it; the next connection is answered
        // the same way.
        let stream = TcpStream::connect(address)
            .await
            .assured("the client reaches the listening fixture again");
        let refused = tokio_tungstenite::client_async(offering(address, "v2.events"), stream).await;
        assert!(matches!(
            refused,
            Err(WebsocketError::Protocol(
                ProtocolError::SecWebSocketSubProtocolError(SubProtocolError::InvalidSubProtocol)
            ))
        ));
        let PeerEvent::Upgraded { offer } = peer.next().await else {
            panic!("the peer reports the refused upgrade too");
        };
        assert_eq!(offer.as_deref(), Some("v2.events"));
        peer.stop().await;
    })
    .await
    .assured("the fixture qualifies within its existing budget");
}

#[nervix_primitives::test]
async fn a_signaling_peer_answers_the_subscription_of_every_connection() {
    timeout(PEER_WAIT, async {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .assured("the fixture binds");
        let address = listener.local_addr().assured("the listener has an address");
        let peer = WebsocketPeer::signaling(listener);

        // A client that cancels its opening, and one that cancels before it subscribes.
        drop(
            TcpStream::connect(address)
                .await
                .assured("the client reaches the listening fixture"),
        );
        drop(open_silent(address).await);

        for _ in 0..2 {
            nervix_primitives::task::consume_budget().await;
            let mut socket = open_silent(address).await;
            // A peer that answered an unsubscribed connection would be read before the pong.
            socket
                .send(Message::Ping(b"unsubscribed".to_vec()))
                .await
                .assured("the client pings before it subscribes");
            let before = socket
                .next()
                .await
                .assured("the peer answers the ping")
                .assured("the pong is a valid frame");
            assert!(matches!(before, Message::Pong(ref payload) if payload == b"unsubscribed"));
            socket
                .send(Message::Text("{\"op\":\"subscribe\"}".into()))
                .await
                .assured("the client subscribes");
            assert_eq!(receive_text(&mut socket).await, "{\"ready\":true}");
            assert_eq!(receive_text(&mut socket).await, "{\"user_id\":42}");
            socket.close(None).await.assured("the client sends Close");
        }
        peer.stop().await;
    })
    .await
    .assured("the fixture qualifies within its existing budget");
}

#[nervix_primitives::test]
async fn a_ping_peer_orders_each_ping_around_the_signaling_it_holds() {
    timeout(PEER_WAIT, async {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .assured("the fixture binds");
        let address = listener.local_addr().assured("the listener has an address");
        let mut peer = WebsocketPeer::ping_cadence(listener, Duration::from_millis(200));
        let request = format!("ws://{address}/events")
            .into_client_request()
            .assured("the bound fixture publishes a WebSocket endpoint");
        let stream = TcpStream::connect(address)
            .await
            .assured("the client reaches the listening fixture");
        let (mut socket, _) = tokio_tungstenite::client_async(request, stream)
            .await
            .assured("the peer upgrades the connection");
        assert!(matches!(peer.next().await, PeerEvent::Connected(_)));

        socket
            .send(Message::Text("{\"op\":\"subscribe\"}".into()))
            .await
            .assured("the client subscribes");
        socket
            .send(Message::Ping(Vec::new()))
            .await
            .assured("the client pings while signaling is held");
        assert!(
            matches!(peer.next().await, PeerEvent::ReceivedPing(_)),
            "a ping during the held handshake is reported before signaling completes"
        );
        let PeerEvent::SignalingCompleted(completed) = peer.next().await else {
            panic!("the peer answers signaling once its hold elapses");
        };
        let mut texts = Vec::new();
        while texts.len() < 2 {
            nervix_primitives::task::consume_budget().await;
            match socket
                .next()
                .await
                .assured("the peer answers signaling and sends its payload")
                .assured("the peer sends valid frames")
            {
                Message::Text(text) => texts.push(text),
                Message::Pong(_) => {}
                other => panic!("unexpected frame from the ping peer: {other:?}"),
            }
        }
        assert_eq!(texts, ["{\"ready\":true}", "{\"user_id\":42}"]);
        socket
            .send(Message::Ping(Vec::new()))
            .await
            .assured("the client pings after signaling");
        let PeerEvent::ReceivedPing(arrived) = peer.next().await else {
            panic!("the peer reports a ping after signaling");
        };
        assert!(arrived >= completed);
        peer.stop().await;
    })
    .await
    .assured("the fixture qualifies within its existing budget");
}

/// Opens a connection to a silent or oversized-message peer, which checks nothing in the upgrade.
async fn open_silent(address: SocketAddr) -> WebSocketStream<TcpStream> {
    let request = format!("ws://{address}/events")
        .into_client_request()
        .assured("the bound fixture publishes a WebSocket endpoint");
    let stream = TcpStream::connect(address)
        .await
        .assured("the client reaches the listening fixture");
    let (socket, _) = tokio_tungstenite::client_async(request, stream)
        .await
        .assured("the peer upgrades every connection");
    socket
}

async fn receive_text(socket: &mut WebSocketStream<TcpStream>) -> String {
    let frame = socket
        .next()
        .await
        .assured("the peer sends one message over each connection")
        .assured("the message is a valid frame");
    let Message::Text(text) = frame else {
        panic!("the peer sends text messages, not {frame:?}");
    };
    text
}

#[nervix_primitives::test]
async fn a_silent_peer_reports_how_the_client_ended_the_connection_it_never_read() {
    timeout(PEER_WAIT, async {
        for going_away in [true, false] {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
                .await
                .assured("the fixture binds");
            let address = listener.local_addr().assured("the listener has an address");
            let mut peer = WebsocketPeer::silent_connection(listener);
            let mut unread = open_silent(address).await;
            assert_eq!(receive_text(&mut unread).await, "{\"user_id\":42}");
            if going_away {
                unread
                    .close(Some(CloseFrame {
                        code: CloseCode::Away,
                        reason: "".into(),
                    }))
                    .await
                    .assured("the client sends its Close");
            }
            // The client read everything the peer sent, so TCP ends in order.
            drop(unread);

            let mut replacement = open_silent(address).await;
            assert_eq!(receive_text(&mut replacement).await, "{\"user_id\":43}");
            assert!(matches!(peer.next().await, PeerEvent::Connected(_)));
            assert!(matches!(peer.next().await, PeerEvent::Connected(_)));
            let PeerEvent::UnreadConnectionEnded(ending) = peer.next().await else {
                panic!("the peer reports how the unread connection ended");
            };
            if going_away {
                let UnreadEnding::Closed(Some(frame)) = ending else {
                    panic!("the peer reads the client's Close behind its unread frames");
                };
                assert_eq!(frame.code, CloseCode::Away);
            } else {
                assert!(
                    matches!(ending, UnreadEnding::WithoutClose),
                    "a connection ended without a Close is reported as such"
                );
            }

            replacement
                .close(None)
                .await
                .assured("the client closes its replacement");
            let answer = replacement
                .next()
                .await
                .assured("the peer answers the client's Close")
                .assured("the answer is a valid frame");
            assert!(matches!(answer, Message::Close(_)), "got {answer:?}");
            peer.join()
                .await
                .assured("the fixture task joins")
                .assured("the peer ends once the client closes its replacement");
        }
    })
    .await
    .assured("the fixture qualifies within its existing budget");
}

#[nervix_primitives::test]
async fn a_silent_peer_takes_a_replacement_close_whose_initiator_already_reset_tcp() {
    timeout(PEER_WAIT, async {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .assured("the fixture binds");
        let address = listener.local_addr().assured("the listener has an address");
        let peer = WebsocketPeer::silent_connection(listener);
        let mut unread = open_silent(address).await;
        receive_text(&mut unread).await;
        drop(unread);
        let mut replacement = open_silent(address).await;
        receive_text(&mut replacement).await;

        // The client writes its Close and resets TCP before the peer can read either: the reply
        // the peer then owes meets a connection that is already gone.
        replacement
            .close(None)
            .await
            .assured("the client sends its Close");
        replacement
            .get_ref()
            .set_zero_linger()
            .assured("a connected socket takes an abortive close");
        drop(replacement);
        peer.join()
            .await
            .assured("the fixture task joins")
            .assured("the Close the peer read is its observation, whatever its reply then meets");
    })
    .await
    .assured("the fixture qualifies within its existing budget");
}

#[nervix_primitives::test]
async fn an_oversized_message_peer_reports_the_refused_connection_ending_before_the_reconnect() {
    timeout(PEER_WAIT, async {
        for message_too_big in [true, false] {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
                .await
                .assured("the fixture binds");
            let address = listener.local_addr().assured("the listener has an address");
            let mut peer = WebsocketPeer::oversized_message(listener, 64);
            let mut refused = open_silent(address).await;
            assert_eq!(receive_text(&mut refused).await, "x".repeat(64));
            if message_too_big {
                refused
                    .close(Some(CloseFrame {
                        code: CloseCode::Size,
                        reason: "".into(),
                    }))
                    .await
                    .assured("the client sends its Close");
            }
            // The client read everything the peer sent, so TCP ends in order.
            drop(refused);
            assert!(matches!(peer.next().await, PeerEvent::Connected(_)));
            // The ending is reported before any replacement opens.
            let PeerEvent::UnreadConnectionEnded(ending) = peer.next().await else {
                panic!("the peer reports how the refused connection ended before a replacement");
            };
            if message_too_big {
                let UnreadEnding::Closed(Some(frame)) = ending else {
                    panic!("the peer reads the client's Close behind the message it refused");
                };
                assert_eq!(frame.code, CloseCode::Size);
            } else {
                assert!(
                    matches!(ending, UnreadEnding::WithoutClose),
                    "a connection ended without a Close is reported as such"
                );
            }

            let mut replacement = open_silent(address).await;
            assert_eq!(receive_text(&mut replacement).await, "{\"user_id\":43}");
            assert!(matches!(peer.next().await, PeerEvent::Connected(_)));
            replacement
                .close(None)
                .await
                .assured("the client closes its replacement");
            let answer = replacement
                .next()
                .await
                .assured("the peer answers the client's Close")
                .assured("the answer is a valid frame");
            assert!(matches!(answer, Message::Close(_)), "got {answer:?}");
            peer.join()
                .await
                .assured("the fixture task joins")
                .assured("the peer ends once the client closes its replacement");
        }
    })
    .await
    .assured("the fixture qualifies within its existing budget");
}

#[nervix_primitives::test]
async fn a_failed_handshake_peer_reports_the_failed_connection_ending_before_the_reconnect() {
    timeout(PEER_WAIT, async {
        for first in [
            FirstHandshake::Refused,
            FirstHandshake::Stalled,
            FirstHandshake::Closed,
        ] {
            for policy_violation in [true, false] {
                let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
                    .await
                    .assured("the fixture binds");
                let address = listener.local_addr().assured("the listener has an address");
                let mut peer = WebsocketPeer::failed_handshake(listener, first);
                let mut failed = open_silent(address).await;
                failed
                    .send(Message::Text("{\"op\":\"subscribe\"}".to_string()))
                    .await
                    .assured("the client sends its subscription");
                if let FirstHandshake::Refused = first {
                    assert_eq!(
                        receive_text(&mut failed).await,
                        "{\"error\":\"subscription refused\"}"
                    );
                }
                if let FirstHandshake::Closed = first {
                    let close = failed
                        .next()
                        .await
                        .assured("the peer sends its Close")
                        .assured("the Close is a valid frame");
                    let Message::Close(Some(frame)) = close else {
                        panic!("the peer closes with its policy refusal");
                    };
                    assert_eq!(frame.code, CloseCode::Policy);
                    assert_eq!(frame.reason, "subscription refused");
                    if policy_violation {
                        failed
                            .flush()
                            .await
                            .assured("the client answers the peer's Close");
                    }
                } else if policy_violation {
                    failed
                        .close(Some(CloseFrame {
                            code: CloseCode::Policy,
                            reason: "".into(),
                        }))
                        .await
                        .assured("the client sends its Close");
                }
                // The client read everything the peer sent, so TCP ends in order.
                drop(failed);
                assert!(matches!(peer.next().await, PeerEvent::Connected(_)));
                // The ending is reported before any replacement opens.
                let PeerEvent::UnreadConnectionEnded(ending) = peer.next().await else {
                    panic!("the peer reports how the failed connection ended before a replacement");
                };
                if policy_violation {
                    let UnreadEnding::Closed(Some(frame)) = ending else {
                        panic!("the peer reads the client's Close behind its subscription");
                    };
                    assert_eq!(frame.code, CloseCode::Policy);
                    if let FirstHandshake::Closed = first {
                        assert_eq!(frame.reason, "subscription refused");
                    }
                } else {
                    assert!(
                        matches!(ending, UnreadEnding::WithoutClose),
                        "a connection ended without a Close is reported as such"
                    );
                }

                let mut replacement = open_silent(address).await;
                assert_eq!(receive_text(&mut replacement).await, "{\"ready\":true}");
                assert_eq!(receive_text(&mut replacement).await, "{\"user_id\":43}");
                assert!(matches!(peer.next().await, PeerEvent::Connected(_)));
                replacement
                    .close(None)
                    .await
                    .assured("the client closes its replacement");
                let answer = replacement
                    .next()
                    .await
                    .assured("the peer answers the client's Close")
                    .assured("the answer is a valid frame");
                assert!(matches!(answer, Message::Close(_)), "got {answer:?}");
                peer.join()
                    .await
                    .assured("the fixture task joins")
                    .assured("the peer ends once the client closes its replacement");
            }
        }
    })
    .await
    .assured("the fixture qualifies within its existing budget");
}

/// Reads the two reports a peer that never reads makes for one connection the client released.
async fn replayed_connection(peer: &mut WebsocketPeer) -> crate::websocket_peer::UnreadConnection {
    assert!(matches!(peer.next().await, PeerEvent::Connected(_)));
    let PeerEvent::UnreadConnectionReplayed(connection) = peer.next().await else {
        panic!("the peer reports what the client wrote once the client released the connection");
    };
    connection
}

#[nervix_primitives::test]
async fn an_unread_connections_peer_reports_what_the_client_wrote_on_every_connection() {
    timeout(PEER_WAIT, async {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .assured("the fixture binds");
        let address = listener.local_addr().assured("the listener has an address");
        let mut peer = WebsocketPeer::unread_connections(listener);
        let internal_error = CloseFrame {
            code: CloseCode::Error,
            reason: "".into(),
        };

        // A message, then the Close that ends the connection.
        let mut subscribed = open_silent(address).await;
        subscribed
            .send(Message::Text("{\"op\":\"subscribe\"}".to_string()))
            .await
            .assured("the client sends its subscription");
        subscribed
            .close(Some(internal_error.clone()))
            .await
            .assured("the client sends its Close");
        drop(subscribed);
        let connection = replayed_connection(&mut peer).await;
        assert_eq!(connection.messages, 1);
        let UnreadEnding::Closed(Some(frame)) = connection.ending else {
            panic!("the peer reads the client's Close behind its subscription");
        };
        assert_eq!(frame.code, CloseCode::Error);

        // The peer keeps accepting: a Close with no message before it.
        let mut closed = open_silent(address).await;
        closed
            .close(Some(internal_error))
            .await
            .assured("the client sends its Close");
        drop(closed);
        let connection = replayed_connection(&mut peer).await;
        assert_eq!(connection.messages, 0);
        let UnreadEnding::Closed(Some(frame)) = connection.ending else {
            panic!("the peer reads the client's Close");
        };
        assert_eq!(frame.code, CloseCode::Error);

        // TCP ends with neither a message nor a Close.
        drop(open_silent(address).await);
        let connection = replayed_connection(&mut peer).await;
        assert_eq!(connection.messages, 0);
        assert!(
            matches!(connection.ending, UnreadEnding::WithoutClose),
            "a connection ended without a Close is reported as such"
        );
    })
    .await
    .assured("the fixture qualifies within its existing budget");
}

/// Opens one connection to the ending peer at `address`, with the driver's outcome of its upgrade.
async fn open_to_ending_peer(
    address: SocketAddr,
) -> Result<WebSocketStream<TcpStream>, Box<WebsocketError>> {
    let stream = TcpStream::connect(address)
        .await
        .assured("the client reaches the listening fixture");
    let request = format!("ws://{address}/events")
        .into_client_request()
        .assured("the bound fixture publishes a WebSocket endpoint");
    match tokio_tungstenite::client_async(request, stream).await {
        Ok((socket, _response)) => Ok(socket),
        Err(error) => Err(Box::new(error)),
    }
}

#[nervix_primitives::test]
async fn an_ending_peer_refuses_every_upgrade_until_it_lets_the_client_in() {
    timeout(PEER_WAIT, async {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .assured("the fixture binds");
        let address = listener.local_addr().assured("the listener has an address");
        let mut peer = WebsocketPeer::ending(
            listener,
            ScriptedEnding::RefuseUpgrade(StatusCode::FORBIDDEN),
        );
        for _ in 0..2 {
            let refused = open_to_ending_peer(address)
                .await
                .err()
                .assured("the fixture accepts no upgrade yet");
            let WebsocketError::Http(response) = *refused else {
                panic!("the fixture answers the upgrade with its status, not {refused:?}");
            };
            assert_eq!(response.status(), StatusCode::FORBIDDEN);
            assert!(matches!(peer.next().await, PeerEvent::RefusedUpgrade(_)));
        }
        peer.send_payload();
        let mut socket = open_to_ending_peer(address)
            .await
            .assured("the peer lets the next connection in");
        assert_eq!(receive_text(&mut socket).await, "{\"user_id\":42}");
        assert!(matches!(peer.next().await, PeerEvent::Connected(_)));
        socket.close(None).await.assured("the client closes");
        assert!(matches!(peer.next().await, PeerEvent::ReceivedClose));
        peer.stop().await;
    })
    .await
    .assured("the fixture qualifies within its existing budget");
}

#[nervix_primitives::test]
async fn an_ending_peer_closes_every_connection_until_it_lets_the_client_in() {
    timeout(PEER_WAIT, async {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .assured("the fixture binds");
        let address = listener.local_addr().assured("the listener has an address");
        let mut peer = WebsocketPeer::ending(
            listener,
            ScriptedEnding::Close(CloseFrame {
                code: CloseCode::Policy,
                reason: "not allowed here".into(),
            }),
        );
        for _ in 0..2 {
            let mut ended = open_to_ending_peer(address)
                .await
                .assured("the peer accepts the upgrade before it closes");
            let close = ended
                .next()
                .await
                .assured("the peer sends its Close")
                .assured("the Close is a valid frame");
            let Message::Close(Some(frame)) = close else {
                panic!("the peer closes with its scripted status, not {close:?}");
            };
            assert_eq!(frame.code, CloseCode::Policy);
            assert_eq!(frame.reason, "not allowed here");
            assert!(matches!(peer.next().await, PeerEvent::Connected(_)));
            assert!(matches!(peer.next().await, PeerEvent::SentClose(_)));
            drop(ended);
        }
        peer.send_payload();
        let mut socket = open_to_ending_peer(address)
            .await
            .assured("the peer lets the next connection in");
        assert_eq!(receive_text(&mut socket).await, "{\"user_id\":42}");
        assert!(matches!(peer.next().await, PeerEvent::Connected(_)));
        drop(socket);
        peer.stop().await;
    })
    .await
    .assured("the fixture qualifies within its existing budget");
}

#[nervix_primitives::test]
async fn an_ending_peer_answers_every_first_message_until_it_lets_the_client_in() {
    timeout(PEER_WAIT, async {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .assured("the fixture binds");
        let address = listener.local_addr().assured("the listener has an address");
        let mut peer = WebsocketPeer::ending(
            listener,
            ScriptedEnding::Reject("{\"error\":\"not today\"}".to_string()),
        );
        for _ in 0..2 {
            let mut rejected = open_to_ending_peer(address)
                .await
                .assured("the peer accepts the upgrade before it answers");
            rejected
                .send(Message::Text("{\"op\":\"subscribe\"}".to_string()))
                .await
                .assured("the client sends its subscription");
            assert_eq!(
                receive_text(&mut rejected).await,
                "{\"error\":\"not today\"}"
            );
            assert!(matches!(peer.next().await, PeerEvent::Connected(_)));
            assert!(matches!(peer.next().await, PeerEvent::RejectedSignaling(_)));
            rejected.close(None).await.assured("the client closes");
            drop(rejected);
        }
        peer.send_payload();
        let mut socket = open_to_ending_peer(address)
            .await
            .assured("the peer lets the next connection in");
        assert_eq!(receive_text(&mut socket).await, "{\"user_id\":42}");
        assert!(matches!(peer.next().await, PeerEvent::Connected(_)));
        drop(socket);
        peer.stop().await;
    })
    .await
    .assured("the fixture qualifies within its existing budget");
}
