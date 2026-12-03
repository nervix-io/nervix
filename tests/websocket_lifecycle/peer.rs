//! The scenario-local WebSocket peer and its public transport observations.
//!
//! Layer: test harness.
//! - **Owns.** Listening connections, bounded events, opening cancellation, public connection
//!   confirmation, payload release, graceful-close observations, a first message above the
//!   client's limit, a first signaling handshake refused or left unanswered, a signaling handshake
//!   answered on every connection, upgrades refused with one HTTP status, connections closed with
//!   one status and first messages answered with one text until the client is let in, how an unread
//!   connection ended and the messages the client wrote before it, measured reconnect instants,
//!   scripted subprotocol answers and measured client ping arrivals.
//! - **Depends on.** Execution primitives, I/O errors and the WebSocket protocol.
//! - **Must not know.** Scenario state, connector internals or runtime ownership handles.

use std::{io, time::Duration};

use futures_util::{SinkExt as _, StreamExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_primitives::{
    net::{TcpListener, TcpStream},
    sync::{
        mpsc::{self, error::TrySendError},
        oneshot,
    },
    task::{AbortOnDropHandle, JoinError},
    time::{Instant, timeout},
};
use tokio::io::AsyncReadExt as _;
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{
        Error as WebsocketError, Message,
        error::ProtocolError,
        handshake::server::{ErrorResponse, Request, Response},
        http::{HeaderValue, StatusCode},
        protocol::{CloseFrame, Role, frame::coding::CloseCode},
    },
};

use super::reply_to_close;

pub(super) const PEER_WAIT: Duration = Duration::from_secs(60);
const DECLARATION_PROBE: &[u8] = b"nervix declaration peer";

enum Opening {
    Confirmed,
    Cancelled,
}

fn opening_failure(error: WebsocketError) -> io::Result<Opening> {
    match &error {
        WebsocketError::ConnectionClosed
        | WebsocketError::AlreadyClosed
        | WebsocketError::Protocol(ProtocolError::ResetWithoutClosingHandshake) => {
            Ok(Opening::Cancelled)
        }
        WebsocketError::Io(error)
            if matches!(
                error.kind(),
                io::ErrorKind::ConnectionReset
                    | io::ErrorKind::ConnectionAborted
                    | io::ErrorKind::BrokenPipe
                    | io::ErrorKind::UnexpectedEof
            ) =>
        {
            Ok(Opening::Cancelled)
        }
        _ => Err(io::Error::other(error)),
    }
}

/// A written HTTP 101 does not prove the client completed its side of the upgrade. Its opening
/// can still be cancelled there. A matching Pong proves it read WebSocket frames before the peer
/// consumes the one payload gate; failures after that confirmation remain fixture failures.
async fn confirm_opening(
    socket: &mut tokio_tungstenite::WebSocketStream<TcpStream>,
) -> io::Result<Opening> {
    timeout(PEER_WAIT, async {
        if let Err(error) = socket.send(Message::Ping(DECLARATION_PROBE.to_vec())).await {
            return opening_failure(error);
        }
        loop {
            nervix_primitives::task::consume_budget().await;
            match socket.next().await {
                Some(Ok(Message::Pong(payload))) if payload == DECLARATION_PROBE => {
                    return Ok(Opening::Confirmed);
                }
                Some(Ok(Message::Close(_))) => {
                    if let Err(error) = socket.flush().await {
                        return opening_failure(error);
                    }
                    return Ok(Opening::Cancelled);
                }
                Some(Ok(_)) => {
                    if let Err(error) = socket.flush().await {
                        return opening_failure(error);
                    }
                }
                Some(Err(error)) => return opening_failure(error),
                None => return Ok(Opening::Cancelled),
            }
        }
    })
    .await
    .map_err(io::Error::other)?
}

/// What a signaling peer answers a subscription with.
const SIGNALING_READY: &str = "{\"ready\":true}";

/// The one payload a signaling peer sends behind its answer.
const SIGNALING_PAYLOAD: &str = "{\"user_id\":42}";

/// Answers the client's subscription, its first text message, sends one payload behind the answer,
/// and reads until the connection ends. A connection that subscribes to nothing is answered
/// nothing, and one the client cancels ends without a failure.
async fn answer_signaling(mut socket: WebSocketStream<TcpStream>) -> io::Result<()> {
    let mut subscribed = false;
    while let Some(message) = socket.next().await {
        nervix_primitives::task::consume_budget().await;
        let answered = match message {
            Ok(Message::Close(_)) => return reply_to_close(&mut socket).await,
            Ok(Message::Text(_)) if !subscribed => {
                subscribed = true;
                match socket.feed(Message::Text(SIGNALING_READY.into())).await {
                    Ok(()) => socket.send(Message::Text(SIGNALING_PAYLOAD.into())).await,
                    Err(error) => Err(error),
                }
            }
            Ok(_) => socket.flush().await,
            Err(error) => Err(error),
        };
        if let Err(error) = answered {
            // Only an ended connection is the client's doing.
            opening_failure(error)?;
            return Ok(());
        }
    }
    Ok(())
}

/// Answers an opening upgrade with `status`. A client that gives up before the answer arrives ends
/// without a failure.
async fn refuse_upgrade(stream: TcpStream, status: StatusCode) -> io::Result<()> {
    #[expect(
        clippy::result_large_err,
        reason = "tungstenite requires an unboxed HTTP rejection response in its handshake \
                  callback"
    )]
    let refuse = |_: &Request, _: Response| -> Result<Response, ErrorResponse> {
        let mut answer = ErrorResponse::new(Some("refused by the fixture".to_string()));
        *answer.status_mut() = status;
        Err(answer)
    };
    match tokio_tungstenite::accept_hdr_async(stream, refuse).await {
        // The answer was written: a refusal is how the driver ends this opening.
        Err(WebsocketError::Http(_)) => Ok(()),
        Err(WebsocketError::Protocol(ProtocolError::HandshakeIncomplete)) => Ok(()),
        Err(error) => opening_failure(error).map(|_cancelled| ()),
        Ok(_) => Err(io::Error::other("the refused upgrade was accepted")),
    }
}

/// Accepts an opening upgrade, closes the connection with `close` and waits for the client to
/// answer or end it. Whether the peer goes on reporting is returned.
async fn end_accepted(
    stream: TcpStream,
    close: CloseFrame<'static>,
    events: &mpsc::Sender<PeerEvent>,
) -> io::Result<bool> {
    let mut socket = match tokio_tungstenite::accept_async(stream).await {
        Ok(socket) => socket,
        Err(WebsocketError::Protocol(ProtocolError::HandshakeIncomplete)) => return Ok(true),
        Err(error) => return opening_failure(error).map(|_cancelled| true),
    };
    if !report(events, PeerEvent::Connected(Instant::now())) {
        return Ok(false);
    }
    let at = Instant::now();
    socket.close(Some(close)).await.map_err(io::Error::other)?;
    if !report(events, PeerEvent::SentClose(at)) {
        return Ok(false);
    }
    await_client_end(&mut socket).await?;
    Ok(true)
}

/// Accepts an opening upgrade, answers the client's first message with `answer` and waits for the
/// client to end the connection. Whether the peer goes on reporting is returned.
async fn reject_accepted(
    stream: TcpStream,
    answer: &str,
    events: &mpsc::Sender<PeerEvent>,
) -> io::Result<bool> {
    let mut socket = match tokio_tungstenite::accept_async(stream).await {
        Ok(socket) => socket,
        Err(WebsocketError::Protocol(ProtocolError::HandshakeIncomplete)) => return Ok(true),
        Err(error) => return opening_failure(error).map(|_cancelled| true),
    };
    if !report(events, PeerEvent::Connected(Instant::now())) {
        return Ok(false);
    }
    match timeout(PEER_WAIT, socket.next()).await {
        Ok(Some(Ok(_))) => {}
        Ok(Some(Err(error))) => return opening_failure(error).map(|_cancelled| true),
        Ok(None) => return Ok(true),
        Err(error) => return Err(io::Error::other(error)),
    }
    let at = Instant::now();
    socket
        .send(Message::Text(answer.to_string()))
        .await
        .map_err(io::Error::other)?;
    if !report(events, PeerEvent::RejectedSignaling(at)) {
        return Ok(false);
    }
    await_client_end(&mut socket).await?;
    Ok(true)
}

/// Waits until the client closes the connection or ends TCP, whatever it sends before. The peer
/// accepts its next connection only then.
async fn await_client_end(socket: &mut WebSocketStream<TcpStream>) -> io::Result<()> {
    let ended = timeout(PEER_WAIT, async {
        while let Some(Ok(message)) = socket.next().await {
            nervix_primitives::task::consume_budget().await;
            if let Message::Close(_) = message {
                return;
            }
        }
    });
    ended.await.map_err(io::Error::other)
}

/// Serves one connection the peer lets in: one payload, then frames until the client closes it.
/// Whether the peer goes on reporting is returned.
async fn serve_let_in(stream: TcpStream, events: &mpsc::Sender<PeerEvent>) -> io::Result<bool> {
    let mut socket = match tokio_tungstenite::accept_async(stream).await {
        Ok(socket) => socket,
        Err(WebsocketError::Protocol(ProtocolError::HandshakeIncomplete)) => return Ok(true),
        Err(error) => return opening_failure(error).map(|_cancelled| true),
    };
    if !report(events, PeerEvent::Connected(Instant::now())) {
        return Ok(false);
    }
    socket
        .send(Message::Text("{\"user_id\":42}".into()))
        .await
        .map_err(io::Error::other)?;
    while let Some(message) = socket.next().await {
        nervix_primitives::task::consume_budget().await;
        match message {
            Ok(Message::Close(_)) => {
                reply_to_close(&mut socket).await?;
                return Ok(report(events, PeerEvent::ReceivedClose));
            }
            Ok(_) => socket.flush().await.map_err(io::Error::other)?,
            Err(error) => return opening_failure(error).map(|_cancelled| true),
        }
    }
    Ok(report(events, PeerEvent::Ended))
}

pub(crate) struct WebsocketPeer {
    events: mpsc::Receiver<PeerEvent>,
    payload: Option<oneshot::Sender<()>>,
    task: AbortOnDropHandle<io::Result<()>>,
}

pub(super) enum PeerEvent {
    OpeningCancelled,
    Connected(Instant),
    SentClose(Instant),
    /// The peer answered an opening upgrade with its scripted refusal. The instant is taken before
    /// the answer is written, so the client cannot have read the answer earlier.
    RefusedUpgrade(Instant),
    /// The peer answered the client's first message with its scripted text. The instant is taken
    /// before the answer is written, so the client cannot have read the answer earlier.
    RejectedSignaling(Instant),
    ReceivedClose,
    TransportFailure(tokio_tungstenite::tungstenite::Error),
    Ended,
    /// An opening upgrade completed, with the client's `sec-websocket-protocol` offer exactly as
    /// it arrived, when the client made one.
    Upgraded {
        offer: Option<String>,
    },
    /// The peer is about to answer the client's signaling handshake. The instant is taken before
    /// the answer is written, so the client cannot have read the answer earlier.
    SignalingCompleted(Instant),
    /// A client ping arrived.
    ReceivedPing(Instant),
    /// The client released the connection this peer never read, and this is how it ended.
    UnreadConnectionEnded(UnreadEnding),
    /// The client released the connection this peer never read, and this is what it wrote there.
    UnreadConnectionReplayed(UnreadConnection),
}

/// How the client ended a connection whose peer never read it.
pub(crate) enum UnreadEnding {
    /// A Close frame, with the status it carried, came before the end of TCP.
    Closed(Option<CloseFrame<'static>>),
    /// TCP ended with no Close frame before it.
    WithoutClose,
}

/// What the client wrote on a connection whose peer never read it.
pub(crate) struct UnreadConnection {
    /// The text and binary messages that came before the connection's ending.
    pub(crate) messages: usize,
    pub(crate) ending: UnreadEnding,
}

impl UnreadEnding {
    async fn read(unread: WebSocketStream<TcpStream>) -> io::Result<Self> {
        let connection = UnreadConnection::read(unread).await?;
        Ok(connection.ending)
    }
}

impl UnreadConnection {
    /// Reads everything TCP delivered on a connection the peer never read, once the client has
    /// released it, then reads it again through the WebSocket driver. Nothing is written back: the
    /// pongs the driver queues for the unanswered pings go nowhere, so a reply cannot fail the
    /// reading or hide the frames behind it.
    async fn read(mut unread: WebSocketStream<TcpStream>) -> io::Result<Self> {
        let mut delivered = Vec::new();
        let ended = timeout(PEER_WAIT, unread.get_mut().read_to_end(&mut delivered))
            .await
            .map_err(io::Error::other)?;
        if let Err(error) = ended
            && !matches!(
                error.kind(),
                io::ErrorKind::ConnectionReset | io::ErrorKind::ConnectionAborted
            )
        {
            return Err(error);
        }
        let mut replay = WebSocketStream::from_raw_socket(
            tokio::io::join(io::Cursor::new(delivered), tokio::io::sink()),
            Role::Server,
            None,
        )
        .await;
        let mut messages = 0_usize;
        loop {
            nervix_primitives::task::consume_budget().await;
            let ending = match replay.next().await {
                Some(Ok(Message::Close(frame))) => UnreadEnding::Closed(frame),
                Some(Ok(Message::Text(_) | Message::Binary(_))) => {
                    messages = messages
                        .checked_add(1)
                        .verified("the replay counts the messages of one bounded TCP read");
                    continue;
                }
                Some(Ok(Message::Ping(_) | Message::Pong(_) | Message::Frame(_))) => continue,
                Some(Err(WebsocketError::Protocol(
                    ProtocolError::ResetWithoutClosingHandshake,
                )))
                | None => UnreadEnding::WithoutClose,
                Some(Err(error)) => return Err(io::Error::other(error)),
            };
            return Ok(Self { messages, ending });
        }
    }
}

/// How a failed-handshake peer fails the client's first signaling handshake.
#[derive(Clone, Copy)]
pub(crate) enum FirstHandshake {
    /// Answers with `{"error":"subscription refused"}`, which the protocol's `FAIL JAQ '.error'`
    /// guard rejects.
    Refused,
    /// Never answers, so the protocol's `TIMEOUT` ends the handshake.
    Stalled,
    /// Starts the closing handshake with a policy refusal and retains the exact reply.
    Closed,
}

/// What an ending peer does with every connection until it lets the client in.
pub(crate) enum ScriptedEnding {
    /// Answers the opening upgrade with this HTTP status.
    RefuseUpgrade(StatusCode),
    /// Accepts the opening upgrade and closes the connection with this frame.
    Close(CloseFrame<'static>),
    /// Accepts the opening upgrade and answers the client's first message with this text, which the
    /// client's signaling protocol rejects.
    Reject(String),
}

/// What a subprotocol peer answers to the `sec-websocket-protocol` offer of every opening upgrade.
pub(crate) enum SubprotocolAnswer {
    /// Selects this protocol, whether or not the client offered it.
    Select(String),
    /// Selects no protocol, whatever the client offered.
    Nothing,
}

/// Sends an event a test may never wait for. A full channel drops it, so a peer that keeps
/// answering connections or pings never stops on its observer; a closed one ends the peer.
fn report(events: &mpsc::Sender<PeerEvent>, event: PeerEvent) -> bool {
    match events.try_send(event) {
        Ok(()) | Err(TrySendError::Full(_)) => true,
        Err(TrySendError::Closed(_)) => false,
    }
}

impl WebsocketPeer {
    pub(super) fn declaration(listener: TcpListener) -> Self {
        let (events_tx, events) = mpsc::channel(64);
        let (payload_tx, payload_rx) = oneshot::channel();
        let mut payload_release = Some(payload_rx);
        let task = nervix_primitives::task::spawn(async move {
            loop {
                nervix_primitives::task::consume_budget().await;
                let (stream, _) = listener.accept().await?;
                #[expect(clippy::result_large_err, reason = "tungstenite requires an unboxed HTTP rejection response in its handshake callback")]
                let verify_upgrade = |request: &tokio_tungstenite::tungstenite::handshake::server::Request, mut response: tokio_tungstenite::tungstenite::handshake::server::Response| {
                    if request.headers().get("authorization") != Some(&tokio_tungstenite::tungstenite::http::HeaderValue::from_static("Bearer fixture")) {
                        return Err(tokio_tungstenite::tungstenite::http::Response::builder().status(401).body(Some("missing fixture authorization".to_string())).assured("401 and a string body form a response"));
                    }
                    response.headers_mut().append("x-upgrade", "ready".parse().assured("ready is a valid header value"));
                    Ok(response)
                };
                let mut socket =
                    match tokio_tungstenite::accept_hdr_async(stream, verify_upgrade).await {
                        Ok(socket) => socket,
                        Err(WebsocketError::Protocol(ProtocolError::HandshakeIncomplete)) => {
                            // Source replacement can cancel an opening before it becomes a WebSocket.
                            // Keep the pending payload for the next completed upgrade.
                            if events_tx.send(PeerEvent::OpeningCancelled).await.is_err() {
                                return Ok(());
                            }
                            continue;
                        }
                        Err(error) => return Err(io::Error::other(error)),
                    };
                match confirm_opening(&mut socket).await? {
                    Opening::Confirmed => {}
                    Opening::Cancelled => {
                        if events_tx.send(PeerEvent::OpeningCancelled).await.is_err() {
                            return Ok(());
                        }
                        continue;
                    }
                }
                if let Some(release) = payload_release.take() {
                    if release.await.is_err() {
                        return Ok(());
                    }
                    socket
                        .send(Message::Text("{\"user_id\":42}".into()))
                        .await
                        .map_err(io::Error::other)?;
                    socket
                        .send(Message::Binary(b"{\"user_id\":43}".to_vec()))
                        .await
                        .map_err(io::Error::other)?;
                }
                while let Some(message) = socket.next().await {
                    nervix_primitives::task::consume_budget().await;
                    match message.map_err(io::Error::other)? {
                        Message::Close(_) => {
                            reply_to_close(&mut socket).await?;
                            if events_tx.send(PeerEvent::ReceivedClose).await.is_err() {
                                return Ok(());
                            }
                            break;
                        }
                        _ => socket.flush().await.map_err(io::Error::other)?,
                    }
                }
            }
        });
        Self {
            events,
            payload: Some(payload_tx),
            task: AbortOnDropHandle::new(task),
        }
    }

    pub(super) fn start(listener: TcpListener, mut closes: usize) -> Self {
        let (events_tx, events) = mpsc::channel(64);
        let (payload_tx, payload_rx) = oneshot::channel();
        let mut payload_release = if closes > 0 { Some(payload_rx) } else { None };
        let task = nervix_primitives::task::spawn(async move {
            loop {
                nervix_primitives::task::consume_budget().await;
                let (stream, _) = listener.accept().await?;
                let mut socket = tokio_tungstenite::accept_async(stream)
                    .await
                    .map_err(io::Error::other)?;
                if events_tx
                    .send(PeerEvent::Connected(Instant::now()))
                    .await
                    .is_err()
                {
                    return Ok(());
                }
                if closes > 0 {
                    closes -= 1;
                    let at = Instant::now();
                    socket
                        .close(Some(CloseFrame {
                            code: CloseCode::Again,
                            reason: "fixture restart".into(),
                        }))
                        .await
                        .map_err(io::Error::other)?;
                    if events_tx.send(PeerEvent::SentClose(at)).await.is_err() {
                        return Ok(());
                    }
                    // The client can acknowledge the Close or end TCP. Neither observation is
                    // used as a timing gate: the next connection is timed from the Close sent.
                    match timeout(PEER_WAIT, socket.next()).await {
                        Ok(_) => {}
                        Err(error) => return Err(io::Error::other(error)),
                    }
                    continue;
                }
                if let Some(release) = payload_release.take()
                    && release.await.is_err()
                {
                    return Ok(());
                }
                socket
                    .send(Message::Text("{\"user_id\":42}".into()))
                    .await
                    .map_err(io::Error::other)?;
                loop {
                    nervix_primitives::task::consume_budget().await;
                    let event = match socket.next().await {
                        Some(Ok(Message::Close(_))) => {
                            reply_to_close(&mut socket).await?;
                            PeerEvent::ReceivedClose
                        }
                        Some(Ok(_)) => continue,
                        Some(Err(error)) => PeerEvent::TransportFailure(error),
                        None => PeerEvent::Ended,
                    };
                    if events_tx.send(event).await.is_err() {
                        return Ok(());
                    }
                    break;
                }
            }
        });
        Self {
            events,
            payload: Some(payload_tx),
            task: AbortOnDropHandle::new(task),
        }
    }

    pub(super) fn send_payload(&mut self) {
        self.payload
            .take()
            .assured("the scenario releases its payload once")
            .send(())
            .assured("the peer waits for its payload to be released");
    }

    pub(super) async fn join(self) -> Result<io::Result<()>, JoinError> {
        self.task.await
    }

    pub(crate) async fn stop(self) {
        self.task.abort();
        match timeout(PEER_WAIT, self.join())
            .await
            .assured("the peer task observes cancellation")
        {
            Err(error) if error.is_cancelled() => {}
            Ok(Ok(())) => {}
            outcome => panic!("the WebSocket fixture failed: {outcome:?}"),
        }
    }

    pub(super) async fn next(&mut self) -> PeerEvent {
        timeout(PEER_WAIT, self.events.recv())
            .await
            .assured("the WebSocket lifecycle peer makes progress within its fixture budget")
            .assured("the WebSocket lifecycle peer task remains alive")
    }
}

impl WebsocketPeer {
    pub(super) fn idle_blackhole(listener: TcpListener) -> Self {
        let (events_tx, events) = mpsc::channel(64);
        let task = nervix_primitives::task::spawn(async move {
            let (mut stream, _) = listener.accept().await?;
            loop {
                nervix_primitives::task::consume_budget().await;
                let socket = tokio_tungstenite::accept_async(stream)
                    .await
                    .map_err(io::Error::other)?;
                if events_tx
                    .send(PeerEvent::Connected(Instant::now()))
                    .await
                    .is_err()
                {
                    return Ok(());
                }
                // One live TCP connection, never polled for WebSocket frames or client pings.
                let (replacement, _) = listener.accept().await?;
                drop(socket);
                stream = replacement;
            }
        });
        Self {
            events,
            payload: None,
            task: AbortOnDropHandle::new(task),
        }
    }

    pub(super) fn handshake_flood(listener: TcpListener, frames: usize) -> Self {
        let (events_tx, events) = mpsc::channel(64);
        let task = nervix_primitives::task::spawn(async move {
            loop {
                nervix_primitives::task::consume_budget().await;
                let (stream, _) = listener.accept().await?;
                let mut socket = tokio_tungstenite::accept_async(stream)
                    .await
                    .map_err(io::Error::other)?;
                if events_tx
                    .send(PeerEvent::Connected(Instant::now()))
                    .await
                    .is_err()
                {
                    return Ok(());
                }
                socket
                    .send(Message::Text("{\"open\":true}".into()))
                    .await
                    .map_err(io::Error::other)?;
                for user_id in 0..frames {
                    nervix_primitives::task::consume_budget().await;
                    socket
                        .send(Message::Text(format!("{{\"user_id\":{user_id}}}")))
                        .await
                        .map_err(io::Error::other)?;
                }
                socket
                    .send(Message::Text("{\"ready\":true}".into()))
                    .await
                    .map_err(io::Error::other)?;
                // The ready marker follows the payload frames. A full handoff holds it behind
                // backpressure until the signaling timeout.
                while let Some(message) = socket.next().await {
                    nervix_primitives::task::consume_budget().await;
                    match message {
                        Ok(Message::Close(_)) | Err(_) => break,
                        Ok(_) => socket.flush().await.map_err(io::Error::other)?,
                    }
                }
            }
        });
        Self {
            events,
            payload: None,
            task: AbortOnDropHandle::new(task),
        }
    }

    /// Accepts one connection and sends one payload over it, then never reads it again: the
    /// client's pings go unanswered. Over the replacement the client opens, it sends a second
    /// payload, reports how the client ended the unread connection, and answers until the client
    /// closes the replacement.
    pub(super) fn silent_connection(listener: TcpListener) -> Self {
        // Both connections and the unread one's ending, so a report never waits on the observer
        // while the replacement's pings go unanswered.
        let (events_tx, events) = mpsc::channel(3);
        let task = nervix_primitives::task::spawn(async move {
            let (stream, _) = listener.accept().await?;
            let mut silent = tokio_tungstenite::accept_async(stream)
                .await
                .map_err(io::Error::other)?;
            events_tx
                .send(PeerEvent::Connected(Instant::now()))
                .await
                .map_err(io::Error::other)?;
            silent
                .send(Message::Text("{\"user_id\":42}".into()))
                .await
                .map_err(io::Error::other)?;
            // Keep TCP open without polling the WebSocket: even client pings get no pong.
            let (stream, _) = listener.accept().await?;
            let mut replacement = tokio_tungstenite::accept_async(stream)
                .await
                .map_err(io::Error::other)?;
            events_tx
                .send(PeerEvent::Connected(Instant::now()))
                .await
                .map_err(io::Error::other)?;
            replacement
                .send(Message::Text("{\"user_id\":43}".into()))
                .await
                .map_err(io::Error::other)?;
            // The client released the unread connection before it opened the replacement.
            let ending = UnreadEnding::read(silent).await?;
            events_tx
                .send(PeerEvent::UnreadConnectionEnded(ending))
                .await
                .map_err(io::Error::other)?;
            while let Some(message) = replacement.next().await {
                nervix_primitives::task::consume_budget().await;
                match message.map_err(io::Error::other)? {
                    Message::Close(_) => {
                        reply_to_close(&mut replacement).await?;
                        break;
                    }
                    _ => replacement.flush().await.map_err(io::Error::other)?,
                }
            }
            Ok(())
        });
        Self {
            events,
            payload: None,
            task: AbortOnDropHandle::new(task),
        }
    }

    /// Accepts one connection and sends it one text message of `size` bytes, which a client
    /// whose message limit is smaller refuses, then never reads that connection again. It
    /// reports how the client ended it as soon as TCP ends, while it accepts the replacement the
    /// client opens, so the two reports arrive in the order they happened. Over the replacement it
    /// sends one payload and answers until the client closes it.
    pub(super) fn oversized_message(listener: TcpListener, size: usize) -> Self {
        // Both connections and the refused one's ending, so a report never waits on the observer.
        let (events_tx, events) = mpsc::channel(3);
        let task = nervix_primitives::task::spawn(async move {
            let (stream, _) = listener.accept().await?;
            let mut refused = tokio_tungstenite::accept_async(stream)
                .await
                .map_err(io::Error::other)?;
            events_tx
                .send(PeerEvent::Connected(Instant::now()))
                .await
                .map_err(io::Error::other)?;
            refused
                .send(Message::Text("x".repeat(size)))
                .await
                .map_err(io::Error::other)?;
            let refused_ending = async {
                let ending = UnreadEnding::read(refused).await?;
                events_tx
                    .send(PeerEvent::UnreadConnectionEnded(ending))
                    .await
                    .map_err(io::Error::other)
            };
            let replacement = async {
                let (stream, _) = listener.accept().await?;
                let replacement = tokio_tungstenite::accept_async(stream)
                    .await
                    .map_err(io::Error::other)?;
                events_tx
                    .send(PeerEvent::Connected(Instant::now()))
                    .await
                    .map_err(io::Error::other)?;
                io::Result::Ok(replacement)
            };
            // TCP ended before the client reconnected, so the ending is read first when a delayed
            // peer finds both.
            let (refused_ending, replacement) = tokio::join!(biased; refused_ending, replacement);
            refused_ending?;
            let mut replacement = replacement?;
            replacement
                .send(Message::Text("{\"user_id\":43}".into()))
                .await
                .map_err(io::Error::other)?;
            while let Some(message) = replacement.next().await {
                nervix_primitives::task::consume_budget().await;
                match message.map_err(io::Error::other)? {
                    Message::Close(_) => {
                        reply_to_close(&mut replacement).await?;
                        break;
                    }
                    _ => replacement.flush().await.map_err(io::Error::other)?,
                }
            }
            Ok(())
        });
        Self {
            events,
            payload: None,
            task: AbortOnDropHandle::new(task),
        }
    }

    /// Accepts one connection and fails the client's signaling handshake over it as `first`
    /// scripts, then never reads that connection. It reports how the client ended it as soon as
    /// TCP ends, while it accepts the replacement the client opens, so the two reports arrive in
    /// the order they happened. Over the replacement it answers the handshake with
    /// `{"ready":true}`, sends one payload and answers until the client closes it.
    pub(super) fn failed_handshake(listener: TcpListener, first: FirstHandshake) -> Self {
        // Both connections and the failed one's ending, so a report never waits on the observer.
        let (events_tx, events) = mpsc::channel(3);
        let task = nervix_primitives::task::spawn(async move {
            let (stream, _) = listener.accept().await?;
            let mut failed = tokio_tungstenite::accept_async(stream)
                .await
                .map_err(io::Error::other)?;
            events_tx
                .send(PeerEvent::Connected(Instant::now()))
                .await
                .map_err(io::Error::other)?;
            match first {
                FirstHandshake::Refused => failed
                    .send(Message::Text("{\"error\":\"subscription refused\"}".into()))
                    .await
                    .map_err(io::Error::other)?,
                FirstHandshake::Stalled => {}
                FirstHandshake::Closed => failed
                    .send(Message::Close(Some(CloseFrame {
                        code: CloseCode::Policy,
                        reason: "subscription refused".into(),
                    })))
                    .await
                    .map_err(io::Error::other)?,
            }
            let failed_ending = async {
                let ending = UnreadEnding::read(failed).await?;
                events_tx
                    .send(PeerEvent::UnreadConnectionEnded(ending))
                    .await
                    .map_err(io::Error::other)
            };
            let replacement = async {
                let (stream, _) = listener.accept().await?;
                let replacement = tokio_tungstenite::accept_async(stream)
                    .await
                    .map_err(io::Error::other)?;
                events_tx
                    .send(PeerEvent::Connected(Instant::now()))
                    .await
                    .map_err(io::Error::other)?;
                io::Result::Ok(replacement)
            };
            // TCP ended before the client reconnected, so the ending is read first when a delayed
            // peer finds both.
            let (failed_ending, replacement) = tokio::join!(biased; failed_ending, replacement);
            failed_ending?;
            let mut replacement = replacement?;
            for answer in ["{\"ready\":true}", "{\"user_id\":43}"] {
                replacement
                    .send(Message::Text(answer.into()))
                    .await
                    .map_err(io::Error::other)?;
            }
            while let Some(message) = replacement.next().await {
                nervix_primitives::task::consume_budget().await;
                match message.map_err(io::Error::other)? {
                    Message::Close(_) => {
                        reply_to_close(&mut replacement).await?;
                        break;
                    }
                    _ => replacement.flush().await.map_err(io::Error::other)?,
                }
            }
            Ok(())
        });
        Self {
            events,
            payload: None,
            task: AbortOnDropHandle::new(task),
        }
    }

    /// Accepts every connection the client opens and never reads one, so the client's handshake
    /// messages, pongs and Close reach no reader. Once the client releases a connection it reports
    /// what the client wrote there, then accepts the next, so a client that fails every handshake
    /// keeps finding it. A report the observer has no room for is dropped.
    pub(super) fn unread_connections(listener: TcpListener) -> Self {
        let (events_tx, events) = mpsc::channel(8);
        let task = nervix_primitives::task::spawn(async move {
            loop {
                nervix_primitives::task::consume_budget().await;
                let (stream, _) = listener.accept().await?;
                let unread = tokio_tungstenite::accept_async(stream)
                    .await
                    .map_err(io::Error::other)?;
                if !report(&events_tx, PeerEvent::Connected(Instant::now())) {
                    return Ok(());
                }
                let connection = UnreadConnection::read(unread).await?;
                if !report(&events_tx, PeerEvent::UnreadConnectionReplayed(connection)) {
                    return Ok(());
                }
            }
        });
        Self {
            events,
            payload: None,
            task: AbortOnDropHandle::new(task),
        }
    }
}

impl WebsocketPeer {
    /// Answers the subprotocol offer of every opening upgrade as scripted and reports the offer
    /// it read. Over each connection the client keeps, it sends one payload, then reads until the
    /// client closes. A client that refuses the answer ends its connection right after the upgrade.
    pub(crate) fn subprotocol(listener: TcpListener, answer: SubprotocolAnswer) -> Self {
        let (events_tx, events) = mpsc::channel(64);
        let task = nervix_primitives::task::spawn(async move {
            loop {
                nervix_primitives::task::consume_budget().await;
                let (stream, _) = listener.accept().await?;
                let mut offer = None;
                #[expect(
                    clippy::result_large_err,
                    reason = "tungstenite requires an unboxed HTTP rejection response in its \
                              handshake callback"
                )]
                let answer_upgrade = |request: &Request,
                                      mut response: Response|
                 -> Result<Response, ErrorResponse> {
                    if let Some(value) = request.headers().get("sec-websocket-protocol") {
                        let value = value
                            .to_str()
                            .assured("a Nervix client offers visible-ASCII subprotocol tokens");
                        offer = Some(value.to_string());
                    }
                    if let SubprotocolAnswer::Select(protocol) = &answer {
                        response.headers_mut().insert(
                            "sec-websocket-protocol",
                            HeaderValue::from_str(protocol)
                                .assured("the scripted subprotocol is a header value"),
                        );
                    }
                    Ok(response)
                };
                let mut socket =
                    match tokio_tungstenite::accept_hdr_async(stream, answer_upgrade).await {
                        Ok(socket) => socket,
                        // A refusing client can end TCP before the upgrade's last bytes are written.
                        // Any other upgrade failure remains a fixture failure.
                        Err(error) => {
                            opening_failure(error)?;
                            continue;
                        }
                    };
                if !report(&events_tx, PeerEvent::Upgraded { offer }) {
                    return Ok(());
                }
                if socket
                    .send(Message::Text("{\"user_id\":42}".into()))
                    .await
                    .is_err()
                {
                    // The client refused the answer and ended this connection.
                    continue;
                }
                while let Some(message) = socket.next().await {
                    nervix_primitives::task::consume_budget().await;
                    match message {
                        Ok(Message::Close(_)) => {
                            reply_to_close(&mut socket).await?;
                            break;
                        }
                        Ok(_) => {
                            if socket.flush().await.is_err() {
                                break;
                            }
                        }
                        // A refused or dropped connection ends; the next one is answered the same.
                        Err(_) => break,
                    }
                }
            }
        });
        Self {
            events,
            payload: None,
            task: AbortOnDropHandle::new(task),
        }
    }

    /// Ends every connection as `ending` scripts until [`Self::send_payload`] lets the client in, and
    /// reports the instant of each ending: the one before it answers an upgrade with its refusal,
    /// sends its Close or answers the client's first message. The connection that is let in gets one
    /// payload, is read until the client closes it and reported, and the peer then keeps letting the
    /// client in.
    pub(crate) fn ending(listener: TcpListener, ending: ScriptedEnding) -> Self {
        let (events_tx, events) = mpsc::channel(64);
        let (payload_tx, mut let_in) = oneshot::channel();
        let task = nervix_primitives::task::spawn(async move {
            let mut ends_connections = true;
            loop {
                nervix_primitives::task::consume_budget().await;
                let (stream, _) = listener.accept().await?;
                if ends_connections && let_in.try_recv().is_ok() {
                    ends_connections = false;
                }
                if !ends_connections {
                    if !serve_let_in(stream, &events_tx).await? {
                        return Ok(());
                    }
                    continue;
                }
                match &ending {
                    ScriptedEnding::RefuseUpgrade(status) => {
                        let at = Instant::now();
                        refuse_upgrade(stream, *status).await?;
                        if !report(&events_tx, PeerEvent::RefusedUpgrade(at)) {
                            return Ok(());
                        }
                    }
                    ScriptedEnding::Close(close) => {
                        if !end_accepted(stream, close.clone(), &events_tx).await? {
                            return Ok(());
                        }
                    }
                    ScriptedEnding::Reject(answer) => {
                        if !reject_accepted(stream, answer, &events_tx).await? {
                            return Ok(());
                        }
                    }
                }
            }
        });
        Self {
            events,
            payload: Some(payload_tx),
            task: AbortOnDropHandle::new(task),
        }
    }

    /// Answers the signaling of every connection the client opens, one after another, as
    /// [`answer_signaling`] does. A client whose replaced ingestor cancelled an opening or a
    /// handshake finds the peer again.
    pub(crate) fn signaling(listener: TcpListener) -> Self {
        let (events_tx, events) = mpsc::channel(64);
        let task = nervix_primitives::task::spawn(async move {
            loop {
                nervix_primitives::task::consume_budget().await;
                let (stream, _) = listener.accept().await?;
                let socket = match tokio_tungstenite::accept_async(stream).await {
                    Ok(socket) => socket,
                    // The client cancelled its opening before it became a WebSocket.
                    Err(WebsocketError::Protocol(ProtocolError::HandshakeIncomplete)) => continue,
                    Err(error) => {
                        opening_failure(error)?;
                        continue;
                    }
                };
                if !report(&events_tx, PeerEvent::Connected(Instant::now())) {
                    return Ok(());
                }
                answer_signaling(socket).await?;
            }
        });
        Self {
            events,
            payload: None,
            task: AbortOnDropHandle::new(task),
        }
    }

    /// Accepts one connection and holds the client's signaling handshake open for `hold` after its
    /// subscription arrives, reading all the while, before answering it with `{"ready":true}`.
    /// Then it sends one payload and reports every client ping with the instant it arrived. Pings
    /// read before the answer are reported before `SignalingCompleted`, so a ping that signaling
    /// should have withheld is visible in order.
    pub(crate) fn ping_cadence(listener: TcpListener, hold: Duration) -> Self {
        let (events_tx, events) = mpsc::channel(64);
        let task = nervix_primitives::task::spawn(async move {
            let (stream, _) = listener.accept().await?;
            let socket = tokio_tungstenite::accept_async(stream)
                .await
                .map_err(io::Error::other)?;
            let peer = PingCadencePeer {
                socket,
                events: events_tx,
            };
            peer.run(hold).await
        });
        Self {
            events,
            payload: None,
            task: AbortOnDropHandle::new(task),
        }
    }
}

/// Whether the test still observes a peer's events. A peer whose observer left ends quietly.
enum Observation {
    Continues,
    Left,
}

/// The next client frame that is not a ping, once every ping before it is reported and answered.
enum AfterPings {
    Frame(Message),
    Failed(WebsocketError),
    Ended,
    ObserverLeft,
}

/// The one connection a ping-cadence peer accepts, with the events it reports.
struct PingCadencePeer {
    socket: tokio_tungstenite::WebSocketStream<TcpStream>,
    events: mpsc::Sender<PeerEvent>,
}

impl PingCadencePeer {
    async fn run(mut self, hold: Duration) -> io::Result<()> {
        if !report(&self.events, PeerEvent::Connected(Instant::now())) {
            return Ok(());
        }
        if let Observation::Left = self.await_subscription().await? {
            return Ok(());
        }
        if let Observation::Left = self.hold_signaling(hold).await? {
            return Ok(());
        }
        if !report(&self.events, PeerEvent::SignalingCompleted(Instant::now())) {
            return Ok(());
        }
        self.send_text("{\"ready\":true}").await?;
        self.send_text("{\"user_id\":42}").await?;
        self.record_pings_until_the_connection_ends().await
    }

    /// Reports each ping with the instant it arrived and flushes the pong the transport queued
    /// for it, until another frame, a failure or the end of the connection arrives.
    async fn next_after_pings(&mut self) -> io::Result<AfterPings> {
        loop {
            nervix_primitives::task::consume_budget().await;
            match self.socket.next().await {
                Some(Ok(Message::Ping(_))) => {
                    if !report(&self.events, PeerEvent::ReceivedPing(Instant::now())) {
                        return Ok(AfterPings::ObserverLeft);
                    }
                    self.socket.flush().await.map_err(io::Error::other)?;
                }
                Some(Ok(frame)) => return Ok(AfterPings::Frame(frame)),
                Some(Err(error)) => return Ok(AfterPings::Failed(error)),
                None => return Ok(AfterPings::Ended),
            }
        }
    }

    /// The client's signaling opens with its subscription, its first text frame.
    async fn await_subscription(&mut self) -> io::Result<Observation> {
        loop {
            nervix_primitives::task::consume_budget().await;
            match self.next_after_pings().await? {
                AfterPings::Frame(Message::Text(_)) => return Ok(Observation::Continues),
                AfterPings::Frame(_) => self.socket.flush().await.map_err(io::Error::other)?,
                AfterPings::Failed(error) => return Err(io::Error::other(error)),
                AfterPings::Ended => {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "the client ended before its signaling subscription",
                    ));
                }
                AfterPings::ObserverLeft => return Ok(Observation::Left),
            }
        }
    }

    /// Keeps reading for `hold` without answering the subscription. The hold elapsing with the
    /// connection open is the scripted path.
    async fn hold_signaling(&mut self, hold: Duration) -> io::Result<Observation> {
        let held = timeout(hold, self.read_while_held()).await;
        match held {
            Err(_) => Ok(Observation::Continues),
            Ok(ended_early) => ended_early,
        }
    }

    /// Returns only when the held connection fails, ends or loses its observer.
    async fn read_while_held(&mut self) -> io::Result<Observation> {
        loop {
            nervix_primitives::task::consume_budget().await;
            match self.next_after_pings().await? {
                AfterPings::Frame(_) => self.socket.flush().await.map_err(io::Error::other)?,
                AfterPings::Failed(error) => return Err(io::Error::other(error)),
                AfterPings::Ended => {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "the client ended while its signaling was held",
                    ));
                }
                AfterPings::ObserverLeft => return Ok(Observation::Left),
            }
        }
    }

    async fn send_text(&mut self, text: &str) -> io::Result<()> {
        self.socket
            .send(Message::Text(text.into()))
            .await
            .map_err(io::Error::other)
    }

    /// Reports every later ping, then how the connection ended.
    async fn record_pings_until_the_connection_ends(&mut self) -> io::Result<()> {
        loop {
            nervix_primitives::task::consume_budget().await;
            let ending = match self.next_after_pings().await? {
                AfterPings::Frame(Message::Close(_)) => {
                    reply_to_close(&mut self.socket).await?;
                    PeerEvent::ReceivedClose
                }
                AfterPings::Frame(_) => {
                    self.socket.flush().await.map_err(io::Error::other)?;
                    continue;
                }
                AfterPings::Failed(error) => PeerEvent::TransportFailure(error),
                AfterPings::Ended => PeerEvent::Ended,
                AfterPings::ObserverLeft => return Ok(()),
            };
            report(&self.events, ending);
            return Ok(());
        }
    }
}
