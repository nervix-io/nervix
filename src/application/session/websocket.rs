//! The session over the console WebSocket.
//!
//! Layer: edges.
//!
//! - **Owns.** Carrying one session's frames over an upgraded console connection: one frame per
//!   binary message each way, the message limit, and the close that ends the connection; and what
//!   any console WebSocket's received message carries and the close a broken framing ends it with.
//! - **Depends on.** The session engine, the client wire WebSocket codec, and tungstenite.
//! - **Must not know.** How the connection was upgraded or authenticated, or what any request
//!   does.
//!
//! A text message, a message that is not a valid frame, and a message above the frame limit each
//! end the connection with the close code the codec assigns them: 1003, 1007 and 1009. A session
//! the server ends, and one the client closes, ends with a normal close.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::{borrow::Cow, future::ready};

use bytes::Bytes;
use error_stack::Report;
use futures_util::{FutureExt as _, Sink, SinkExt as _, Stream, StreamExt as _, stream};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_wire::{
    EncodedFrame, FrameRoot, ServerFrame, SessionLimits, VerifiedFrame,
    websocket::{
        AUTHENTICATION_REVOKED_CLOSE_CODE, ServerWebSocketCodec, WebSocketCodec, WebSocketData,
        WebSocketError,
    },
};
use nervix_consensus::UserAuthentication;
use nervix_primitives::sync::{CancellationToken, oneshot};
use nervix_recovery::{Discarded as _, Reported as _};
use tokio_tungstenite::tungstenite::{
    self, Message,
    error::CapacityError,
    protocol::{CloseFrame, WebSocketConfig, frame::coding::CloseCode},
};
use tracing::debug;

use super::{
    InboundFrame, SessionTransport,
    outbound::{self, SessionFrames},
};
use crate::application::{
    listener_settings::ListenerSettings, session_service::SessionServiceImpl,
};

/// The WebSocket configuration of a console session: no message or frame larger than one session
/// frame is buffered in either direction, and writes collect up to the declared write buffer.
pub(in crate::application) fn console_websocket_config(
    limits: &SessionLimits,
    settings: &ListenerSettings,
) -> WebSocketConfig {
    WebSocketConfig {
        max_message_size: Some(limits.frame_bytes()),
        max_frame_size: Some(limits.frame_bytes()),
        write_buffer_size: usize::try_from(settings.websocket_write_buffer_bytes().as_u64())
            .assured("WebSocket size-setting validation checks usize representation"),
        max_write_buffer_size: settings
            .websocket_write_capacity(limits.frame_bytes())
            .assured(
                "listener resolution refuses a write buffer the largest session frame overflows",
            ),
        // RFC 6455 section 5.1: a server closes the connection on an unmasked client frame.
        accept_unmasked_frames: false,
        ..WebSocketConfig::default()
    }
}

/// Why a console connection ends, when the client broke the framing of the call it carries.
pub(in crate::application) struct Violation {
    pub(in crate::application) code: CloseCode,
    pub(in crate::application) reason: String,
}

impl Violation {
    fn of_decoding(error: &Report<WebSocketError>) -> Self {
        Self {
            code: CloseCode::from(WebSocketError::close_code(error)),
            reason: error.current_context().to_string(),
        }
    }
}

/// What one message a console WebSocket received carries.
pub(in crate::application) enum ConsoleMessage<Inbound: FrameRoot> {
    /// A binary message holding exactly one frame of the call the connection carries.
    Frame(VerifiedFrame<Inbound>),
    /// A ping, a pong or a raw frame, which belong to the connection and carry no frame.
    Control,
    /// The client closed the connection.
    Closed,
    /// The connection failed.
    Failed,
    /// The client broke the framing, and the connection ends with this close.
    Violation(Violation),
}

impl<Inbound: FrameRoot> ConsoleMessage<Inbound> {
    /// Reads one received message with `codec`, which verifies the frames the connection carries.
    pub(in crate::application) fn read<Outbound: FrameRoot>(
        codec: &WebSocketCodec<Outbound, Inbound>,
        message: Result<Message, tungstenite::Error>,
    ) -> Self {
        let message = match message {
            Ok(message) => message,
            Err(tungstenite::Error::Capacity(CapacityError::MessageTooLong { size, max_size })) => {
                // tungstenite refuses a message above the frame limit before the codec sees it.
                return Self::Violation(Violation {
                    code: CloseCode::Size,
                    reason: format!("a message of {size} bytes exceeds the {max_size}-byte limit"),
                });
            }
            Err(error) => {
                debug!(error = %error, "a console connection failed");
                return Self::Failed;
            }
        };
        let data = match message {
            Message::Binary(payload) => WebSocketData::Binary(Bytes::from(payload)),
            Message::Text(_) => WebSocketData::Text,
            Message::Close(_) => return Self::Closed,
            Message::Ping(_) | Message::Pong(_) | Message::Frame(_) => return Self::Control,
        };
        match codec.decode(data) {
            Ok(frame) => Self::Frame(frame),
            Err(error) => Self::Violation(Violation::of_decoding(&error)),
        }
    }
}

/// The close that ends a console connection: with the code of the violation that ended it, or
/// normally.
pub(in crate::application) fn close_frame(violation: Option<Violation>) -> CloseFrame<'static> {
    match violation {
        Some(violation) => CloseFrame {
            code: violation.code,
            reason: Cow::Owned(violation.reason),
        },
        None => CloseFrame {
            code: CloseCode::Normal,
            reason: Cow::Borrowed(""),
        },
    }
}

/// Where the reader records the violation that ended the connection, so the writer closes with
/// its code.
struct ViolationReport {
    sender: Option<oneshot::Sender<Violation>>,
}

impl ViolationReport {
    fn report(&mut self, violation: Violation) {
        if let Some(sender) = self.sender.take() {
            sender
                .send(violation)
                .discarded("a writer that already stopped has no close left to send");
        }
    }

    /// The frame a received message carries, or `None` for a control message.
    fn inbound_frame(
        &mut self,
        codec: &ServerWebSocketCodec,
        message: Result<Message, tungstenite::Error>,
    ) -> Option<InboundFrame> {
        match ConsoleMessage::read(codec, message) {
            ConsoleMessage::Frame(frame) => Some(InboundFrame::Frame(frame)),
            ConsoleMessage::Control => None,
            ConsoleMessage::Closed => Some(InboundFrame::Closed),
            ConsoleMessage::Failed => Some(InboundFrame::Failed),
            ConsoleMessage::Violation(violation) => {
                self.report(violation);
                Some(InboundFrame::Failed)
            }
        }
    }
}

impl SessionServiceImpl {
    /// Serves one console session over an upgraded connection until it ends, then closes the
    /// connection.
    pub(in crate::application) async fn serve_console_session<S, E>(
        &self,
        authentication: UserAuthentication,
        opening: nervix_client_wire::SessionOpened,
        connection: S,
    ) where
        S: Stream<Item = Result<Message, tungstenite::Error>>
            + Sink<Message, Error = E>
            + Unpin
            + Send
            + 'static,
        E: std::fmt::Display + Send + 'static,
    {
        let limits = opening.limits;
        let codec = ServerWebSocketCodec::new(limits);
        let (connector, messages) = connection.split();
        let (violation_sender, violation) = oneshot::channel();
        let mut violations = ViolationReport {
            sender: Some(violation_sender),
        };
        let reader_codec = codec.clone();
        // A connection that ends without a close message ended abnormally.
        let inbound = messages
            .filter_map(move |message| ready(violations.inbound_frame(&reader_codec, message)))
            .chain(stream::once(ready(InboundFrame::Failed)));
        let inbound = Box::pin(inbound);
        let account_id = authentication.account_id();
        let user = authentication.user().clone();
        let (outbound, frames) = outbound::authenticated_channel(
            CancellationToken::new(),
            &self.inner.operational.session,
            authentication.clone(),
            limits,
        );
        let opening = opening
            .encode()
            .assured("the fixed opening holds the checked bounds and pacing scalars");
        let writer = self.inner.service_tasks.spawn(write_frames(
            connector,
            codec,
            opening,
            frames,
            violation,
            authentication,
        ));
        let write_ready = self.inner.leadership.follow_write_readiness();
        self.run_session(
            crate::application::subscription::SessionSubscriptions::for_user(account_id, user),
            SessionTransport::Console,
            limits,
            inbound,
            outbound,
            write_ready,
        )
        .await;
        writer
            .await
            .reported("wait for a console session's writer to close its connection");
    }
}

/// Writes every frame the session queues, then closes the connection: with the code of the
/// violation that ended it, or normally.
async fn write_frames<S, E>(
    mut connector: S,
    codec: ServerWebSocketCodec,
    opening: EncodedFrame<ServerFrame>,
    mut frames: SessionFrames,
    violation: oneshot::Receiver<Violation>,
    authentication: UserAuthentication,
) where
    S: Sink<Message, Error = E> + Unpin,
    E: std::fmt::Display,
{
    let mut revoked = std::pin::pin!(authentication.revoked());
    let initial = Message::Binary(Vec::from(codec.encode(opening)));
    let opened = nervix_primitives::select! {
        biased;
        _ = revoked.as_mut() => None,
        opened = send_authenticated(&mut connector, initial, &authentication) => opened,
    };
    let Some(opened) = opened else {
        return;
    };
    if let Err(error) = opened {
        debug!(error = %error, "a console connection ended before its opening");
        return;
    }
    while let Some(frame) = frames.next().await {
        nervix_primitives::task::consume_budget().await;
        let payload = Vec::from(codec.encode(frame));
        let message = Message::Binary(payload);
        let sent = if frames.delivering_revocation() {
            let Some(sent) = connector.send(message).now_or_never() else {
                return;
            };
            sent
        } else {
            let sent = nervix_primitives::select! {
                biased;
                _ = revoked.as_mut() => None,
                sent = send_authenticated(&mut connector, message, &authentication) => sent,
            };
            let Some(sent) = sent else {
                continue;
            };
            sent
        };
        if let Err(error) = sent {
            debug!(error = %error, "a console session connection stopped taking frames");
            return;
        }
    }
    if frames.delivering_revocation() {
        let close = Message::Close(Some(authentication_revoked_close()));
        connector
            .send(close)
            .now_or_never()
            .discarded("a revoked call closes even when its client cannot take a close frame");
        return;
    }
    let close = close_frame(violation.await.ok());
    if let Err(error) = connector.send(Message::Close(Some(close))).await {
        debug!(error = %error, "a console session connection closed before its close frame");
    }
}

/// Hands a frame to the transport only while its credential is current. A pending write never
/// keeps the credential's read guard between polls.
pub(super) async fn send_authenticated<S, E>(
    connector: &mut S,
    message: Message,
    authentication: &UserAuthentication,
) -> Option<Result<(), E>>
where
    S: Sink<Message, Error = E> + Unpin,
{
    let mut sending = std::pin::pin!(connector.send(message));
    std::future::poll_fn(|context| {
        match authentication.while_current(|| sending.as_mut().poll(context)) {
            Some(polled) => polled.map(Some),
            None => std::task::Poll::Ready(None),
        }
    })
    .await
}

pub(super) fn authentication_revoked_close() -> CloseFrame<'static> {
    CloseFrame {
        code: CloseCode::from(AUTHENTICATION_REVOKED_CLOSE_CODE),
        reason: Cow::Borrowed("authentication has ended. Sign in again."),
    }
}
