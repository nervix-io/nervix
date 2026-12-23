//! The host service for data accepted during one WebSocket handshake.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The accepted data frame and the handle that delivers it through the session host.
//! - **Depends on.** The vocabulary's frame kind and the caller's session I/O and error types.
//! - **Must not know.** WebSocket drivers, handshake steps, route selection or graph intake policy.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the accepted-data boundary for signaling sessions"
    )
)]

use std::future::Future;

use nervix_models::WebsocketsFrameType;

/// One accepted data frame. Text owns UTF-8 text by construction; binary retains arbitrary bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WebsocketDataFrame {
    Text(String),
    Binary(Vec<u8>),
}

impl WebsocketDataFrame {
    pub fn payload(&self) -> &[u8] {
        match self {
            Self::Text(text) => text.as_bytes(),
            Self::Binary(bytes) => bytes,
        }
    }

    pub fn frame_type(&self) -> WebsocketsFrameType {
        match self {
            Self::Text(_) => WebsocketsFrameType::Text,
            Self::Binary(_) => WebsocketsFrameType::Binary,
        }
    }
}

/// Receives data accepted by the signaling engine and writes any reply it owes on the same
/// socket. The session awaits delivery before it handles the next frame.
#[cfg_attr(
    nervix_lint,
    nervix::context(recurring, reason = "the host accepts each admitted signaling frame")
)]
pub trait WebsocketSignalingDelivery<Socket, Failure> {
    fn deliver_data(
        &self,
        frame: WebsocketDataFrame,
        socket: &mut Socket,
    ) -> impl Future<Output = error_stack::Result<(), Failure>> + Send;
}

/// Borrows the data delivery service for the exact session the host is negotiating.
#[cfg_attr(
    nervix_lint,
    nervix::value(host_handle, reason = "the handle for one WebSocket signaling session")
)]
pub struct WebsocketSignalingHost<'a, Delivery> {
    delivery: &'a Delivery,
}

impl<'a, Delivery> WebsocketSignalingHost<'a, Delivery> {
    pub fn new(delivery: &'a Delivery) -> Self {
        Self { delivery }
    }

    /// Delivers one accepted frame, keeping the socket available for a reply and peer closure.
    #[cfg_attr(
        nervix_lint,
        nervix::host_service(signaling, reason = "delivers data accepted during signaling")
    )]
    pub fn deliver_data<Socket, Failure>(
        &self,
        frame: WebsocketDataFrame,
        socket: &mut Socket,
    ) -> impl Future<Output = error_stack::Result<(), Failure>> + Send
    where
        Delivery: WebsocketSignalingDelivery<Socket, Failure>,
    {
        self.delivery.deliver_data(frame, socket)
    }
}
