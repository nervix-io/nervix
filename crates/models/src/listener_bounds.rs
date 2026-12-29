//! The public listener capacity a concrete node announces.
//!
//! Layer: vocabulary.
//! - **Owns.** The resolved connection, input, deadline and keepalive claims of one node.
//! - **Depends on.** Positive quantities, durations and serialization.
//! - **Must not know.** Defaults, sockets, admission, detection or running services.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns a node's resolved listener capacity claim")
)]

use std::{
    num::{NonZeroU32, NonZeroU64},
    time::Duration,
};

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

/// Bounds shared by a node's public listeners; protocol-specific fields apply to that protocol.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct ListenerBounds {
    pub max_connections: NonZeroU32,
    pub buffer_bytes: NonZeroU64,
    pub header_bytes: NonZeroU64,
    pub max_headers: NonZeroU32,
    pub header_timeout: Duration,
    pub tls_timeout: Duration,
    pub idle_timeout: Duration,
    pub accept_retry_delay: Duration,
    pub http_keepalive: bool,
    pub http_body_bytes: NonZeroU64,
    pub http_body_copy_bytes: NonZeroU64,
    pub http_body_timeout: Duration,
    pub http_refusal_drain_timeout: Duration,
    pub websocket_write_buffer_bytes: NonZeroU64,
    pub grpc_header_bytes: NonZeroU64,
    pub grpc_concurrency: NonZeroU32,
    pub grpc_request_timeout: Duration,
    pub grpc_max_streams: NonZeroU32,
    pub grpc_stream_window_bytes: NonZeroU64,
    pub grpc_connection_window_bytes: NonZeroU64,
    pub grpc_send_buffer_bytes: NonZeroU64,
    pub grpc_max_pending_reset_streams: NonZeroU32,
    pub grpc_max_error_reset_streams: NonZeroU32,
    pub grpc_remembered_reset_streams: NonZeroU32,
    pub grpc_reset_stream_duration: Duration,
    /// Thousandths of the connection window.
    pub grpc_data_frame_budget_permille: NonZeroU32,
    pub grpc_max_empty_data_frames: NonZeroU32,
    pub grpc_keepalive_interval: Duration,
    pub grpc_keepalive_timeout: Duration,
    pub tcp_keepalive_time: Duration,
    pub tcp_keepalive_interval: Duration,
    pub tcp_keepalive_retries: NonZeroU32,
}

/// Native write allocation for a public WebSocket: its buffer, one more message and its header.
pub fn websocket_write_capacity(write_buffer: u64, message: u64) -> Option<usize> {
    /// RFC 6455 §5.2 allows two fixed bytes, eight length bytes and a four-byte masking key.
    #[cfg_attr(
        nervix_lint,
        nervix::constant(fixed, reason = "RFC 6455 section 5.2 bounds the frame header")
    )]
    const MAX_FRAME_HEADER_BYTES: u64 = 14;
    /// RFC 6455 §5.5 permits a 125-byte control payload independent of the data message bound.
    #[cfg_attr(
        nervix_lint,
        nervix::constant(fixed, reason = "RFC 6455 section 5.5 bounds control payload bytes")
    )]
    const MAX_CONTROL_BYTES: u64 = 125;
    let capacity = write_buffer
        .checked_add(message.max(MAX_CONTROL_BYTES))?
        .checked_add(MAX_FRAME_HEADER_BYTES)?;
    usize::try_from(capacity)
        .ok()
        .filter(|value| isize::try_from(*value).is_ok())
}
