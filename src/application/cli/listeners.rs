//! Command-line inputs for the node's listener bounds.
//!
//! Layer: edges.
//! - **Owns.** Parsing and rendering listener options.
//! - **Depends on.** Listener setting declarations and CLI quantities.
//! - **Must not know.** Sockets, requests or admission.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns listener command-line options")
)]

use error_stack::Report;
use nervix_models::SettingDefinition;

use super::settings::CommandLine;
use crate::application::{
    cli_values::{HumanBytes, HumanDuration},
    listener_settings::*,
};

#[derive(clap::Args, Debug, Clone, Default, PartialEq)]
#[command(next_help_heading = "Listeners")]
pub struct ListenerArgs {
    #[arg(value_name = super::value_kind::COUNT, id = MaxConnections::NAME, long = MaxConnections::NAME, env = "NERVIX_PUBLIC_LISTENER_MAX_CONNECTIONS", help = super::settings::capability_help::<MaxConnections>("Connections each endpoint, web console, observability and native gRPC listener admits. Upgraded WebSockets and TLS handshakes count", <MaxConnections as SettingDefinition>::default_value(&())))]
    pub max_connections: Option<u32>,
    #[arg(value_name = super::value_kind::BYTES, id = HeaderBytes::NAME, long = HeaderBytes::NAME, env = "NERVIX_PUBLIC_LISTENER_HTTP1_MAX_HEADER_BYTES", help = super::settings::capability_help::<HeaderBytes>("Largest HTTP/1 request head or chunked trailer section on the endpoint, web console and observability listeners", HumanBytes(<HeaderBytes as SettingDefinition>::default_value(&()))))]
    pub header_bytes: Option<HumanBytes>,
    #[arg(value_name = super::value_kind::COUNT, id = MaxHeaders::NAME, long = MaxHeaders::NAME, env = "NERVIX_PUBLIC_LISTENER_HTTP1_MAX_HEADERS", help = super::settings::derived_capability_help::<MaxHeaders>("Headers in one HTTP/1 request head or chunked trailer section on the endpoint, web console and observability listeners, including WebSocket upgrades"))]
    pub max_headers: Option<u32>,
    #[arg(value_name = super::value_kind::BYTES, id = BufferBytes::NAME, long = BufferBytes::NAME, env = "NERVIX_PUBLIC_LISTENER_HTTP1_BUFFER_BYTES", help = super::settings::capability_help::<BufferBytes>("HTTP/1 read buffer for the endpoint, web console and observability listeners, at least 8 KiB. Also bounds scratch reads on endpoint connections and during refusal drain", HumanBytes(<BufferBytes as SettingDefinition>::default_value(&()))))]
    pub buffer_bytes: Option<HumanBytes>,
    #[arg(value_name = super::value_kind::DURATION, id = HeaderTimeout::NAME, long = HeaderTimeout::NAME, env = "NERVIX_PUBLIC_LISTENER_HTTP1_REQUEST_HEAD_TIMEOUT", help = super::settings::capability_help::<HeaderTimeout>("Time to read a complete HTTP/1 request head on the endpoint, web console and observability listeners", HumanDuration(<HeaderTimeout as SettingDefinition>::default_value(&()))))]
    pub header_timeout: Option<HumanDuration>,
    #[arg(value_name = super::value_kind::DURATION, id = TlsTimeout::NAME, long = TlsTimeout::NAME, env = "NERVIX_PUBLIC_LISTENER_TLS_HANDSHAKE_TIMEOUT", help = super::settings::capability_help::<TlsTimeout>("Time to finish TLS handshakes for HTTPS endpoints, the HTTPS web console and native gRPC", HumanDuration(<TlsTimeout as SettingDefinition>::default_value(&()))))]
    pub tls_timeout: Option<HumanDuration>,
    #[arg(value_name = super::value_kind::DURATION, id = IdleTimeout::NAME, long = IdleTimeout::NAME, env = "NERVIX_PUBLIC_LISTENER_IO_IDLE_TIMEOUT", help = super::settings::capability_help::<IdleTimeout>("Time without read or write progress on endpoint, web console, observability and native gRPC connections, including upgraded WebSockets. An endpoint request awaiting its answer keeps the connection open", HumanDuration(<IdleTimeout as SettingDefinition>::default_value(&()))))]
    pub idle_timeout: Option<HumanDuration>,
    #[arg(value_name = super::value_kind::DURATION, id = AcceptRetryDelay::NAME, long = AcceptRetryDelay::NAME, env = "NERVIX_LISTENER_ACCEPT_RETRY_DELAY", help = super::settings::capability_help::<AcceptRetryDelay>("Pause after a node-local accept failure on public and interconnect listeners and ZeroMQ listening sockets", HumanDuration(<AcceptRetryDelay as SettingDefinition>::default_value(&()))))]
    pub accept_retry_delay: Option<HumanDuration>,
    #[arg(value_name = super::value_kind::BOOL, id = HttpKeepalive::NAME, long = HttpKeepalive::NAME, env = "NERVIX_PUBLIC_LISTENER_HTTP1_KEEPALIVE", help = super::settings::capability_help::<HttpKeepalive>("Whether the endpoint, web console and observability listeners reuse HTTP/1 connections", <HttpKeepalive as SettingDefinition>::default_value(&())))]
    pub http_keepalive: Option<bool>,
    #[arg(value_name = super::value_kind::BYTES, id = HttpBodyBytes::NAME, long = HttpBodyBytes::NAME, env = "NERVIX_ENDPOINT_HTTP_MAX_REQUEST_BODY_BYTES", help = super::settings::capability_help::<HttpBodyBytes>("Largest complete HTTP endpoint payload, including chunked input", HumanBytes(<HttpBodyBytes as SettingDefinition>::default_value(&()))))]
    pub http_body_bytes: Option<HumanBytes>,
    #[arg(value_name = super::value_kind::DURATION, id = HttpBodyTimeout::NAME, long = HttpBodyTimeout::NAME, env = "NERVIX_ENDPOINT_HTTP_REQUEST_BODY_TIMEOUT", help = super::settings::capability_help::<HttpBodyTimeout>("Time to read a complete HTTP endpoint body, including moving it to a larger buffer", HumanDuration(<HttpBodyTimeout as SettingDefinition>::default_value(&()))))]
    pub http_body_timeout: Option<HumanDuration>,
    #[arg(value_name = super::value_kind::DURATION, id = HttpRefusalDrainTimeout::NAME, long = HttpRefusalDrainTimeout::NAME, env = "NERVIX_PUBLIC_LISTENER_HTTP1_REFUSAL_DRAIN_TIMEOUT", help = super::settings::capability_help::<HttpRefusalDrainTimeout>("Time to discard remaining bytes after an HTTP endpoint refuses a body or a cleartext endpoint, web console or observability listener refuses a connection at capacity", HumanDuration(<HttpRefusalDrainTimeout as SettingDefinition>::default_value(&()))))]
    pub http_refusal_drain_timeout: Option<HumanDuration>,
    #[arg(value_name = super::value_kind::BYTES, id = HttpBodyCopyBytes::NAME, long = HttpBodyCopyBytes::NAME, env = "NERVIX_ENDPOINT_HTTP_REQUEST_BODY_COPY_UNIT_BYTES", help = super::settings::capability_help::<HttpBodyCopyBytes>("HTTP endpoint body bytes copied at a time when growing the body buffer, at most 64 KiB", HumanBytes(<HttpBodyCopyBytes as SettingDefinition>::default_value(&()))))]
    pub http_body_copy_bytes: Option<HumanBytes>,
    #[arg(value_name = super::value_kind::BYTES, id = WebsocketMessageBytes::NAME, long = WebsocketMessageBytes::NAME, env = "NERVIX_ENDPOINT_WEBSOCKET_MAX_MESSAGE_BYTES", help = super::settings::capability_help::<WebsocketMessageBytes>("Largest ingest endpoint WebSocket message", HumanBytes(<WebsocketMessageBytes as SettingDefinition>::default_value(&()))))]
    pub websocket_message_bytes: Option<HumanBytes>,
    #[arg(value_name = super::value_kind::BYTES, id = WebsocketFrameBytes::NAME, long = WebsocketFrameBytes::NAME, env = "NERVIX_ENDPOINT_WEBSOCKET_MAX_FRAME_BYTES", help = super::settings::capability_help::<WebsocketFrameBytes>("Largest ingest endpoint WebSocket frame", HumanBytes(<WebsocketFrameBytes as SettingDefinition>::default_value(&()))))]
    pub websocket_frame_bytes: Option<HumanBytes>,
    #[arg(value_name = super::value_kind::BYTES, id = WebsocketWriteBufferBytes::NAME, long = WebsocketWriteBufferBytes::NAME, env = "NERVIX_PUBLIC_LISTENER_WEBSOCKET_WRITE_BUFFER_BYTES", help = super::settings::capability_help::<WebsocketWriteBufferBytes>("Outgoing bytes a graph endpoint or web console WebSocket collects before writing", HumanBytes(<WebsocketWriteBufferBytes as SettingDefinition>::default_value(&()))))]
    pub websocket_write_buffer_bytes: Option<HumanBytes>,
    #[arg(value_name = super::value_kind::COUNT, id = GrpcConcurrency::NAME, long = GrpcConcurrency::NAME, env = "NERVIX_CLIENT_SESSION_GRPC_SERVER_MAX_HANDLERS_PER_CONNECTION", help = super::settings::capability_help::<GrpcConcurrency>("Concurrent request handlers per gRPC connection", <GrpcConcurrency as SettingDefinition>::default_value(&())))]
    pub grpc_concurrency: Option<u32>,
    #[arg(value_name = super::value_kind::BYTES, id = GrpcHeaderBytes::NAME, long = GrpcHeaderBytes::NAME, env = "NERVIX_CLIENT_SESSION_GRPC_SERVER_MAX_HEADER_LIST_BYTES", help = super::settings::capability_help::<GrpcHeaderBytes>("Largest HTTP/2 header list", HumanBytes(<GrpcHeaderBytes as SettingDefinition>::default_value(&()))))]
    pub grpc_header_bytes: Option<HumanBytes>,
    #[arg(value_name = super::value_kind::DURATION, id = GrpcRequestTimeout::NAME, long = GrpcRequestTimeout::NAME, env = "NERVIX_CLIENT_SESSION_GRPC_SERVER_REQUEST_HANDLER_TIMEOUT", help = super::settings::capability_help::<GrpcRequestTimeout>("gRPC handler response deadline; an established streaming response keeps its lifetime", HumanDuration(<GrpcRequestTimeout as SettingDefinition>::default_value(&()))))]
    pub grpc_request_timeout: Option<HumanDuration>,
    #[arg(value_name = super::value_kind::COUNT, id = GrpcMaxStreams::NAME, long = GrpcMaxStreams::NAME, env = "NERVIX_CLIENT_SESSION_GRPC_SERVER_MAX_STREAMS_PER_CONNECTION", help = super::settings::capability_help::<GrpcMaxStreams>("HTTP/2 streams per gRPC connection", <GrpcMaxStreams as SettingDefinition>::default_value(&())))]
    pub grpc_max_streams: Option<u32>,
    #[arg(value_name = super::value_kind::BYTES, id = GrpcStreamWindowBytes::NAME, long = GrpcStreamWindowBytes::NAME, env = "NERVIX_CLIENT_SESSION_GRPC_SERVER_STREAM_RECEIVE_WINDOW_BYTES", help = super::settings::capability_help::<GrpcStreamWindowBytes>("HTTP/2 receive window of one gRPC stream", HumanBytes(<GrpcStreamWindowBytes as SettingDefinition>::default_value(&()))))]
    pub grpc_stream_window_bytes: Option<HumanBytes>,
    #[arg(value_name = super::value_kind::BYTES, id = GrpcConnectionWindowBytes::NAME, long = GrpcConnectionWindowBytes::NAME, env = "NERVIX_CLIENT_SESSION_GRPC_SERVER_CONNECTION_RECEIVE_WINDOW_BYTES", help = super::settings::capability_help::<GrpcConnectionWindowBytes>("HTTP/2 receive window of one gRPC connection; at least 65535 bytes", HumanBytes(<GrpcConnectionWindowBytes as SettingDefinition>::default_value(&()))))]
    pub grpc_connection_window_bytes: Option<HumanBytes>,
    #[arg(value_name = super::value_kind::BYTES, id = GrpcSendBufferBytes::NAME, long = GrpcSendBufferBytes::NAME, env = "NERVIX_CLIENT_SESSION_GRPC_SERVER_STREAM_SEND_BUFFER_BYTES", help = super::settings::capability_help::<GrpcSendBufferBytes>("Response bytes one gRPC stream queues before it waits", HumanBytes(<GrpcSendBufferBytes as SettingDefinition>::default_value(&()))))]
    pub grpc_send_buffer_bytes: Option<HumanBytes>,
    #[arg(value_name = super::value_kind::COUNT, id = GrpcMaxPendingResetStreams::NAME, long = GrpcMaxPendingResetStreams::NAME, env = "NERVIX_CLIENT_SESSION_GRPC_SERVER_MAX_PENDING_RESET_STREAMS", help = super::settings::capability_help::<GrpcMaxPendingResetStreams>("Client-reset gRPC streams that may wait unaccepted before the connection ends", <GrpcMaxPendingResetStreams as SettingDefinition>::default_value(&())))]
    pub grpc_max_pending_reset_streams: Option<u32>,
    #[arg(value_name = super::value_kind::COUNT, id = GrpcMaxErrorResetStreams::NAME, long = GrpcMaxErrorResetStreams::NAME, env = "NERVIX_CLIENT_SESSION_GRPC_SERVER_MAX_ERROR_RESET_STREAMS", help = super::settings::capability_help::<GrpcMaxErrorResetStreams>("gRPC streams reset for a client's protocol errors before the connection ends", <GrpcMaxErrorResetStreams as SettingDefinition>::default_value(&())))]
    pub grpc_max_error_reset_streams: Option<u32>,
    #[arg(value_name = super::value_kind::COUNT, id = GrpcRememberedResetStreams::NAME, long = GrpcRememberedResetStreams::NAME, env = "NERVIX_CLIENT_SESSION_GRPC_SERVER_REMEMBERED_RESET_STREAMS", help = super::settings::capability_help::<GrpcRememberedResetStreams>("gRPC streams the listener reset that it remembers at once, ignoring frames a client sent before it learned of the reset", <GrpcRememberedResetStreams as SettingDefinition>::default_value(&())))]
    pub grpc_remembered_reset_streams: Option<u32>,
    #[arg(value_name = super::value_kind::DURATION, id = GrpcResetStreamDuration::NAME, long = GrpcResetStreamDuration::NAME, env = "NERVIX_CLIENT_SESSION_GRPC_SERVER_RESET_STREAM_DURATION", help = super::settings::capability_help::<GrpcResetStreamDuration>("How long the listener remembers each gRPC stream it reset", HumanDuration(<GrpcResetStreamDuration as SettingDefinition>::default_value(&()))))]
    pub grpc_reset_stream_duration: Option<HumanDuration>,
    #[arg(value_name = super::value_kind::PERMILLE, id = GrpcDataFrameBudgetPermille::NAME, long = GrpcDataFrameBudgetPermille::NAME, env = "NERVIX_CLIENT_SESSION_GRPC_SERVER_DATA_FRAME_BUDGET_PERMILLE", help = super::settings::capability_help::<GrpcDataFrameBudgetPermille>("Framing overhead of small unread DATA frames one gRPC connection may hold, in thousandths of its connection window, before the connection ends", <GrpcDataFrameBudgetPermille as SettingDefinition>::default_value(&())))]
    pub grpc_data_frame_budget_permille: Option<u32>,
    #[arg(value_name = super::value_kind::COUNT, id = GrpcMaxEmptyDataFrames::NAME, long = GrpcMaxEmptyDataFrames::NAME, env = "NERVIX_CLIENT_SESSION_GRPC_SERVER_MAX_EMPTY_DATA_FRAMES", help = super::settings::capability_help::<GrpcMaxEmptyDataFrames>("Empty DATA frames without END_STREAM beyond each stream's allowance one gRPC connection may receive before it ends", <GrpcMaxEmptyDataFrames as SettingDefinition>::default_value(&())))]
    pub grpc_max_empty_data_frames: Option<u32>,
    #[arg(value_name = super::value_kind::DURATION, id = GrpcKeepaliveInterval::NAME, long = GrpcKeepaliveInterval::NAME, env = "NERVIX_CLIENT_SESSION_GRPC_SERVER_KEEPALIVE_PING_INTERVAL", help = super::settings::capability_help::<GrpcKeepaliveInterval>("HTTP/2 server ping interval", HumanDuration(<GrpcKeepaliveInterval as SettingDefinition>::default_value(&()))))]
    pub grpc_keepalive_interval: Option<HumanDuration>,
    #[arg(value_name = super::value_kind::DURATION, id = GrpcKeepaliveTimeout::NAME, long = GrpcKeepaliveTimeout::NAME, env = "NERVIX_CLIENT_SESSION_GRPC_SERVER_KEEPALIVE_PING_TIMEOUT", help = super::settings::capability_help::<GrpcKeepaliveTimeout>("HTTP/2 ping acknowledgement budget", HumanDuration(<GrpcKeepaliveTimeout as SettingDefinition>::default_value(&()))))]
    pub grpc_keepalive_timeout: Option<HumanDuration>,
    #[arg(value_name = super::value_kind::DURATION, id = TcpKeepaliveTime::NAME, long = TcpKeepaliveTime::NAME, env = "NERVIX_PUBLIC_LISTENER_TCP_KEEPALIVE_IDLE_TIME", help = super::settings::capability_help::<TcpKeepaliveTime>("Idle time before TCP keepalive starts on endpoint, web console, observability and native gRPC connections", HumanDuration(<TcpKeepaliveTime as SettingDefinition>::default_value(&()))))]
    pub tcp_keepalive_time: Option<HumanDuration>,
    #[arg(value_name = super::value_kind::DURATION, id = TcpKeepaliveInterval::NAME, long = TcpKeepaliveInterval::NAME, env = "NERVIX_PUBLIC_LISTENER_TCP_KEEPALIVE_PROBE_INTERVAL", help = super::settings::capability_help::<TcpKeepaliveInterval>("Time between TCP keepalive probes on endpoint, web console, observability and native gRPC connections", HumanDuration(<TcpKeepaliveInterval as SettingDefinition>::default_value(&()))))]
    pub tcp_keepalive_interval: Option<HumanDuration>,
    #[arg(value_name = super::value_kind::COUNT, id = TcpKeepaliveRetries::NAME, long = TcpKeepaliveRetries::NAME, env = "NERVIX_PUBLIC_LISTENER_TCP_KEEPALIVE_PROBE_COUNT", help = super::settings::capability_help::<TcpKeepaliveRetries>("Unanswered TCP keepalive probes allowed on endpoint, web console, observability and native gRPC connections", <TcpKeepaliveRetries as SettingDefinition>::default_value(&())))]
    pub tcp_keepalive_retries: Option<u32>,
}
impl ListenerArgs {
    pub(super) fn settings(&self) -> Result<ListenerSettings, Report<ListenerSettingsError>> {
        ListenerSettings::resolve(ListenerOverrides {
            max_connections: self.max_connections,
            header_bytes: self.header_bytes.map(|v| v.0),
            max_headers: self.max_headers,
            buffer_bytes: self.buffer_bytes.map(|v| v.0),
            header_timeout: self.header_timeout.map(|v| v.0),
            tls_timeout: self.tls_timeout.map(|v| v.0),
            idle_timeout: self.idle_timeout.map(|v| v.0),
            accept_retry_delay: self.accept_retry_delay.map(|v| v.0),
            http_keepalive: self.http_keepalive,
            http_body_bytes: self.http_body_bytes.map(|v| v.0),
            http_body_copy_bytes: self.http_body_copy_bytes.map(|v| v.0),
            http_body_timeout: self.http_body_timeout.map(|v| v.0),
            http_refusal_drain_timeout: self.http_refusal_drain_timeout.map(|v| v.0),
            websocket_message_bytes: self.websocket_message_bytes.map(|v| v.0),
            websocket_frame_bytes: self.websocket_frame_bytes.map(|v| v.0),
            websocket_write_buffer_bytes: self.websocket_write_buffer_bytes.map(|v| v.0),
            grpc_header_bytes: self.grpc_header_bytes.map(|v| v.0),
            grpc_concurrency: self.grpc_concurrency,
            grpc_request_timeout: self.grpc_request_timeout.map(|v| v.0),
            grpc_max_streams: self.grpc_max_streams,
            grpc_stream_window_bytes: self.grpc_stream_window_bytes.map(|v| v.0),
            grpc_connection_window_bytes: self.grpc_connection_window_bytes.map(|v| v.0),
            grpc_send_buffer_bytes: self.grpc_send_buffer_bytes.map(|v| v.0),
            grpc_max_pending_reset_streams: self.grpc_max_pending_reset_streams,
            grpc_max_error_reset_streams: self.grpc_max_error_reset_streams,
            grpc_remembered_reset_streams: self.grpc_remembered_reset_streams,
            grpc_reset_stream_duration: self.grpc_reset_stream_duration.map(|v| v.0),
            grpc_data_frame_budget_permille: self.grpc_data_frame_budget_permille,
            grpc_max_empty_data_frames: self.grpc_max_empty_data_frames,
            grpc_keepalive_interval: self.grpc_keepalive_interval.map(|v| v.0),
            grpc_keepalive_timeout: self.grpc_keepalive_timeout.map(|v| v.0),
            tcp_keepalive_time: self.tcp_keepalive_time.map(|v| v.0),
            tcp_keepalive_interval: self.tcp_keepalive_interval.map(|v| v.0),
            tcp_keepalive_retries: self.tcp_keepalive_retries,
        })
    }
    pub(super) fn from_settings(settings: &ListenerSettings) -> Self {
        Self {
            max_connections: Some(settings.max_connections()),
            header_bytes: Some(HumanBytes(settings.header_bytes())),
            max_headers: Some(settings.max_headers()),
            buffer_bytes: Some(HumanBytes(settings.buffer_bytes())),
            header_timeout: Some(HumanDuration(settings.header_timeout())),
            tls_timeout: Some(HumanDuration(settings.tls_timeout())),
            idle_timeout: Some(HumanDuration(settings.idle_timeout())),
            accept_retry_delay: Some(HumanDuration(settings.accept_retry_delay())),
            http_keepalive: Some(settings.http_keepalive()),
            http_body_bytes: Some(HumanBytes(settings.http_body_bytes())),
            http_body_copy_bytes: Some(HumanBytes(settings.http_body_copy_bytes())),
            http_body_timeout: Some(HumanDuration(settings.http_body_timeout())),
            http_refusal_drain_timeout: Some(HumanDuration(settings.http_refusal_drain_timeout())),
            websocket_message_bytes: Some(HumanBytes(settings.websocket_message_bytes())),
            websocket_frame_bytes: Some(HumanBytes(settings.websocket_frame_bytes())),
            websocket_write_buffer_bytes: Some(HumanBytes(settings.websocket_write_buffer_bytes())),
            grpc_header_bytes: Some(HumanBytes(settings.grpc_header_bytes())),
            grpc_concurrency: Some(settings.grpc_concurrency()),
            grpc_request_timeout: Some(HumanDuration(settings.grpc_request_timeout())),
            grpc_max_streams: Some(settings.grpc_max_streams()),
            grpc_stream_window_bytes: Some(HumanBytes(settings.grpc_stream_window_bytes())),
            grpc_connection_window_bytes: Some(HumanBytes(settings.grpc_connection_window_bytes())),
            grpc_send_buffer_bytes: Some(HumanBytes(settings.grpc_send_buffer_bytes())),
            grpc_max_pending_reset_streams: Some(settings.grpc_max_pending_reset_streams()),
            grpc_max_error_reset_streams: Some(settings.grpc_max_error_reset_streams()),
            grpc_remembered_reset_streams: Some(settings.grpc_remembered_reset_streams()),
            grpc_reset_stream_duration: Some(HumanDuration(settings.grpc_reset_stream_duration())),
            grpc_data_frame_budget_permille: Some(settings.grpc_data_frame_budget_permille()),
            grpc_max_empty_data_frames: Some(settings.grpc_max_empty_data_frames()),
            grpc_keepalive_interval: Some(HumanDuration(settings.grpc_keepalive_interval())),
            grpc_keepalive_timeout: Some(HumanDuration(settings.grpc_keepalive_timeout())),
            tcp_keepalive_time: Some(HumanDuration(settings.tcp_keepalive_time())),
            tcp_keepalive_interval: Some(HumanDuration(settings.tcp_keepalive_interval())),
            tcp_keepalive_retries: Some(settings.tcp_keepalive_retries()),
        }
    }
    pub(super) fn render(&self, command_line: &mut CommandLine) {
        command_line.optional(MaxConnections::NAME, self.max_connections);
        command_line.optional(HeaderBytes::NAME, self.header_bytes);
        command_line.optional(MaxHeaders::NAME, self.max_headers);
        command_line.optional(BufferBytes::NAME, self.buffer_bytes);
        command_line.optional(HeaderTimeout::NAME, self.header_timeout);
        command_line.optional(TlsTimeout::NAME, self.tls_timeout);
        command_line.optional(IdleTimeout::NAME, self.idle_timeout);
        command_line.optional(AcceptRetryDelay::NAME, self.accept_retry_delay);
        command_line.optional(HttpKeepalive::NAME, self.http_keepalive);
        command_line.optional(HttpBodyBytes::NAME, self.http_body_bytes);
        command_line.optional(HttpBodyCopyBytes::NAME, self.http_body_copy_bytes);
        command_line.optional(HttpBodyTimeout::NAME, self.http_body_timeout);
        command_line.optional(
            HttpRefusalDrainTimeout::NAME,
            self.http_refusal_drain_timeout,
        );
        command_line.optional(WebsocketMessageBytes::NAME, self.websocket_message_bytes);
        command_line.optional(WebsocketFrameBytes::NAME, self.websocket_frame_bytes);
        command_line.optional(
            WebsocketWriteBufferBytes::NAME,
            self.websocket_write_buffer_bytes,
        );
        command_line.optional(GrpcHeaderBytes::NAME, self.grpc_header_bytes);
        command_line.optional(GrpcConcurrency::NAME, self.grpc_concurrency);
        command_line.optional(GrpcRequestTimeout::NAME, self.grpc_request_timeout);
        command_line.optional(GrpcMaxStreams::NAME, self.grpc_max_streams);
        command_line.optional(GrpcStreamWindowBytes::NAME, self.grpc_stream_window_bytes);
        command_line.optional(
            GrpcConnectionWindowBytes::NAME,
            self.grpc_connection_window_bytes,
        );
        command_line.optional(GrpcSendBufferBytes::NAME, self.grpc_send_buffer_bytes);
        command_line.optional(
            GrpcMaxPendingResetStreams::NAME,
            self.grpc_max_pending_reset_streams,
        );
        command_line.optional(
            GrpcMaxErrorResetStreams::NAME,
            self.grpc_max_error_reset_streams,
        );
        command_line.optional(
            GrpcRememberedResetStreams::NAME,
            self.grpc_remembered_reset_streams,
        );
        command_line.optional(
            GrpcResetStreamDuration::NAME,
            self.grpc_reset_stream_duration,
        );
        command_line.optional(
            GrpcDataFrameBudgetPermille::NAME,
            self.grpc_data_frame_budget_permille,
        );
        command_line.optional(
            GrpcMaxEmptyDataFrames::NAME,
            self.grpc_max_empty_data_frames,
        );
        command_line.optional(GrpcKeepaliveInterval::NAME, self.grpc_keepalive_interval);
        command_line.optional(GrpcKeepaliveTimeout::NAME, self.grpc_keepalive_timeout);
        command_line.optional(TcpKeepaliveTime::NAME, self.tcp_keepalive_time);
        command_line.optional(TcpKeepaliveInterval::NAME, self.tcp_keepalive_interval);
        command_line.optional(TcpKeepaliveRetries::NAME, self.tcp_keepalive_retries);
    }
}
