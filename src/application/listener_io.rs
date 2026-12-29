//! I/O lifetimes and HTTP protocol timers at a listening boundary.
//!
//! Layer: edges.
//! - **Owns.** Idle expiry, the answers a connection's node owes its client, admission leases,
//!   Hyper timers, every limit the HTTP/1 and gRPC protocol builders set, and completed-refusal
//!   transport teardown.
//! - **Depends on.** Selected timers, permits and watch channels, Tokio I/O traits and protocol
//!   timer traits.
//! - **Must not know.** Routes, graphs or request execution.

#![cfg_attr(nervix_lint, nervix::layer(edge, reason = "owns timed listener I/O"))]

use std::{
    io,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_primitives::{
    sync::{OwnedSemaphorePermit, watch},
    time::{Instant, Sleep, sleep, sleep_until, timeout},
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tonic::transport::server::Connected;

use super::{listener_capacity::ConnectionExpiry, listener_settings::ListenerSettings};

/// The transport Hyper has finished and half-closed after an HTTP refusal.
pub(super) struct RefusedTransport<IO> {
    io: IO,
    settings: ListenerSettings,
}
impl<IO: AsyncRead + Unpin> RefusedTransport<IO> {
    pub(super) fn new(io: IO, settings: ListenerSettings) -> Self {
        Self { io, settings }
    }
    /// Discard opaque residual transport bytes (RFC 9112 §9.6), without parsing another message.
    /// The caller owns cancellation; this phase also ends at peer closure or its declared grace.
    pub(super) async fn finish(self) {
        use nervix_recovery::Reported as _;

        let capacity = usize::try_from(self.settings.buffer_bytes().as_u64())
            .assured("the listener read-buffer setting checks native representation");
        let mut reader = tokio::io::BufReader::with_capacity(capacity, self.io);
        let mut discarded = tokio::io::sink();
        let drain = tokio::io::copy_buf(&mut reader, &mut discarded);
        match nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            timeout(self.settings.http_refusal_drain_timeout(), drain)
        )
        .await
        {
            Ok(result) => result
                .map_err(error_stack::Report::new)
                .reported("finishing an already refused HTTP transport"),
            Err(error) => {
                tracing::debug!(%error, "HTTP refusal transport drain reached its declared deadline");
            }
        }
    }
}

/// The answers the node owes the client of one connection.
///
/// The idle deadline ends a connection whose client stopped talking. A client whose request or
/// WebSocket frame the node is still answering is waiting on the node instead, so while an answer is
/// owed the connection is not idle: its idle deadline holds, and it starts again once the answer is
/// ready. The answer's own bounds end that wait, such as an endpoint's `ACK TIMEOUT`, the client
/// leaving, which Hyper's read for the client's end still notices, or the node's shutdown.
#[derive(Clone)]
pub(in crate::application) struct OwedAnswers(watch::Sender<usize>);
impl OwedAnswers {
    #[cfg(all(test, not(any(feature = "loom", feature = "deloxide"))))]
    pub(super) fn for_test() -> Self {
        Self(watch::channel(0).0)
    }

    /// Runs `answer`, the node's work on one answer, to its end, and owes the client that answer
    /// while the client has to wait for it. An answer that is ready at once keeps no one waiting.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "polls the answer its caller prepared for one request or \
                                   frame; the effects of that work belong to the caller")
    )]
    pub(in crate::application) async fn owe_until_ready<T>(
        &self,
        mut answer: Pin<&mut impl Future<Output = T>>,
    ) -> T {
        let mut owed = None;
        std::future::poll_fn(|cx| {
            let polled = answer.as_mut().poll(cx);
            if polled.is_pending() && owed.is_none() {
                owed = Some(self.owe());
            }
            polled
        })
        .await
    }
    /// Owe the client one answer until the returned answer drops.
    pub(super) fn owe(&self) -> OwedAnswer {
        self.0.send_modify(|owed| {
            *owed = owed.checked_add(1).assured(
                "a connection owes one answer for each request or frame it is answering, and both \
                 HTTP/1 and an endpoint's WebSocket session answer one at a time",
            );
        });
        OwedAnswer(self.0.clone())
    }
}

/// One answer the node owes on its connection, which is no longer owed once this drops.
pub(super) struct OwedAnswer(watch::Sender<usize>);
impl Drop for OwedAnswer {
    fn drop(&mut self) {
        self.0.send_modify(|owed| {
            *owed = owed
                .checked_sub(1)
                .assured("an owed answer was counted when it was created");
        });
    }
}

/// What a connection's I/O last saw of the answers its node owes.
struct AnswerWatch {
    /// Handed out to the connection's requests; kept here so the channel stays open as long as
    /// the connection reads it.
    sender: OwedAnswers,
    seen: watch::Receiver<usize>,
    /// Whether the node owed an answer when the I/O last looked.
    owed: bool,
}
impl AnswerWatch {
    fn new() -> Self {
        let (sender, seen) = watch::channel(0);
        Self {
            sender: OwedAnswers(sender),
            seen,
            owed: false,
        }
    }
    /// Whether an answer was owed or became ready since the I/O last looked. An answer that was
    /// owed and became ready between two polls changes it too, though no poll saw it owed.
    fn changed(&mut self) -> bool {
        let changed = self
            .seen
            .has_changed()
            .assured("the watch keeps a sender of its own, so its channel stays open");
        if changed {
            self.owed = *self.seen.borrow_and_update() > 0;
        }
        changed
    }
}

/// Admission follows the actual I/O, including when HTTP transfers it to a WebSocket.
pub(in crate::application) struct ListenerIo<IO> {
    io: IO,
    _lease: OwnedSemaphorePermit,
    idle: IdleDeadline,
    timeout: Duration,
    /// The answers the node owes on the connection, once a server that answers requests asked
    /// for them.
    answers: Option<AnswerWatch>,
}
enum IdleDeadline {
    Armed(Pin<Box<Sleep>>),
    Unrepresentable,
}
impl<IO> ListenerIo<IO> {
    pub(super) fn new(io: IO, lease: OwnedSemaphorePermit, timeout: Duration) -> Self {
        let idle = match Instant::now().checked_add(timeout) {
            Some(deadline) => IdleDeadline::Armed(Box::pin(nervix_primitives::declare_timer!(
                silence,
                "Idle deadline of a client connection, re-armed on I/O",
                sleep_until(deadline)
            ))),
            None => IdleDeadline::Unrepresentable,
        };
        Self {
            io,
            _lease: lease,
            idle,
            timeout,
            answers: None,
        }
    }
    /// The answers the node owes the connection's client, which its requests' handlers mark while
    /// they prepare an answer.
    pub(in crate::application) fn owed_answers(&mut self) -> OwedAnswers {
        let answers = self.answers.get_or_insert_with(AnswerWatch::new);
        answers.sender.clone()
    }
    fn failure(&mut self, cx: &mut Context<'_>) -> Option<ConnectionExpiry> {
        let mut owed = false;
        let mut waited_on_node = false;
        if let Some(answers) = &mut self.answers {
            waited_on_node = answers.changed();
            owed = answers.owed;
        }
        if waited_on_node {
            // The client waited on the node for an answer since the last poll, so its idle time
            // starts now.
            self.progress();
        }
        if owed {
            return None;
        }
        match &mut self.idle {
            IdleDeadline::Unrepresentable => Some(ConnectionExpiry::Unrepresentable),
            IdleDeadline::Armed(timer) => timer
                .as_mut()
                .poll(cx)
                .is_ready()
                .then_some(ConnectionExpiry::Idle),
        }
    }
    fn progress(&mut self) {
        // Return the completed read/write unchanged even if renewing its deadline cannot fit.
        // The next I/O poll reports that typed clock failure before doing any more I/O.
        match Instant::now().checked_add(self.timeout) {
            Some(deadline) => {
                if let IdleDeadline::Armed(timer) = &mut self.idle {
                    timer.as_mut().reset(deadline);
                }
            }
            None => self.idle = IdleDeadline::Unrepresentable,
        }
    }
}
impl<IO: AsyncRead + Unpin> AsyncRead for ListenerIo<IO> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if let Some(failure) = this.failure(cx) {
            return Poll::Ready(Err(failure.into_io_error()));
        }
        let before = buf.filled().len();
        let result = Pin::new(&mut this.io).poll_read(cx, buf);
        if matches!(result, Poll::Ready(Ok(()))) && buf.filled().len() > before {
            this.progress();
        }
        result
    }
}
impl<IO: AsyncWrite + Unpin> AsyncWrite for ListenerIo<IO> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        if let Some(failure) = this.failure(cx) {
            return Poll::Ready(Err(failure.into_io_error()));
        }
        let result = Pin::new(&mut this.io).poll_write(cx, buf);
        if matches!(result, Poll::Ready(Ok(n)) if n > 0) {
            this.progress();
        }
        result
    }
    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        if let Some(failure) = this.failure(cx) {
            return Poll::Ready(Err(failure.into_io_error()));
        }
        let result = Pin::new(&mut this.io).poll_write_vectored(cx, bufs);
        if matches!(result, Poll::Ready(Ok(n)) if n > 0) {
            this.progress();
        }
        result
    }
    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if let Some(failure) = this.failure(cx) {
            return Poll::Ready(Err(failure.into_io_error()));
        }
        Pin::new(&mut this.io).poll_flush(cx)
    }
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().io).poll_shutdown(cx)
    }
}
#[cfg(not(feature = "turmoil"))]
impl<IO: Connected> Connected for ListenerIo<IO> {
    type ConnectInfo = IO::ConnectInfo;
    fn connect_info(&self) -> Self::ConnectInfo {
        self.io.connect_info()
    }
}

#[cfg(feature = "turmoil")]
impl Connected for ListenerIo<nervix_primitives::net::TcpStream> {
    type ConnectInfo = tonic::transport::server::TcpConnectInfo;

    fn connect_info(&self) -> Self::ConnectInfo {
        Self::ConnectInfo {
            local_addr: self.io.local_addr().ok(),
            remote_addr: self.io.peer_addr().ok(),
        }
    }
}
#[cfg(all(test, feature = "testing"))]
impl ListenerIo<nervix_primitives::net::TcpStream> {
    pub(super) fn nodelay(&self) -> io::Result<bool> {
        self.io.nodelay()
    }
}

/// Hyper's interface names the real Instant type; every clock read and wakeup stays selected.
#[derive(Debug, Clone, Copy)]
pub(super) struct ListenerTimer;
impl hyper::rt::Timer for ListenerTimer {
    fn sleep(&self, duration: Duration) -> Pin<Box<dyn hyper::rt::Sleep>> {
        Box::pin(HttpSleep(Box::pin(nervix_primitives::declare_timer!(
            silence,
            "Timers Hyper, tonic and the kernel run from this area's settings",
            sleep(duration)
        ))))
    }
    fn sleep_until(
        &self,
        deadline: nervix_primitives::unmodeled::time::Instant,
    ) -> Pin<Box<dyn hyper::rt::Sleep>> {
        Box::pin(HttpSleep(Box::pin(nervix_primitives::declare_timer!(
            silence,
            "Timers Hyper, tonic and the kernel run from this area's settings",
            sleep_until(deadline.into())
        ))))
    }
    fn now(&self) -> nervix_primitives::unmodeled::time::Instant {
        Instant::now().into()
    }
    fn reset(
        &self,
        timer: &mut Pin<Box<dyn hyper::rt::Sleep>>,
        deadline: nervix_primitives::unmodeled::time::Instant,
    ) {
        if let Some(timer) = timer.as_mut().downcast_mut_pin::<HttpSleep>() {
            timer.get_mut().0.as_mut().reset(deadline.into());
        } else {
            *timer = self.sleep_until(deadline);
        }
    }
}
#[derive(Debug)]
struct HttpSleep(Pin<Box<Sleep>>);
impl Future for HttpSleep {
    type Output = ();
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.get_mut().0.as_mut().poll(cx)
    }
}
impl hyper::rt::Sleep for HttpSleep {}

pub(super) fn http_builder(settings: ListenerSettings) -> hyper::server::conn::http1::Builder {
    let mut builder = hyper::server::conn::http1::Builder::new();
    builder
        .timer(ListenerTimer)
        .header_read_timeout(settings.header_timeout())
        .max_header_size(
            usize::try_from(settings.header_bytes().as_u64())
                .assured("the header setting checks usize representation"),
        )
        .max_buf_size(
            usize::try_from(settings.buffer_bytes().as_u64())
                .assured("the buffer setting checks usize representation"),
        )
        .max_headers(
            usize::try_from(settings.max_headers())
                .assured("the header count setting checks usize representation"),
        )
        .keep_alive(settings.http_keepalive());
    #[cfg(feature = "turmoil")]
    builder.auto_date_header(false);
    builder
}

#[cfg(not(feature = "turmoil"))]
pub(super) use hyper::service::service_fn as http_service_fn;

/// Supply the Date header from the same clock as the rest of the simulated node.
#[cfg(feature = "turmoil")]
pub(super) fn with_simulated_response_date<B>(
    mut response: http::Response<B>,
) -> http::Response<B> {
    response
        .headers_mut()
        .entry(http::header::DATE)
        .or_insert_with(|| {
            let date = httpdate::fmt_http_date(nervix_primitives::time::system_time());
            http::HeaderValue::try_from(date).assured("an HTTP-date is an ASCII header value")
        });
    response
}

#[cfg(feature = "turmoil")]
pub(super) fn http_service_fn<F, Fut, B, E>(
    service: F,
) -> impl hyper::service::Service<
    http::Request<hyper::body::Incoming>,
    Response = http::Response<B>,
    Error = E,
    Future: Send,
> + Send
where
    F: Fn(http::Request<hyper::body::Incoming>) -> Fut + Send,
    Fut: Future<Output = Result<http::Response<B>, E>> + Send,
    B: hyper::body::Body,
    E: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    hyper::service::service_fn(move |request| {
        let response = service(request);
        async move { response.await.map(with_simulated_response_date) }
    })
}

/// The largest HTTP/2 frame the gRPC listener accepts.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "RFC 9113 section 6.5.2 starts SETTINGS_MAX_FRAME_SIZE at 16,384 octets, the \
                  frame every HTTP/2 peer must accept; the receive windows, not the frame size, \
                  bound what a connection buffers"
    )
)]
const GRPC_MAX_FRAME_BYTES: u32 = 16 * 1024;

/// The header compression table a client may use for what it sends the gRPC listener.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "RFC 7541 section 4.2 and RFC 9113 section 6.5.2 start \
                  SETTINGS_HEADER_TABLE_SIZE at 4,096 octets, the table every HTTP/2 peer must \
                  allow; the header list bound, not the table, bounds what a request carries"
    )
)]
const GRPC_HEADER_TABLE_BYTES: u32 = 4096;

/// Every HTTP/2 option the gRPC listener sets, from its declared settings and fixed values, so
/// that none is left to a library default.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct GrpcHttp2Limits {
    max_streams: u32,
    header_list_bytes: u32,
    keepalive_interval: Duration,
    keepalive_timeout: Duration,
    stream_window_bytes: u32,
    connection_window_bytes: u32,
    max_frame_bytes: u32,
    header_table_bytes: u32,
    /// Whether flow control resizes the windows from measured bandwidth-delay. It never does: that
    /// grows them past the declared windows, which bound a connection's buffered input.
    adaptive_window: bool,
    send_buffer_bytes: usize,
    max_pending_reset_streams: usize,
    max_error_reset_streams: usize,
    remembered_reset_streams: usize,
    reset_stream_duration: Duration,
    data_frame_budget_bytes: usize,
    max_empty_data_frames: usize,
}
impl GrpcHttp2Limits {
    fn of(settings: &ListenerSettings) -> Self {
        Self {
            max_streams: settings.grpc_max_streams(),
            header_list_bytes: u32::try_from(settings.grpc_header_bytes().as_u64())
                .assured("the H2 header setting checks u32 representation"),
            keepalive_interval: settings.grpc_keepalive_interval(),
            keepalive_timeout: settings.grpc_keepalive_timeout(),
            stream_window_bytes: u32::try_from(settings.grpc_stream_window_bytes().as_u64())
                .assured("the stream window setting checks HTTP/2's 2^31-1 window bound"),
            connection_window_bytes: u32::try_from(
                settings.grpc_connection_window_bytes().as_u64(),
            )
            .assured("the connection window setting checks HTTP/2's 2^31-1 window bound"),
            max_frame_bytes: GRPC_MAX_FRAME_BYTES,
            header_table_bytes: GRPC_HEADER_TABLE_BYTES,
            adaptive_window: false,
            send_buffer_bytes: usize::try_from(settings.grpc_send_buffer_bytes().as_u64())
                .assured("the send buffer setting checks u32 and usize representation"),
            max_pending_reset_streams: usize::try_from(settings.grpc_max_pending_reset_streams())
                .assured("the reset stream setting checks usize representation"),
            max_error_reset_streams: usize::try_from(settings.grpc_max_error_reset_streams())
                .assured("the reset stream setting checks usize representation"),
            remembered_reset_streams: usize::try_from(settings.grpc_remembered_reset_streams())
                .assured("the reset stream setting checks usize representation"),
            reset_stream_duration: settings.grpc_reset_stream_duration(),
            data_frame_budget_bytes: settings.grpc_data_frame_budget_bytes(),
            max_empty_data_frames: usize::try_from(settings.grpc_max_empty_data_frames())
                .assured("the empty DATA frame setting checks usize representation"),
        }
    }

    fn apply(self, server: tonic::transport::Server) -> tonic::transport::Server {
        server
            .max_concurrent_streams(self.max_streams)
            .http2_max_header_list_size(self.header_list_bytes)
            .http2_keepalive_interval(Some(self.keepalive_interval))
            .http2_keepalive_timeout(Some(self.keepalive_timeout))
            .initial_stream_window_size(self.stream_window_bytes)
            .initial_connection_window_size(self.connection_window_bytes)
            .max_frame_size(self.max_frame_bytes)
            .http2_header_table_size(self.header_table_bytes)
            .http2_adaptive_window(Some(self.adaptive_window))
            .http2_max_send_buf_size(self.send_buffer_bytes)
            .http2_max_pending_accept_reset_streams(Some(self.max_pending_reset_streams))
            .http2_max_local_error_reset_streams(Some(self.max_error_reset_streams))
            .http2_max_concurrent_reset_streams(self.remembered_reset_streams)
            .http2_reset_stream_duration(self.reset_stream_duration)
            .http2_data_frame_budget(self.data_frame_budget_bytes)
            .http2_max_empty_data_frames(self.max_empty_data_frames)
    }
}

/// Tonic is served through a custom incoming stream, whose selected TCP owner applies kernel
/// keepalive. The transport builder owns the HTTP/2 and request-head admission bounds.
pub(super) fn grpc_builder(settings: ListenerSettings) -> tonic::transport::Server {
    let server = tonic::transport::Server::builder()
        .concurrency_limit_per_connection(
            usize::try_from(settings.grpc_concurrency())
                .assured("the concurrency setting checks native admission limits"),
        )
        .timeout(settings.grpc_request_timeout());
    GrpcHttp2Limits::of(&settings).apply(server)
}

#[cfg(all(
    test,
    not(any(feature = "shuttle", feature = "loom", feature = "deloxide"))
))]
#[path = "listener_io/grpc_http2_tests.rs"]
mod grpc_http2_tests;

#[cfg(all(
    test,
    not(any(feature = "shuttle", feature = "loom", feature = "deloxide"))
))]
mod tests {
    use nervix_primitives::sync::{Semaphore, StdArc, oneshot};
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use ubyte::ByteUnit;

    use super::*;
    use crate::application::listener_settings::ListenerOverrides;

    /// The defaults are the values hyper 1.12 and h2 0.4.20 applied while the listener left them to
    /// the libraries; declared settings reach the listener, and the fixed frame size, header table
    /// and window policy never change with them.
    #[test]
    fn the_grpc_listener_sets_every_http2_option_to_its_declared_or_fixed_value() {
        assert_eq!(
            GrpcHttp2Limits::of(&ListenerSettings::default()),
            GrpcHttp2Limits {
                max_streams: 256,
                header_list_bytes: 16 * 1024,
                keepalive_interval: Duration::from_secs(30),
                keepalive_timeout: Duration::from_secs(20),
                stream_window_bytes: 1024 * 1024,
                connection_window_bytes: 1024 * 1024,
                max_frame_bytes: 16 * 1024,
                header_table_bytes: 4096,
                adaptive_window: false,
                send_buffer_bytes: 400 * 1024,
                max_pending_reset_streams: 20,
                max_error_reset_streams: 1024,
                remembered_reset_streams: 50,
                reset_stream_duration: Duration::from_secs(1),
                data_frame_budget_bytes: 512 * 1024,
                max_empty_data_frames: 100,
            }
        );
        let declared = ListenerSettings::resolve(ListenerOverrides {
            grpc_max_streams: Some(9),
            grpc_header_bytes: Some(ByteUnit::Kibibyte(32)),
            grpc_keepalive_interval: Some(Duration::from_secs(5)),
            grpc_keepalive_timeout: Some(Duration::from_secs(2)),
            grpc_stream_window_bytes: Some(ByteUnit::Kibibyte(96)),
            grpc_connection_window_bytes: Some(ByteUnit::Kibibyte(80)),
            grpc_send_buffer_bytes: Some(ByteUnit::Kibibyte(64)),
            grpc_max_pending_reset_streams: Some(7),
            grpc_max_error_reset_streams: Some(11),
            grpc_remembered_reset_streams: Some(13),
            grpc_reset_stream_duration: Some(Duration::from_millis(1500)),
            grpc_data_frame_budget_permille: Some(250),
            grpc_max_empty_data_frames: Some(17),
            ..Default::default()
        })
        .assured("the declared gRPC limits are valid");
        assert_eq!(
            GrpcHttp2Limits::of(&declared),
            GrpcHttp2Limits {
                max_streams: 9,
                header_list_bytes: 32 * 1024,
                keepalive_interval: Duration::from_secs(5),
                keepalive_timeout: Duration::from_secs(2),
                stream_window_bytes: 96 * 1024,
                connection_window_bytes: 80 * 1024,
                max_frame_bytes: 16 * 1024,
                header_table_bytes: 4096,
                adaptive_window: false,
                send_buffer_bytes: 64 * 1024,
                max_pending_reset_streams: 7,
                max_error_reset_streams: 11,
                remembered_reset_streams: 13,
                reset_stream_duration: Duration::from_millis(1500),
                data_frame_budget_bytes: 20 * 1024,
                max_empty_data_frames: 17,
            }
        );
    }

    /// A listener connection over one end of an in-memory pipe, with the given idle timeout.
    fn connection(
        idle_timeout: Duration,
    ) -> (tokio::io::DuplexStream, ListenerIo<tokio::io::DuplexStream>) {
        let lease = StdArc::new(Semaphore::new(1))
            .try_acquire_owned()
            .assured("the fixture's one semaphore permit is available");
        let (peer, socket) = tokio::io::duplex(1024);
        (peer, ListenerIo::new(socket, lease, idle_timeout))
    }

    /// The connection expiry a failed poll's I/O error carries.
    fn expiry(error: &io::Error) -> ConnectionExpiry {
        let report = error
            .get_ref()
            .and_then(|cause| {
                cause.downcast_ref::<super::super::listener_capacity::ConnectionExpiryReport>()
            })
            .assured("the listener wraps its complete typed expiry report in the I/O error");
        *report.0.current_context()
    }

    /// Hyper keeps a read pending while a request is being answered, to notice its client leave.
    /// While the answer is owed, that read outlasts any number of idle deadlines; the client
    /// leaving still ends it.
    #[nervix_primitives::test(start_paused = true)]
    async fn a_read_waiting_for_the_clients_end_outlasts_the_idle_deadline_while_an_answer_is_owed()
    {
        let (peer, mut stream) = connection(Duration::from_secs(1));
        let answers = stream.owed_answers();
        let owed = answers.owe();
        let mut received = [0; 1];
        let waited = timeout(Duration::from_secs(10), stream.read(&mut received)).await;
        assert!(
            waited.is_err(),
            "the read waits for the client however long the answer takes: {waited:?}"
        );
        drop(peer);
        let read = stream
            .read(&mut received)
            .await
            .assured("a client that leaves ends the read without an error");
        assert_eq!(
            read, 0,
            "the client's end reaches the read while the answer is owed"
        );
        drop(owed);
    }

    /// An answer can be owed and become ready while nothing polls the connection. Its idle time
    /// still starts once the answer is ready, so the answer can be written, and a client silent
    /// for a whole idle timeout after it loses its connection as before.
    #[nervix_primitives::test(start_paused = true)]
    async fn the_idle_deadline_starts_again_once_an_owed_answer_is_ready() {
        let (mut peer, mut stream) = connection(Duration::from_secs(1));
        let answers = stream.owed_answers();
        let owed = answers.owe();
        nervix_primitives::time::advance(Duration::from_secs(10)).await;
        drop(owed);
        stream
            .write_all(b"answer")
            .await
            .assured("an answer written as soon as it is ready finds the connection open");
        let mut written = [0; 6];
        peer.read_exact(&mut written)
            .await
            .assured("the answer reached the client");
        assert_eq!(&written, b"answer");
        let before = Instant::now();
        let mut received = [0; 1];
        let error = stream
            .read(&mut received)
            .await
            .expect_err("a client silent for a whole idle timeout after its answer loses it");
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert_eq!(expiry(&error), ConnectionExpiry::Idle);
        assert!(
            Instant::now().duration_since(before) >= Duration::from_secs(1),
            "the idle time started when the answer was ready, not before the answer was owed"
        );
    }

    /// The client is owed an answer only while it has to wait for it, so an answer that is ready at
    /// once owes nothing.
    #[nervix_primitives::test]
    async fn an_answer_is_owed_only_while_its_client_waits_for_it() {
        let (_peer, mut stream) = connection(Duration::from_secs(1));
        let answers = stream.owed_answers();
        let watched = stream
            .answers
            .as_mut()
            .assured("the stream watches the answers it handed out");
        let ready = std::pin::pin!(std::future::ready("answer"));
        assert_eq!(answers.owe_until_ready(ready).await, "answer");
        assert!(!watched.changed());

        let (finish, finished) = oneshot::channel();
        let finished = std::pin::pin!(finished);
        let mut waiting = std::pin::pin!(answers.owe_until_ready(finished));
        assert!(futures_util::poll!(waiting.as_mut()).is_pending());
        assert!(watched.changed() && watched.owed);
        finish
            .send("answer")
            .assured("the client still waits for its answer");
        assert_eq!(waiting.await, Ok("answer"));
        assert!(watched.changed() && !watched.owed);
    }

    /// A connection no answer is owed on keeps its idle deadline, even once its server asked for
    /// the answers it could owe.
    #[nervix_primitives::test(start_paused = true)]
    async fn a_connection_that_owes_no_answer_ends_at_its_idle_deadline() {
        let (_peer, mut stream) = connection(Duration::from_secs(1));
        let answers = stream.owed_answers();
        drop(answers.owe());
        let before = Instant::now();
        let mut received = [0; 1];
        let error = stream
            .read(&mut received)
            .await
            .expect_err("a silent client loses its connection at the idle deadline");
        assert_eq!(expiry(&error), ConnectionExpiry::Idle);
        assert!(Instant::now().duration_since(before) >= Duration::from_secs(1));
    }

    /// Through the HTTP/1 server: a request whose service owes its answer for ten idle deadlines
    /// receives the answer, where the read Hyper keeps for the client's end used to close the
    /// connection at the first idle deadline.
    #[nervix_primitives::test(start_paused = true)]
    async fn a_request_answered_after_the_idle_deadline_receives_its_answer() {
        use http_body_util::Empty;
        use hyper::{Response, body::Bytes, service::service_fn};
        use hyper_util::rt::TokioIo;
        use nervix_primitives::sync::{Arc, Notify};

        let settings = ListenerSettings::resolve(ListenerOverrides {
            idle_timeout: Some(Duration::from_secs(1)),
            ..Default::default()
        })
        .assured("a one-second idle timeout is valid");
        let (mut client, mut stream) = connection(settings.idle_timeout());
        let answers = stream.owed_answers();
        let called = Arc::new(Notify::new());
        let ready = Arc::new(Notify::new());
        let service_called = Arc::clone(&called);
        let service_ready = Arc::clone(&ready);
        let served = nervix_primitives::task::spawn(http_builder(settings).serve_connection(
            TokioIo::new(stream),
            service_fn(move |_request| {
                let answers = answers.clone();
                service_called.notify_one();
                let ready = Arc::clone(&service_ready);
                async move {
                    answers
                        .owe_until_ready(std::pin::pin!(ready.notified()))
                        .await;
                    Ok::<_, std::convert::Infallible>(Response::new(Empty::<Bytes>::new()))
                }
            }),
        ));
        client
            .write_all(b"POST / HTTP/1.1\r\nhost: answers.example\r\ncontent-length: 0\r\n\r\n")
            .await
            .assured("the request fits the fixture's pipe");
        called.notified().await;
        nervix_primitives::time::advance(Duration::from_secs(10)).await;
        ready.notify_one();
        let mut response = [0; 12];
        client
            .read_exact(&mut response)
            .await
            .assured("the client receives the answer the service owed it");
        assert_eq!(&response, b"HTTP/1.1 200");
        drop(client);
        served
            .await
            .assured("the connection task finishes")
            .assured("the connection ends cleanly once its client leaves");
    }

    #[nervix_primitives::test]
    async fn completed_io_keeps_its_byte_count_when_renewing_the_deadline_cannot_fit() {
        let lease = StdArc::new(Semaphore::new(1))
            .try_acquire_owned()
            .assured("the fixture's one semaphore permit is available");
        let (mut peer, socket) = tokio::io::duplex(16);
        let mut stream = ListenerIo::new(socket, lease, Duration::from_secs(1));
        // Exercise the owner's clock-failure path independently of startup validation.
        stream.timeout = Duration::MAX;
        let count = stream
            .write(b"sent")
            .await
            .assured("the fixture's empty duplex buffer holds four bytes");
        assert_eq!(count, 4, "completed writes must retain their exact count");
        let mut received = [0; 4];
        peer.read_exact(&mut received)
            .await
            .assured("the write completed before its renewal failed");
        assert_eq!(&received, b"sent");
        let error = stream
            .write(b"again")
            .await
            .expect_err("the next poll reports the unrepresentable deadline before I/O");
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(expiry(&error), ConnectionExpiry::Unrepresentable);
    }
}
