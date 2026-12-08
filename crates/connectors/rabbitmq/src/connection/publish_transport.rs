//! Outgoing AMQP frame observation for a publisher that sends one message at a time.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Counting a Basic.Publish as started when its first byte is accepted by the stream.
//! - **Depends on.** The negotiated broker stream and Lapin's transport and reactor interfaces.
//! - **Must not know.** Records, broker replies, retry policy or acknowledgement decisions.
//!
//! Lapin's publish result reports completion of the message's last frame. It can fail after the
//! stream accepted part of the message. The caller compares the count at the start of that publish
//! with the count at failure. The observation sits above the established transport, so it sees the
//! same AMQP frames over TCP and TLS.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "observes the RabbitMQ engine's transport boundary")
)]
#![cfg_attr(
    nervix_lint,
    nervix::input(
        plans,
        reason = "the connection is opened from a validated connector plan"
    )
)]

#[cfg(unix)]
use std::os::fd::{AsFd, AsRawFd};
#[cfg(windows)]
use std::os::windows::io::{AsRawSocket, AsSocket};
use std::{
    future::{Future, ready},
    io::{self, IoSlice, IoSliceMut, Read, Write},
    net::SocketAddr,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use async_rs::{Runtime, TokioRuntime, traits::Reactor, util::RuntimeParts};
use futures_util::{
    Stream,
    io::{AsyncRead, AsyncWrite},
};
use lapin::protocol::{basic, constants::FRAME_METHOD};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_primitives::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    unmodeled::time::Instant,
};

use super::BrokerStream;

/// AMQP sends an eight-byte protocol header before the first frame.
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "AMQP 0-9-1 begins with an eight-byte protocol header")
)]
const PROTOCOL_HEADER_BYTES: usize = 8;
/// An AMQP frame header holds the kind, channel and payload length.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "an AMQP 0-9-1 frame starts with a one-byte type, two-byte channel and four-byte \
                  size"
    )
)]
const FRAME_HEADER_BYTES: usize = 7;
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "an AMQP 0-9-1 frame ends with a one-byte frame-end marker"
    )
)]
const FRAME_TRAILER_BYTES: usize = 1;

/// The I/O loop records a publish start before completing or failing its write. The emitter awaits
/// one publish at a time and reads this count on either side of that publish.
#[derive(Clone, Debug, Default)]
pub(crate) struct PublishProgress(Arc<AtomicU64>);

impl PublishProgress {
    pub(crate) fn started(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }

    fn record_start(&self) {
        // The publisher compares snapshots across one publish. Rollover still changes the count.
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

/// The next byte of the stream. A nonzero count is the part of the protocol header or current
/// frame the stream has yet to accept. The body passes through without being inspected.
struct FrameProgress {
    remaining: usize,
    publish_method: u16,
}

impl FrameProgress {
    fn new() -> Self {
        Self {
            remaining: PROTOCOL_HEADER_BYTES,
            publish_method: basic::Publish::default().get_amqp_method_id(),
        }
    }

    fn observe<'a>(
        &mut self,
        mut fragments: impl Iterator<Item = &'a [u8]> + Clone,
        mut written: usize,
        progress: &PublishProgress,
    ) {
        while written != 0 {
            let mut fragment = fragments
                .next()
                .verified("AsyncWrite reports a count within the buffers it was handed");
            while written != 0 && !fragment.is_empty() {
                if self.remaining == 0 {
                    // Lapin commits only complete frames to its send buffer. Peek across its
                    // ring fragments so a write of just the first header byte can still be counted.
                    let tail = fragments.clone().flatten();
                    let prefix = fragment.iter().chain(tail).copied();
                    self.start_frame(prefix, progress);
                }
                let consumed = self.remaining.min(fragment.len()).min(written);
                self.remaining = self
                    .remaining
                    .checked_sub(consumed)
                    .verified("consumed is at most the remaining frame bytes");
                written = written
                    .checked_sub(consumed)
                    .verified("consumed is at most the accepted byte count");
                fragment = &fragment[consumed..];
            }
        }
    }

    fn start_frame(&mut self, mut prefix: impl Iterator<Item = u8>, progress: &PublishProgress) {
        let header: [u8; FRAME_HEADER_BYTES] = std::array::from_fn(|_| {
            prefix
                .next()
                .assured("Lapin serializes a complete frame before offering its first byte")
        });
        let [kind, _, _, a, b, c, d] = header;
        let payload_size = usize::try_from(u32::from_be_bytes([a, b, c, d]))
            .assured("Lapin's serialized payload fits a slice on this host");
        self.remaining = payload_size
            .checked_add(FRAME_HEADER_BYTES + FRAME_TRAILER_BYTES)
            .assured("Lapin serialized the frame with its header and trailer into a slice");
        if kind == FRAME_METHOD && payload_size >= std::mem::size_of::<[u16; 2]>() {
            let [class_hi, class_lo, method_hi, method_lo] = std::array::from_fn(|_| {
                prefix
                    .next()
                    .assured("the serialized method frame includes its method identifiers")
            });
            if u16::from_be_bytes([class_hi, class_lo]) == basic::CLASS_ID
                && u16::from_be_bytes([method_hi, method_lo]) == self.publish_method
            {
                progress.record_start();
            }
        }
    }
}

pub(super) struct ObservedBrokerStream {
    stream: BrokerStream,
    frames: FrameProgress,
    progress: PublishProgress,
}

impl ObservedBrokerStream {
    pub(super) fn new(stream: BrokerStream, progress: PublishProgress) -> Self {
        Self {
            stream,
            frames: FrameProgress::new(),
            progress,
        }
    }
}

impl AsyncRead for ObservedBrokerStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().stream).poll_read(cx, buffer)
    }

    fn poll_read_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffers: &mut [IoSliceMut<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().stream).poll_read_vectored(cx, buffers)
    }
}

impl AsyncWrite for ObservedBrokerStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let result = Pin::new(&mut this.stream).poll_write(cx, buffer);
        if let Poll::Ready(Ok(written)) = result {
            this.frames
                .observe(std::iter::once(buffer), written, &this.progress);
        }
        result
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffers: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let result = Pin::new(&mut this.stream).poll_write_vectored(cx, buffers);
        if let Poll::Ready(Ok(written)) = result {
            let fragments = buffers.iter().map(|buffer| &**buffer);
            this.frames.observe(fragments, written, &this.progress);
        }
        result
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_flush(cx)
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_close(cx)
    }
}

/// Lapin selects its socket type through the reactor. The handshake hands over the existing
/// socket and all executor, readiness and timer operations use its original runtime.
#[derive(Clone, Debug)]
pub(super) struct PublishReactor(TokioRuntime);

impl PublishReactor {
    pub(super) fn runtime(runtime: TokioRuntime) -> Runtime<RuntimeParts<TokioRuntime, Self>> {
        let reactor = Self(runtime.clone());
        Runtime::new(RuntimeParts::new(runtime, reactor))
    }
}

impl Reactor for PublishReactor {
    type TcpStream = ObservedBrokerStream;
    type Sleep = <TokioRuntime as Reactor>::Sleep;

    #[cfg(unix)]
    fn register<H: Read + Write + AsFd + AsRawFd + Send + 'static>(
        &self,
        socket: H,
    ) -> io::Result<impl AsyncRead + AsyncWrite + Send + Unpin + 'static> {
        self.0.register(socket)
    }

    #[cfg(windows)]
    fn register<H: Read + Write + AsSocket + AsRawSocket + Send + 'static>(
        &self,
        socket: H,
    ) -> io::Result<impl AsyncRead + AsyncWrite + Send + Unpin + 'static> {
        self.0.register(socket)
    }

    fn sleep(&self, duration: Duration) -> Self::Sleep {
        self.0.sleep(duration)
    }

    fn interval(&self, duration: Duration) -> impl Stream<Item = Instant> + Send + 'static {
        self.0.interval(duration)
    }

    fn tcp_connect_addr(
        &self,
        _address: SocketAddr,
    ) -> impl Future<Output = io::Result<Self::TcpStream>> + Send + 'static {
        ready(Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "the RabbitMQ handshake uses a broker transport that is already connected",
        )))
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "exercises frame observation directly")
)]
mod tests {
    use super::*;

    #[test]
    fn a_publish_starts_on_its_first_accepted_byte_even_across_ring_fragments() {
        let progress = PublishProgress::default();
        let mut observer = FrameProgress::new();
        observer.observe(
            std::iter::once(b"AMQP\0\0\x09\x01".as_slice()),
            8,
            &progress,
        );

        let method = [FRAME_METHOD, 0, 1, 0, 0, 0, 4, 0, 60, 0, 40, 0xce];
        let fragments = [&method[..2], &method[2..]];
        observer.observe(fragments.into_iter(), 0, &progress);
        assert_eq!(progress.started(), 0);
        observer.observe(fragments.into_iter(), 1, &progress);
        assert_eq!(progress.started(), 1);
        let rest = &method[1..];
        observer.observe(std::iter::once(rest), rest.len(), &progress);

        let body = [3, 0, 1, 0, 0, 0, 4, 0, 60, 0, 40, 0xce];
        observer.observe(std::iter::once(body.as_slice()), body.len(), &progress);
        assert_eq!(progress.started(), 1);
        observer.observe(std::iter::once(method.as_slice()), method.len(), &progress);
        assert_eq!(progress.started(), 2);
    }
}
