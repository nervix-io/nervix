//! The limits each end of a node-to-node connection declares for the streams it resets and for the
//! header table it announces, checked on real HTTP/2 connections against a scripted peer.
//!
//! Layer: test harness.
//! - **Owns.** The checks that each end announces a 4,096-byte header table, remembers each stream
//!   it reset for five seconds and no longer, remembers as many of them at once as h2's default
//!   rule gives its connection, forgetting the one it reset longest ago beyond that, and keeps the
//!   connection of a peer that cancels everything it has open.
//! - **Depends on.** Both ends' HTTP/2 configuration, the transport test fixture, HTTP/2 framing
//!   and header compression, the paused clock and permitted in-memory I/O.
//! - **Must not know.** What the streams carry, or why an end resets one.

use std::{collections::BTreeMap, time::Duration};

use bytes::Bytes;
use h2::{client, server};
use http::Request;
use nervix_primitives::{
    task::{JoinHandle, spawn},
    time::{advance, pause, resume, timeout},
};
use nervix_recovery::Discarded as _;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

use super::*;
use crate::TransportOptions;

/// What the in-memory pipe between an end and its scripted peer holds.
const PIPE_BYTES: usize = 64 * 1024;

/// How long the scripted peer waits for a frame the end under test is expected to send; generous,
/// since the wait ends as soon as the frame arrives.
const EXPECTED_WITHIN: Duration = Duration::from_secs(30);

/// How long each end remembers a stream it reset: h2's default, which the interconnect adopts.
const DECLARED_RESET_MEMORY: Duration = Duration::from_secs(5);

/// The step before and after [`DECLARED_RESET_MEMORY`] at which a test sends a frame for a stream
/// the end reset.
const TICK: Duration = Duration::from_millis(1);

/// A frame type the scripted peer writes or looks for (RFC 9113 section 6).
const DATA: u8 = 0x0;
const HEADERS: u8 = 0x1;
const RST_STREAM: u8 = 0x3;
const SETTINGS: u8 = 0x4;
const GOAWAY: u8 = 0x7;

/// The flag that acknowledges SETTINGS (RFC 9113 section 6.5).
const ACK: u8 = 0x1;

/// The HEADERS flag that ends a header block (RFC 9113 section 6.2).
const END_HEADERS: u8 = 0x4;

/// SETTINGS_HEADER_TABLE_SIZE (RFC 9113 section 6.5.2).
const HEADER_TABLE_SIZE: u16 = 0x1;

/// SETTINGS_MAX_CONCURRENT_STREAMS (RFC 9113 section 6.5.2).
const MAX_CONCURRENT_STREAMS: u16 = 0x3;

/// The connection preface every HTTP/2 client sends first (RFC 9113 section 3.4).
const CLIENT_PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";

/// The length of every HTTP/2 frame header (RFC 9113 section 4.1).
const HTTP2_FRAME_HEADER_BYTES: usize = 9;

/// A request head of `POST https://localhost/`: HPACK's static entries 3, 7 and 4 as indexed
/// fields, then `:authority`, whose name is static entry 1, as a literal without indexing (RFC 7541
/// sections 6.1 and 6.2.2 and Appendix A).
const REQUEST_HEAD: &[u8] = b"\x83\x87\x84\x01\x09localhost";

/// One frame the scripted peer read (RFC 9113 section 4.1).
struct Frame {
    kind: u8,
    stream: u32,
    payload: Vec<u8>,
}

impl Frame {
    /// The error code of a RST_STREAM frame (RFC 9113 section 6.4).
    fn reset_reason(&self) -> h2::Reason {
        assert_eq!(self.kind, RST_STREAM, "only RST_STREAM resets one stream");
        let code: [u8; 4] = self
            .payload
            .as_slice()
            .try_into()
            .expect("a RST_STREAM frame carries a four-byte error code");
        h2::Reason::from(u32::from_be_bytes(code))
    }

    /// Each setting of a SETTINGS frame, its identifier with its value (RFC 9113 section 6.5.1).
    fn settings(&self) -> BTreeMap<u16, u32> {
        assert_eq!(self.kind, SETTINGS, "an end's first frame is SETTINGS");
        let (entries, partial) = self.payload.as_chunks::<6>();
        assert!(
            partial.is_empty(),
            "a SETTINGS payload holds whole settings"
        );
        entries
            .iter()
            .map(|[first, second, value @ ..]| {
                (
                    u16::from_be_bytes([*first, *second]),
                    u32::from_be_bytes(*value),
                )
            })
            .collect()
    }
}

/// One frame as the scripted peer writes it (RFC 9113 section 4.1).
fn frame_bytes(kind: u8, flags: u8, stream: u32, payload: &[u8]) -> Vec<u8> {
    let length = u32::try_from(payload.len())
        .expect("a scripted frame carries a few bytes")
        .to_be_bytes();
    let mut frame = Vec::with_capacity(HTTP2_FRAME_HEADER_BYTES + payload.len());
    frame.extend_from_slice(&length[1..]);
    frame.push(kind);
    frame.push(flags);
    frame.extend_from_slice(&stream.to_be_bytes());
    frame.extend_from_slice(payload);
    frame
}

/// The other end of a connection, writing and reading HTTP/2 frames itself, so a test decides
/// exactly which frame the end under test receives and when, including frames on a stream the end
/// reset, as a peer sends them before it learns of the reset.
struct ScriptedPeer {
    io: tokio::io::DuplexStream,
}

impl ScriptedPeer {
    /// Opens a connection to an accepting end: sends the preface and empty SETTINGS, so every
    /// setting of its own keeps its initial value, then reads the end's SETTINGS and acknowledges
    /// them. Returns the end's settings.
    async fn dial(io: tokio::io::DuplexStream) -> (Self, BTreeMap<u16, u32>) {
        let mut peer = Self { io };
        peer.write(CLIENT_PREFACE).await;
        peer.write_frame(SETTINGS, 0, 0, &[]).await;
        let settings = peer.read_frame().await.settings();
        peer.write_frame(SETTINGS, ACK, 0, &[]).await;
        (peer, settings)
    }

    /// Takes the connection a dialing end opened: reads its preface and SETTINGS, then sends empty
    /// SETTINGS and acknowledges the end's. Returns the end's settings.
    async fn accept(io: tokio::io::DuplexStream) -> (Self, BTreeMap<u16, u32>) {
        let mut peer = Self { io };
        let mut preface = [0_u8; CLIENT_PREFACE.len()];
        peer.read_exact(&mut preface).await;
        assert_eq!(
            preface.as_slice(),
            CLIENT_PREFACE,
            "a dialing end opens with the client preface"
        );
        let settings = peer.read_frame().await.settings();
        peer.write_frame(SETTINGS, 0, 0, &[]).await;
        peer.write_frame(SETTINGS, ACK, 0, &[]).await;
        (peer, settings)
    }

    async fn write(&mut self, bytes: &[u8]) {
        self.io
            .write_all(bytes)
            .await
            .expect("the in-memory connection takes the peer's bytes");
    }

    async fn read_exact(&mut self, bytes: &mut [u8]) {
        timeout(EXPECTED_WITHIN, self.io.read_exact(bytes))
            .await
            .expect("the end under test sends its next frame within the deadline")
            .expect("the end under test keeps the connection open");
    }

    async fn write_frame(&mut self, kind: u8, flags: u8, stream: u32, payload: &[u8]) {
        self.write(&frame_bytes(kind, flags, stream, payload)).await;
    }

    async fn read_frame(&mut self) -> Frame {
        let mut header = [0_u8; HTTP2_FRAME_HEADER_BYTES];
        self.read_exact(&mut header).await;
        let length = u32::from_be_bytes([0, header[0], header[1], header[2]]);
        let mut payload = vec![0; usize::try_from(length).expect("a frame length fits usize")];
        self.read_exact(&mut payload).await;
        // The stream identifier's most significant bit is reserved (RFC 9113 section 4.1).
        let stream = u32::from_be_bytes([header[5], header[6], header[7], header[8]]) & 0x7fff_ffff;
        Frame {
            kind: header[3],
            stream,
            payload,
        }
    }

    /// The next frame of `kind`, past every other frame the end sends meanwhile, such as its
    /// SETTINGS acknowledgement and window updates. The end must not close the connection first.
    async fn next(&mut self, kind: u8) -> Frame {
        loop {
            nervix_primitives::task::consume_budget().await;
            let frame = self.read_frame().await;
            if frame.kind == kind {
                return frame;
            }
            assert_ne!(
                frame.kind, GOAWAY,
                "the end closed the connection while the test waited for a frame of type {kind}"
            );
        }
    }

    /// Opens stream `stream` toward an accepting end that drops every request, and returns once
    /// the end's `RST_STREAM(CANCEL)` for it has arrived.
    async fn open_dropped_stream(&mut self, stream: u32) {
        self.write_frame(HEADERS, END_HEADERS, stream, REQUEST_HEAD)
            .await;
        assert_cancelled(&self.next(RST_STREAM).await, stream);
    }

    /// Sends a DATA frame on `stream`, as a peer does that has not yet learned the end reset it.
    async fn late_data(&mut self, stream: u32) {
        self.write_frame(DATA, 0, stream, b"late").await;
    }

    /// The streams the end resets as closed, in order, up to and including `last`. The end resets
    /// a stream it no longer remembers in the order the frames for such streams arrive, and sends
    /// those resets after anything it answers at once, such as a ping, so only a reset the test
    /// expects can mark where the end's answers to the frames before it end.
    async fn closed_resets_through(&mut self, last: u32) -> Vec<u32> {
        let mut streams = Vec::new();
        loop {
            let reset = self.next(RST_STREAM).await;
            assert_eq!(
                reset.reset_reason(),
                h2::Reason::STREAM_CLOSED,
                "the end resets a stream it no longer remembers as closed"
            );
            streams.push(reset.stream);
            if reset.stream == last {
                return streams;
            }
        }
    }
}

/// `reset` is the end's `RST_STREAM(CANCEL)` for `stream`, the reset h2 sends for a stream its end
/// dropped unanswered.
fn assert_cancelled(reset: &Frame, stream: u32) {
    assert_eq!(reset.stream, stream, "the end resets the stream it dropped");
    assert_eq!(
        reset.reset_reason(),
        h2::Reason::CANCEL,
        "the end resets a stream it dropped as cancelled"
    );
}

/// The identifier of the stream a client opens `index`th: odd, from 1 (RFC 9113 section 5.1.1).
fn client_stream(index: usize) -> u32 {
    u32::try_from(index)
        .ok()
        .and_then(|index| index.checked_mul(2))
        .and_then(|doubled| doubled.checked_add(1))
        .expect("a test opens a few hundred streams")
}

/// An end that accepts a connection as the interconnect accepts one and drops every request it is
/// sent unanswered, so h2 resets each stream with `CANCEL` and remembers it.
async fn dropping_acceptor(
    io: tokio::io::DuplexStream,
    state: TransportState,
) -> Result<(), h2::Error> {
    let mut builder = server::Builder::new();
    configure_server_builder(&mut builder, &state.options, state.max_stream_slots())
        .expect("the default transport options configure an accepting connection");
    let mut connection = builder.handshake::<_, Bytes>(io).await?;
    while let Some(request) = connection.accept().await {
        nervix_primitives::task::consume_budget().await;
        drop(request?);
    }
    Ok(())
}

/// A scripted peer connected to an accepting end, the end's settings, and the task that drives the
/// end.
async fn accepting_end(
    state: &TransportState,
) -> (
    ScriptedPeer,
    BTreeMap<u16, u32>,
    JoinHandle<Result<(), h2::Error>>,
) {
    let (end_io, peer_io) = tokio::io::duplex(PIPE_BYTES);
    let end = spawn(dropping_acceptor(end_io, state.clone()));
    let (peer, settings) = ScriptedPeer::dial(peer_io).await;
    (peer, settings, end)
}

/// A dialing end, set up as the interconnect dials a connection for `class`, the task that drives
/// its connection, the scripted peer it reached and the end's settings.
async fn dialing_end(
    state: &TransportState,
    class: PoolClass,
) -> (
    client::SendRequest<Bytes>,
    JoinHandle<Result<(), h2::Error>>,
    ScriptedPeer,
    BTreeMap<u16, u32>,
) {
    let (end_io, peer_io) = tokio::io::duplex(PIPE_BYTES);
    let mut builder = client::Builder::new();
    configure_client_builder(&mut builder, state, class)
        .expect("the default transport options configure a dialing connection");
    let (client, connection) = builder
        .handshake::<_, Bytes>(end_io)
        .await
        .expect("the dialing end handshakes");
    let driver = spawn(connection);
    let (peer, settings) = ScriptedPeer::accept(peer_io).await;
    (client, driver, peer, settings)
}

/// Opens a stream from the dialing end and drops it once the peer has read its request, so h2
/// resets it with `CANCEL` and remembers it. Returns the stream.
async fn dropped_stream(client: &mut client::SendRequest<Bytes>, peer: &mut ScriptedPeer) -> u32 {
    let mut ready = client
        .clone()
        .ready()
        .await
        .expect("the dialing end can open another stream");
    let request = Request::builder()
        .uri("https://localhost/")
        .body(())
        .expect("the test request is valid");
    let opened = ready
        .send_request(request, true)
        .expect("the dialing end opens a stream");
    let stream = peer.next(HEADERS).await.stream;
    drop(opened);
    assert_cancelled(&peer.next(RST_STREAM).await, stream);
    stream
}

/// `reset` holds the streams an end reset, in order, one more than it is expected to remember. A
/// frame for each of the streams it reset last is dropped, and a frame for the first, which the
/// last reset displaced, is answered with `RST_STREAM(STREAM_CLOSED)` as for a stream the end
/// never heard of. The end resets in the order frames arrive, so the frame for the oldest stream it
/// still remembers goes first.
async fn assert_remembers_all_but_the_first(peer: &mut ScriptedPeer, reset: &[u32], end: &str) {
    let forgotten = reset[0];
    let oldest_remembered = reset[1];
    peer.late_data(oldest_remembered).await;
    peer.late_data(forgotten).await;
    assert_eq!(
        peer.closed_resets_through(forgotten).await,
        vec![forgotten],
        "{end} remembers the {} streams it reset last and forgets the one before them",
        reset.len() - 1
    );
}

/// Two ticks: how long after the marker stream a test resets the stream whose memory it measures.
fn two_ticks() -> Duration {
    TICK.checked_mul(2).expect("two ticks fit a duration")
}

/// `marker` and `subject` are streams the end reset on the paused clock, `subject` two ticks after
/// `marker`, and the clock has not moved since. The interconnect's h2 reads the runtime's clock
/// (its `tokio-time` feature), so the clock moves only by `advance`.
///
/// A tick before the subject has been remembered for [`DECLARED_RESET_MEMORY`], the marker has
/// been remembered a tick longer than that: a frame for the subject is dropped, and a frame for the
/// marker sent after it is answered with `RST_STREAM(STREAM_CLOSED)` as for a stream the end never
/// heard of. A tick after the subject has been remembered for that long, a frame for the subject is
/// answered so too.
async fn assert_forgotten_after_the_declared_memory(
    peer: &mut ScriptedPeer,
    marker: u32,
    subject: u32,
    end: &str,
) {
    let before = DECLARED_RESET_MEMORY
        .checked_sub(TICK)
        .expect("the declared memory is longer than a tick");
    advance(before).await;
    peer.late_data(subject).await;
    peer.late_data(marker).await;
    assert_eq!(
        peer.closed_resets_through(marker).await,
        vec![marker],
        "{end} remembers a stream it reset until five seconds have passed and forgets it then"
    );
    advance(two_ticks()).await;
    peer.late_data(subject).await;
    assert_eq!(
        peer.closed_resets_through(subject).await,
        vec![subject],
        "{end} forgets a stream it reset once five seconds have passed"
    );
}

/// Each end announces a 4,096-byte HPACK header table, the size every HTTP/2 connection starts
/// with, rather than leaving its peer to assume it.
#[nervix_primitives::test]
async fn each_end_announces_the_header_table_every_connection_starts_with() {
    let transports = crate::tests::bound_transports_with_options(TransportOptions::default()).await;
    let state = &transports.transport_a.inner;
    let (_peer, settings, end) = accepting_end(state).await;
    assert_eq!(
        settings.get(&HEADER_TABLE_SIZE),
        Some(&4_096),
        "the accepting end announces a 4,096-byte header table: {settings:?}"
    );
    end.abort();
    end.await
        .discarded("the test ended the connection it no longer drives");

    for class in PoolClass::ALL {
        let (_client, driver, _peer, settings) = dialing_end(state, class).await;
        assert_eq!(
            settings.get(&HEADER_TABLE_SIZE),
            Some(&4_096),
            "a {class:?} dialing end announces a 4,096-byte header table: {settings:?}"
        );
        driver.abort();
        driver
            .await
            .discarded("the test ended the connection it no longer drives");
    }
    transports
        .transport_a
        .shutdown(crate::test_teardown_ceiling())
        .await;
    transports
        .transport_b
        .shutdown(crate::test_teardown_ceiling())
        .await;
}

/// An end that accepted a connection remembers the reset streams h2's default rule gives its
/// maximum stream limit (twice the limit, and at least 50), and forgets the one it reset before
/// them.
#[nervix_primitives::test]
async fn an_accepting_end_remembers_as_many_reset_streams_as_its_limit_gives() {
    let transports = crate::tests::bound_transports_with_options(TransportOptions::default()).await;
    let state = &transports.transport_a.inner;
    let (mut peer, _settings, end) = accepting_end(state).await;
    let remembered = remembered_reset_streams(state.max_stream_slots());
    let mut reset = Vec::with_capacity(remembered + 1);
    for index in 0..=remembered {
        let stream = client_stream(index);
        peer.open_dropped_stream(stream).await;
        reset.push(stream);
    }
    assert_remembers_all_but_the_first(&mut peer, &reset, "the accepting end").await;
    end.abort();
    end.await
        .discarded("the test ended the connection it no longer drives");
    transports
        .transport_a
        .shutdown(crate::test_teardown_ceiling())
        .await;
    transports
        .transport_b
        .shutdown(crate::test_teardown_ceiling())
        .await;
}

/// A peer that cancels every request it has open, all before the accepting end has taken the first
/// of them, keeps its connection. h2 reads every frame that has arrived before it hands out a
/// stream, so one write that opens and cancels them reaches the end as exactly that.
#[nervix_primitives::test]
async fn an_accepting_end_keeps_a_peer_that_cancels_every_stream_it_may_open() {
    let transports = crate::tests::bound_transports_with_options(TransportOptions::default()).await;
    let state = &transports.transport_a.inner;
    let (mut peer, settings, end) = accepting_end(state).await;
    let streams = settings
        .get(&MAX_CONCURRENT_STREAMS)
        .copied()
        .expect("an accepting end announces how many streams its peer may open");
    let streams = usize::try_from(streams).expect("a stream limit fits usize");
    let mut frames = Vec::new();
    for index in 0..streams {
        frames.extend(frame_bytes(
            HEADERS,
            END_HEADERS,
            client_stream(index),
            REQUEST_HEAD,
        ));
    }
    let cancelled = u32::from(h2::Reason::CANCEL).to_be_bytes();
    for index in 0..streams {
        frames.extend(frame_bytes(RST_STREAM, 0, client_stream(index), &cancelled));
    }
    assert!(
        frames.len() < PIPE_BYTES,
        "the frames reach the end in one write"
    );
    peer.write(&frames).await;
    peer.open_dropped_stream(client_stream(streams)).await;
    end.abort();
    end.await
        .discarded("the test ended the connection it no longer drives");
    transports
        .transport_a
        .shutdown(crate::test_teardown_ceiling())
        .await;
    transports
        .transport_b
        .shutdown(crate::test_teardown_ceiling())
        .await;
}

/// The end that dialed a connection remembers the reset streams h2's default rule gives its pool
/// class: twice the streams its peer may open at once, which are the class's stream slots, and at
/// least 50. It forgets the stream it reset before them.
#[nervix_primitives::test]
async fn a_dialing_end_remembers_as_many_reset_streams_as_its_class_gives() {
    let transports = crate::tests::bound_transports_with_options(TransportOptions::default()).await;
    let state = &transports.transport_a.inner;
    for class in PoolClass::ALL {
        let remembered = remembered_reset_streams(state.stream_slots_for_class(class));
        let (mut client, driver, mut peer, _settings) = dialing_end(state, class).await;
        let mut reset = Vec::with_capacity(remembered + 1);
        for _ in 0..=remembered {
            reset.push(dropped_stream(&mut client, &mut peer).await);
        }
        let end = format!("a {class:?} dialing end");
        assert_remembers_all_but_the_first(&mut peer, &reset, &end).await;
        driver.abort();
        driver
            .await
            .discarded("the test ended the connection it no longer drives");
    }
    transports
        .transport_a
        .shutdown(crate::test_teardown_ceiling())
        .await;
    transports
        .transport_b
        .shutdown(crate::test_teardown_ceiling())
        .await;
}

/// An end that accepted a connection remembers a stream it reset for five seconds, h2's default,
/// and forgets it then.
#[nervix_primitives::test]
async fn an_accepting_end_forgets_a_stream_five_seconds_after_it_reset_it() {
    let transports = crate::tests::bound_transports_with_options(TransportOptions::default()).await;
    let state = &transports.transport_a.inner;
    let (mut peer, _settings, end) = accepting_end(state).await;
    pause();
    let marker = client_stream(0);
    peer.open_dropped_stream(marker).await;
    advance(two_ticks()).await;
    let subject = client_stream(1);
    peer.open_dropped_stream(subject).await;
    assert_forgotten_after_the_declared_memory(&mut peer, marker, subject, "the accepting end")
        .await;
    resume();
    end.abort();
    end.await
        .discarded("the test ended the connection it no longer drives");
    transports
        .transport_a
        .shutdown(crate::test_teardown_ceiling())
        .await;
    transports
        .transport_b
        .shutdown(crate::test_teardown_ceiling())
        .await;
}

/// The end that dialed a connection remembers a stream it reset for five seconds, h2's default,
/// and forgets it then.
#[nervix_primitives::test]
async fn a_dialing_end_forgets_a_stream_five_seconds_after_it_reset_it() {
    let transports = crate::tests::bound_transports_with_options(TransportOptions::default()).await;
    let state = &transports.transport_a.inner;
    let (mut client, driver, mut peer, _settings) = dialing_end(state, PoolClass::Relay).await;
    pause();
    let marker = dropped_stream(&mut client, &mut peer).await;
    advance(two_ticks()).await;
    let subject = dropped_stream(&mut client, &mut peer).await;
    assert_forgotten_after_the_declared_memory(&mut peer, marker, subject, "the dialing end").await;
    resume();
    driver.abort();
    driver
        .await
        .discarded("the test ended the connection it no longer drives");
    transports
        .transport_a
        .shutdown(crate::test_teardown_ceiling())
        .await;
    transports
        .transport_b
        .shutdown(crate::test_teardown_ceiling())
        .await;
}
