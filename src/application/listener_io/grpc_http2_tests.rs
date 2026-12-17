//! The HTTP/2 limits the gRPC listener enforces, observed by a scripted client on a real connection
//! to a server the listener's own builder makes.
//!
//! The client writes and reads RFC 9113 frames itself, as a test fixture may, so a test decides
//! exactly which frame the listener receives and when. The server is the one `grpc_builder`
//! configures, serving a test service on one end of an in-memory stream, so these tests pin the
//! values a real connection takes, not a copy of them.

use std::{
    collections::BTreeMap,
    convert::Infallible,
    future::{Future, pending, ready},
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use futures_util::{StreamExt as _, stream};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_primitives::{
    sync::{Arc, Notify},
    task::{AbortOnDropHandle, spawn},
    time::timeout,
};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tonic::{
    body::Body,
    codegen::{Service, http},
    server::NamedService,
};
use ubyte::ByteUnit;

use super::grpc_builder;
use crate::application::listener_settings::{ListenerOverrides, ListenerSettings};

/// Generous room for in-memory bytes in flight; no test sends more than a few frames at once.
const DUPLEX_BYTES: usize = 1 << 20;

/// How long the client waits for something the listener is expected to do; generous, since the
/// wait ends as soon as it happens.
const EXPECTED_WITHIN: Duration = Duration::from_secs(30);

/// A frame type the client writes or looks for (RFC 9113 section 6).
const DATA: u8 = 0x0;
const HEADERS: u8 = 0x1;
const RST_STREAM: u8 = 0x3;
const SETTINGS: u8 = 0x4;
const PING: u8 = 0x6;
const GOAWAY: u8 = 0x7;

/// The SETTINGS flag that acknowledges the other side's settings (RFC 9113 section 6.5).
const ACK: u8 = 0x1;

/// The HEADERS flag that ends a header block (RFC 9113 section 6.2).
const END_HEADERS: u8 = 0x4;

/// The SETTINGS identifier of the header compression table (RFC 9113 section 6.5.2).
const HEADER_TABLE_SIZE: u16 = 0x1;

/// The error codes the listener ends streams and connections with (RFC 9113 section 7).
const STREAM_CLOSED: u32 = 0x5;
const ENHANCE_YOUR_CALM: u32 = 0xb;

/// The connection preface every HTTP/2 client sends first (RFC 9113 section 3.4).
const CLIENT_PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";

/// The length of every frame header (RFC 9113 section 4.1).
const FRAME_HEADER_BYTES: usize = 9;

/// A request head for the test service: `:method: POST` and `:scheme: http` as HPACK's indexed
/// static entries 3 and 6, then `:authority: node.test` and `:path: /nervix.test.Listener/Call` as
/// literal fields without indexing whose names are static entries 1 and 4 (RFC 7541 sections
/// 6.1 and 6.2.2 and Appendix A).
const REQUEST_HEAD: &[u8] = b"\x83\x86\x01\x09node.test\x04\x1a/nervix.test.Listener/Call";

/// The opaque data of the client's pings.
const CLIENT_PING: [u8; 8] = *b"scripted";

/// How the test service answers a call.
#[derive(Debug, Clone)]
enum Answer {
    /// Never, holding the request and leaving its body unread.
    Never,
    /// At once, with an empty response, dropping the request without reading its body, so the
    /// listener resets a call whose client is still sending.
    AtOnce,
    /// Never, dropping the request at once, so the call stays open with nothing reading its body.
    /// `dropped` is notified once the body is gone.
    StopsReading { dropped: Arc<Notify> },
}

/// The one service the test server serves.
#[derive(Debug, Clone)]
struct TestService(Answer);

impl NamedService for TestService {
    const NAME: &'static str = "nervix.test.Listener";
}

type Answering =
    Pin<Box<dyn Future<Output = Result<http::Response<Body>, Infallible>> + Send + 'static>>;

impl Service<http::Request<Body>> for TestService {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = Answering;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        match &self.0 {
            Answer::Never => Box::pin(async move {
                // The request, its body unread, lives as long as the call.
                let _request = request;
                pending().await
            }),
            Answer::AtOnce => {
                drop(request);
                Box::pin(ready(Ok(http::Response::new(Body::empty()))))
            }
            Answer::StopsReading { dropped } => {
                drop(request);
                dropped.notify_one();
                Box::pin(pending())
            }
        }
    }
}

/// The listener's server, built from `settings`, serving one connection whose other end it
/// returns, until the returned task is dropped.
fn serve(
    settings: ListenerSettings,
    answer: Answer,
) -> (
    AbortOnDropHandle<Result<(), tonic::transport::Error>>,
    tokio::io::DuplexStream,
) {
    let (client, server) = tokio::io::duplex(DUPLEX_BYTES);
    // One connection, then none, without ending the incoming stream, which would stop the server.
    let incoming = stream::once(ready(Ok::<_, std::io::Error>(server))).chain(stream::pending());
    let serving = grpc_builder(settings)
        .add_service(TestService(answer))
        .serve_with_incoming(incoming);
    (AbortOnDropHandle::new(spawn(serving)), client)
}

/// The listener's settings with the given overrides.
fn settings(overrides: ListenerOverrides) -> ListenerSettings {
    ListenerSettings::resolve(overrides).assured("the test overrides are valid listener settings")
}

/// One frame the client read: its RFC 9113 section 4.1 type, stream and payload.
struct Frame {
    kind: u8,
    stream: u32,
    payload: Vec<u8>,
}

impl Frame {
    /// The error code of a RST_STREAM or GOAWAY frame (RFC 9113 sections 6.4 and 6.8).
    fn error_code(&self) -> u32 {
        let code = match self.kind {
            RST_STREAM => self.payload.get(..4),
            GOAWAY => self.payload.get(4..8),
            other => panic!("a frame of type {other} carries no error code"),
        };
        let code = code.assured("the listener sends a complete RST_STREAM or GOAWAY frame");
        u32::from_be_bytes(code.try_into().assured("an error code is four bytes"))
    }
}

/// A client that writes and reads HTTP/2 frames itself. It writes only what these tests need, its
/// preface, SETTINGS and their acknowledgement, request heads, DATA frames and pings, and reads
/// every frame the listener sends.
struct ScriptedClient {
    stream: tokio::io::DuplexStream,
    /// The stream the next call opens: client streams are odd (RFC 9113 section 5.1.1).
    next_stream: u32,
}

impl ScriptedClient {
    /// Opens HTTP/2 on `stream` with empty SETTINGS, so that every setting of the client keeps its
    /// initial value, and acknowledges the listener's first SETTINGS, which it returns, each
    /// identifier with its value.
    async fn connect(stream: tokio::io::DuplexStream) -> (Self, BTreeMap<u16, u32>) {
        let mut client = Self {
            stream,
            next_stream: 1,
        };
        client
            .stream
            .write_all(CLIENT_PREFACE)
            .await
            .assured("the in-memory connection takes the client's preface");
        client.write_frame(SETTINGS, 0, 0, &[]).await;
        let settings = client.next(SETTINGS).await;
        // Each setting is a 16-bit identifier and a 32-bit value (RFC 9113 section 6.5.1).
        let (entries, partial) = settings.payload.as_chunks::<6>();
        assert!(
            partial.is_empty(),
            "a SETTINGS payload holds whole settings"
        );
        let mut values = BTreeMap::new();
        for [first, second, value @ ..] in entries {
            values.insert(
                u16::from_be_bytes([*first, *second]),
                u32::from_be_bytes(*value),
            );
        }
        client.write_frame(SETTINGS, ACK, 0, &[]).await;
        (client, values)
    }

    /// Opens a call whose request body stays open, and returns its stream.
    async fn open_call(&mut self) -> u32 {
        let stream = self.next_stream;
        self.next_stream = stream
            .checked_add(2)
            .assured("a test opens far fewer calls than HTTP/2 has streams");
        self.write_frame(HEADERS, END_HEADERS, stream, REQUEST_HEAD)
            .await;
        stream
    }

    /// Opens a call the listener answers at once and resets, since its body is still open, and
    /// returns its stream once the reset arrived.
    async fn reset_call(&mut self) -> u32 {
        let stream = self.open_call().await;
        loop {
            nervix_primitives::task::consume_budget().await;
            let reset = self.next(RST_STREAM).await;
            if reset.stream == stream {
                return stream;
            }
        }
    }

    /// Sends a DATA frame on `stream` after the listener reset the call it carried.
    async fn late_data(&mut self, stream: u32) {
        self.write_frame(DATA, 0, stream, b"late").await;
    }

    /// Whether the listener still serves the connection after every frame sent before: it
    /// acknowledges a ping sent now unless it ends the connection first, which it does with
    /// GOAWAY(ENHANCE_YOUR_CALM).
    async fn still_served(&mut self) -> bool {
        self.write_frame(PING, 0, 0, &CLIENT_PING).await;
        loop {
            nervix_primitives::task::consume_budget().await;
            let frame = self.read_frame().await;
            match frame.kind {
                PING if frame.payload == CLIENT_PING => return true,
                GOAWAY => {
                    assert_eq!(frame.error_code(), ENHANCE_YOUR_CALM);
                    return false;
                }
                _ => {}
            }
        }
    }

    /// How many DATA frames of `frame` the listener takes on the call on `stream` before it ends
    /// the connection, each sent once the listener has acknowledged everything before it.
    async fn frames_taken(&mut self, stream: u32, frame: &[u8], most: usize) -> usize {
        let sent = most
            .checked_add(1)
            .assured("a test sends far fewer frames than a usize counts");
        let taken = self.frames_served(stream, frame, sent).await;
        assert!(
            taken < sent,
            "the listener took more than {most} DATA frames without ending the connection"
        );
        taken
    }

    /// How many of `count` DATA frames of `frame` on the call on `stream` the listener takes before
    /// it ends the connection, each sent once it has acknowledged everything before it: all
    /// `count` when it keeps serving the connection.
    async fn frames_served(&mut self, stream: u32, frame: &[u8], count: usize) -> usize {
        for served in 0..count {
            nervix_primitives::task::consume_budget().await;
            self.write_frame(DATA, 0, stream, frame).await;
            if !self.still_served().await {
                return served;
            }
        }
        count
    }

    /// The streams the listener resets as closed, in order, up to and including `last`.
    async fn closed_resets_through(&mut self, last: u32) -> Vec<u32> {
        let mut streams = Vec::new();
        loop {
            nervix_primitives::task::consume_budget().await;
            let reset = self.next(RST_STREAM).await;
            assert_eq!(reset.error_code(), STREAM_CLOSED);
            streams.push(reset.stream);
            if reset.stream == last {
                return streams;
            }
        }
    }

    async fn write_frame(&mut self, kind: u8, flags: u8, stream: u32, payload: &[u8]) {
        let length = u32::try_from(payload.len())
            .assured("a scripted frame carries a few bytes")
            .to_be_bytes();
        let mut header = [0_u8; FRAME_HEADER_BYTES];
        header[..3].copy_from_slice(&length[1..]);
        header[3] = kind;
        header[4] = flags;
        header[5..].copy_from_slice(&stream.to_be_bytes());
        self.stream
            .write_all(&header)
            .await
            .assured("the in-memory connection takes the client's frames");
        self.stream
            .write_all(payload)
            .await
            .assured("the in-memory connection takes the client's frames");
    }

    async fn read_frame(&mut self) -> Frame {
        let mut header = [0_u8; FRAME_HEADER_BYTES];
        timeout(EXPECTED_WITHIN, self.stream.read_exact(&mut header))
            .await
            .assured("the listener sends its next frame within the deadline")
            .assured("the connection stays open until the listener's next frame");
        let length = u32::from_be_bytes([0, header[0], header[1], header[2]]);
        let mut payload = vec![0; usize::try_from(length).assured("a frame length fits usize")];
        self.stream
            .read_exact(&mut payload)
            .await
            .assured("the listener sends the whole frame");
        // The stream identifier's most significant bit is reserved (RFC 9113 section 4.1).
        let stream = u32::from_be_bytes([header[5], header[6], header[7], header[8]]) & 0x7fff_ffff;
        Frame {
            kind: header[3],
            stream,
            payload,
        }
    }

    /// The next frame of `kind`, past every other frame the listener sends meanwhile.
    async fn next(&mut self, kind: u8) -> Frame {
        loop {
            nervix_primitives::task::consume_budget().await;
            let frame = self.read_frame().await;
            if frame.kind == kind {
                return frame;
            }
        }
    }
}

/// A scripted client connected to the listener's server built from `overrides`.
async fn client_of(
    overrides: ListenerOverrides,
    answer: Answer,
) -> (
    ScriptedClient,
    AbortOnDropHandle<Result<(), tonic::transport::Error>>,
) {
    let (server, stream) = serve(settings(overrides), answer);
    let (client, _settings) = ScriptedClient::connect(stream).await;
    (client, server)
}

/// The listener advertises the header compression table every HTTP/2 connection starts with
/// rather than leaving it unsaid.
#[nervix_primitives::test]
async fn the_listener_advertises_the_initial_header_table() {
    let (_server, stream) = serve(ListenerSettings::default(), Answer::Never);
    let (_client, settings) = ScriptedClient::connect(stream).await;
    assert_eq!(settings.get(&HEADER_TABLE_SIZE), Some(&4_096));
}

/// How many DATA frames of `frame` a client may send on one call whose body the service never
/// reads, before the listener ends the connection.
async fn frames_an_unread_call_takes(overrides: ListenerOverrides, frame: &[u8]) -> usize {
    let (mut client, _server) = client_of(overrides, Answer::Never).await;
    let stream = client.open_call().await;
    client.frames_taken(stream, frame, 100_000).await
}

/// The framing overhead of small DATA frames the listener holds unread is bounded by the declared
/// share of its connection window: every one-byte frame counts 255 bytes, its shortfall from 256,
/// so a budget of `budget` bytes takes `budget / 255` of them and ends the connection with
/// GOAWAY(ENHANCE_YOUR_CALM) at the next. The share scales with the window it is a share of.
#[nervix_primitives::test]
async fn small_unread_data_frames_end_a_connection_beyond_the_declared_share_of_its_window() {
    assert_eq!(
        ListenerSettings::default().grpc_data_frame_budget_permille(),
        500
    );
    let narrow = |permille: u32, window: u64| ListenerOverrides {
        grpc_connection_window_bytes: Some(ByteUnit::Byte(window)),
        grpc_data_frame_budget_permille: Some(permille),
        ..ListenerOverrides::default()
    };
    // Half of 65,535 bytes is 32,767, which 128 frames' 32,640 bytes fit and 129 exceed.
    assert_eq!(
        frames_an_unread_call_takes(narrow(500, 65_535), b"x").await,
        128
    );
    // A tenth of the same window is 6,553 bytes: 25 frames.
    assert_eq!(
        frames_an_unread_call_takes(narrow(100, 65_535), b"x").await,
        25
    );
    // A tenth of twice the window is 13,107 bytes: 51 frames.
    assert_eq!(
        frames_an_unread_call_takes(narrow(100, 131_070), b"x").await,
        51
    );
}

/// One-byte DATA frames a client sends on a call whose frames the listener discards: forty times
/// as many as `discarding_listener`'s budget takes when each frame is held unread.
const DISCARDED_FRAMES: usize = 1_000;

/// A listener whose budget for small DATA frames is a tenth of a 65,535-byte connection window,
/// 6,553 bytes, which 25 one-byte frames held unread fit and a 26th exceeds. It remembers a call it
/// reset for longer than any test runs, so a frame for that call is discarded rather than answered.
fn discarding_listener() -> ListenerOverrides {
    ListenerOverrides {
        grpc_connection_window_bytes: Some(ByteUnit::Byte(65_535)),
        grpc_data_frame_budget_permille: Some(100),
        grpc_reset_stream_duration: Some(Duration::from_secs(60 * 60)),
        ..ListenerOverrides::default()
    }
}

/// The listener discards DATA frames that arrive for a call it reset, and they cost nothing of the
/// small DATA frame budget, which bounds only the frames it holds: however many arrive, the
/// connection stays open.
#[nervix_primitives::test]
async fn small_data_frames_for_a_reset_call_never_end_the_connection() {
    let (mut client, server) = client_of(discarding_listener(), Answer::AtOnce).await;
    let stream = client.reset_call().await;
    assert_eq!(
        client.frames_served(stream, b"x", DISCARDED_FRAMES).await,
        DISCARDED_FRAMES,
        "the listener ended the connection over frames it discarded"
    );
    drop(server);
}

/// The listener discards DATA frames for a call whose service stopped reading its body, and they
/// cost nothing of the small DATA frame budget: however many arrive, the connection stays open.
#[nervix_primitives::test]
async fn small_data_frames_for_a_call_nothing_reads_never_end_the_connection() {
    let dropped = Arc::new(Notify::new());
    let answer = Answer::StopsReading {
        dropped: Arc::clone(&dropped),
    };
    let (mut client, server) = client_of(discarding_listener(), answer).await;
    let stream = client.open_call().await;
    // Frames that arrive before the service drops the body are held, and count, until it does.
    dropped.notified().await;
    assert_eq!(
        client.frames_served(stream, b"x", DISCARDED_FRAMES).await,
        DISCARDED_FRAMES,
        "the listener ended the connection over frames it discarded"
    );
    drop(server);
}

/// A client may send each call one empty DATA frame that ends nothing when it opens and again
/// after each nonempty DATA frame, and the declared number of others over the connection's life;
/// the listener ends the connection with GOAWAY(ENHANCE_YOUR_CALM) at the next.
#[nervix_primitives::test]
async fn empty_data_frames_end_a_connection_beyond_the_declared_number() {
    assert_eq!(
        ListenerSettings::default().grpc_max_empty_data_frames(),
        100
    );
    assert_eq!(
        frames_an_unread_call_takes(ListenerOverrides::default(), b"").await,
        101
    );
    let declared = ListenerOverrides {
        grpc_max_empty_data_frames: Some(3),
        ..ListenerOverrides::default()
    };
    assert_eq!(frames_an_unread_call_takes(declared, b"").await, 4);
}

/// The listener remembers the declared number of calls it most recently reset: a frame for one of
/// them is ignored, and a frame for an earlier reset call, which a later one displaced, is answered
/// with RST_STREAM(STREAM_CLOSED), as for a stream the listener never heard of.
#[nervix_primitives::test]
async fn the_listener_remembers_the_declared_number_of_reset_calls() {
    assert_eq!(
        ListenerSettings::default().grpc_remembered_reset_streams(),
        50
    );
    let (mut client, server) = client_of(ListenerOverrides::default(), Answer::AtOnce).await;
    let mut reset = Vec::new();
    for _ in 0..51 {
        reset.push(client.reset_call().await);
    }
    let first_forgotten = reset[0];
    let oldest_remembered = reset[1];
    // A reset for the remembered call would come first: the listener resets in the order frames
    // arrive.
    client.late_data(oldest_remembered).await;
    client.late_data(first_forgotten).await;
    assert_eq!(
        client.closed_resets_through(first_forgotten).await,
        vec![first_forgotten]
    );
    drop(server);

    let declared = ListenerOverrides {
        grpc_remembered_reset_streams: Some(1),
        ..ListenerOverrides::default()
    };
    let (mut client, server) = client_of(declared, Answer::AtOnce).await;
    let forgotten = client.reset_call().await;
    let remembered = client.reset_call().await;
    client.late_data(remembered).await;
    client.late_data(forgotten).await;
    assert_eq!(
        client.closed_resets_through(forgotten).await,
        vec![forgotten]
    );
    drop(server);
}

/// The listener remembers a call it reset for the declared duration: within it a frame for the
/// call is ignored, and once it has passed the call is forgotten and the frame answered as for a
/// stream the listener never heard of.
///
/// h2 times this with the standard library's clock rather than the runtime's, so the expiry is
/// waited for in real time, with a duration far shorter than the wait.
#[nervix_primitives::test]
async fn the_listener_forgets_a_reset_call_after_the_declared_duration() {
    assert_eq!(
        ListenerSettings::default().grpc_reset_stream_duration(),
        Duration::from_secs(1)
    );
    // An hour outlasts the test. With one call remembered, a second reset call displaces the first,
    // which then marks where a reset for the second would have come.
    let lasting = ListenerOverrides {
        grpc_remembered_reset_streams: Some(1),
        grpc_reset_stream_duration: Some(Duration::from_secs(60 * 60)),
        ..ListenerOverrides::default()
    };
    let (mut client, server) = client_of(lasting, Answer::AtOnce).await;
    let forgotten = client.reset_call().await;
    let remembered = client.reset_call().await;
    client.late_data(remembered).await;
    client.late_data(forgotten).await;
    assert_eq!(
        client.closed_resets_through(forgotten).await,
        vec![forgotten]
    );
    drop(server);

    let brief = ListenerOverrides {
        grpc_reset_stream_duration: Some(Duration::from_millis(1)),
        ..ListenerOverrides::default()
    };
    let (mut client, server) = client_of(brief, Answer::AtOnce).await;
    let expired = client.reset_call().await;
    nervix_primitives::time::sleep(Duration::from_millis(50)).await;
    client.late_data(expired).await;
    assert_eq!(client.closed_resets_through(expired).await, vec![expired]);
    drop(server);
}
