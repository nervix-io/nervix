//! Small DATA frames a receiver has not taken and empty DATA frames that do not end their stream,
//! against the interconnect's HTTP/2 settings, and the DATA frames the frame writer sends one frame
//! in.
//!
//! Layer: test harness.
//! - **Owns.** The checks that a peer writing within HTTP/2 flow control keeps its connection to
//!   either end of a node-to-node connection open while that end leaves what it wrote unread or has
//!   stopped reading the stream, that either end closes its connection at the first empty DATA frame
//!   a peer sends beyond a stream's allowance, and the checks of how many DATA frames carry one
//!   frame.
//! - **Depends on.** The frame writer, both ends' HTTP/2 configuration, the transport test fixture,
//!   execution reservations, HTTP/2 and permitted in-memory I/O.
//! - **Must not know.** What the frames carry, or why a receiver stops reading.

use std::time::Duration;

use bytes::Bytes;
use h2::{Ping, PingPong, client, server};
use http::{Request, Response};
use nervix_execution::{Executor, MemoryClass};
use nervix_primitives::{sync::oneshot, task::spawn, time::timeout};
use nervix_recovery::Discarded as _;

use super::*;
use crate::TransportOptions;

/// The encoded size of a client consumer's delivery chunk frame at the smallest relay batch bound a
/// node accepts on this build: one byte of the delivery beside the frame's envelope.
const SMALLEST_DELIVERY_CHUNK_FRAME: usize = 144;

/// What the in-memory pipe between two test connections holds, so a writer rarely waits on it.
const PIPE_BYTES: usize = 64 * 1024;

/// How long a failed check waits for the receiving end to report how its connection ended.
const FAILURE_REPORT_WAIT: Duration = Duration::from_secs(10);

/// The byte every test frame carries.
const FRAME_BYTE: u8 = 0x5a;

/// What a receiving end does with the one stream it is sent.
#[derive(Clone, Copy, Debug)]
enum Reading {
    /// It leaves every DATA frame unread until the test lets it read, then reads them all.
    Held,
    /// It stops reading the stream at once, so its HTTP/2 layer discards what arrives, while the
    /// stream stays open for its other direction.
    Stopped,
}

fn frames_request() -> Request<()> {
    Request::builder()
        .uri("https://localhost/frames")
        .body(())
        .expect("the test request is valid")
}

/// Every byte of `body`, releasing each DATA frame's credit as it is read.
async fn read_all(mut body: RecvStream) -> Result<Vec<u8>, h2::Error> {
    let mut bytes = Vec::new();
    while let Some(chunk) = body.data().await {
        nervix_primitives::task::consume_budget().await;
        let chunk = chunk?;
        body.flow_control().release_capacity(chunk.len())?;
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

/// Accept one request on a connection set up as the interconnect sets up the connections it
/// accepts, and report it once the request's body is held or dropped as `reading` says. The
/// connection is driven meanwhile, so every DATA frame that arrives waits in the receive buffer or
/// is discarded until the test lets a held receiver read.
async fn accepting_receiver(
    io: tokio::io::DuplexStream,
    options: TransportOptions,
    reading: Reading,
    accepted: oneshot::Sender<()>,
    may_read: oneshot::Receiver<()>,
) -> Result<Vec<u8>, h2::Error> {
    let mut builder = server::Builder::new();
    super::super::configure_server_builder(
        &mut builder,
        &options,
        super::super::stream_slots::RELAY_STREAMS_PER_CONNECTION,
    )
    .expect("the default transport options configure an accepting connection");
    let mut connection = builder.handshake::<_, Bytes>(io).await?;
    let (request, _respond) = connection
        .accept()
        .await
        .expect("the test opens one request")?;
    let body = request.into_body();
    let held = match reading {
        Reading::Held => Some(body),
        Reading::Stopped => {
            drop(body);
            None
        }
    };
    accepted
        .send(())
        .discarded("the test waits for the receiver to accept before it writes");
    let read_once_allowed = async {
        may_read
            .await
            .discarded("the test lets the receiver read once it checked the connection");
        match held {
            Some(body) => read_all(body).await,
            None => Ok(Vec::new()),
        }
    };
    tokio::pin!(read_once_allowed);
    nervix_primitives::select! {
        read = &mut read_once_allowed => read,
        closed = poll_fn(|context| connection.poll_closed(context)) => {
            closed?;
            Err(h2::Reason::CANCEL.into())
        }
    }
}

/// Wait until `stream` has room for one more byte. Every test writer lets HTTP/2 buffer at most one
/// of the DATA frames it writes (`max_send_buffer_size`), so room for one more byte means it buffers
/// none: everything written on the stream has gone to the connection, and a ping the connection
/// sends next follows it on the wire.
async fn handed_over(stream: &mut SendStream<Bytes>) -> Result<(), h2::Error> {
    stream.reserve_capacity(1);
    while stream.capacity() == 0 {
        nervix_primitives::task::consume_budget().await;
        let Some(capacity) = poll_fn(|context| stream.poll_capacity(context)).await else {
            return Err(h2::Reason::STREAM_CLOSED.into());
        };
        capacity?;
    }
    Ok(())
}

/// Write `frames` one-byte DATA frames on `stream`, the most frames flow control lets a peer split
/// that many bytes into, each handed to the connection before the next is written.
async fn write_one_byte_frames(
    stream: &mut SendStream<Bytes>,
    frames: usize,
) -> Result<(), h2::Error> {
    for _ in 0..frames {
        nervix_primitives::task::consume_budget().await;
        handed_over(stream).await?;
        stream.send_data(Bytes::from_static(&[FRAME_BYTE]), false)?;
    }
    handed_over(stream).await
}

/// A client consumer's delivery at the smallest relay batch bound crosses as one small frame per
/// byte. A serving node that falls behind leaves those frames in its receive buffer, and a slow
/// reader on a live peer costs time only: the connection stays open however many of them wait
/// within the stream's window, and every byte arrives once the reader takes them.
#[nervix_primitives::test]
async fn smallest_chunk_frames_that_fill_a_stream_window_unread_keep_the_connection_open() {
    let options = TransportOptions::default();
    let window: usize = options.initial_stream_window_bytes.arch_into();
    let frame_bytes = FRAME_HEADER_BYTES
        .checked_add(SMALLEST_DELIVERY_CHUNK_FRAME)
        .assured("a small frame and its length prefix fit usize");
    // As many frames as fit beside the byte the last hand-over check needs room for.
    let frames = window
        .checked_sub(1)
        .assured("a stream window holds at least one byte")
        .checked_div(frame_bytes)
        .assured("a frame has a positive size");
    let (client_io, server_io) = tokio::io::duplex(PIPE_BYTES);
    let (accepted, has_accepted) = oneshot::channel();
    let (read, may_read) = oneshot::channel::<()>();
    let receiver = spawn(accepting_receiver(
        server_io,
        options,
        Reading::Held,
        accepted,
        may_read,
    ));
    let mut builder = client::Builder::new();
    builder.max_send_buffer_size(frame_bytes);
    let (mut client, mut connection) = builder
        .handshake::<_, Bytes>(client_io)
        .await
        .expect("the test HTTP/2 client handshakes");
    let mut ping_pong = connection
        .ping_pong()
        .expect("a newly handshaken HTTP/2 connection has not lent out its ping handle");
    let driver = spawn(connection);
    client = client.ready().await.expect("the test client is ready");
    let (_response, stream) = client
        .send_request(frames_request(), false)
        .expect("the test opens one frame stream");
    has_accepted
        .await
        .expect("the receiver accepts the stream before the test writes");
    let executor = Executor::default();
    let mut writer = FrameWriter::new(stream);
    for sent in 0..frames {
        let reservation = executor
            .reserve(
                MemoryClass::Commands,
                SMALLEST_DELIVERY_CHUNK_FRAME.arch_into(),
            )
            .await
            .expect("one small frame fits its memory class");
        let result = writer
            .send_frame(
                ChargedBytes::from_owned(
                    vec![FRAME_BYTE; SMALLEST_DELIVERY_CHUNK_FRAME],
                    reservation,
                ),
                false,
            )
            .await;
        if let Err(error) = result {
            let received = timeout(FAILURE_REPORT_WAIT, receiver).await;
            panic!(
                "frame {sent} of {frames} fits the stream's window, yet the connection closed \
                 while the receiver left the frames unread: {error:?}; the receiver ended with \
                 {received:?}"
            );
        }
    }
    handed_over(&mut writer.stream)
        .await
        .expect("the written frames leave the writer");
    // The receiver answers the ping only once it has taken every frame written before it off the
    // connection, so every frame above now waits unread in its receive buffer.
    let pong = ping_pong.ping(Ping::opaque()).await;
    assert!(
        pong.is_ok(),
        "the receiver keeps the connection open while {frames} small frames wait unread: {pong:?}"
    );
    writer.finish().expect("the written frames half-close");
    read.send(())
        .discarded("the receiver waits for the test to let it read");
    let observed = receiver
        .await
        .expect("the receiver task joins")
        .expect("the receiver reads every frame once it reads");
    let expected = frames
        .checked_mul(frame_bytes)
        .assured("the frames fit one stream window");
    assert_eq!(observed.len(), expected, "every written byte arrives");
    driver.abort();
    driver
        .await
        .discarded("the test ended the connection it no longer drives");
}

/// One byte per DATA frame is the most frames HTTP/2 flow control lets a peer send. An end that
/// accepted a connection holds every one a stream's window admits unread, and its connection stays
/// open: flow control alone bounds what it holds, and a slow reader on a live peer costs time only.
#[nervix_primitives::test]
async fn one_byte_frames_that_fill_a_stream_window_unread_keep_an_accepted_connection_open() {
    one_byte_frames_keep_an_accepted_connection_open(Reading::Held).await;
}

/// An end that accepted a connection and stopped reading one of its streams has its HTTP/2 layer
/// discard what still arrives on that stream. Its connection stays open however many small frames
/// it discards.
#[nervix_primitives::test]
async fn one_byte_frames_on_a_stream_an_accepting_end_stopped_reading_keep_its_connection_open() {
    one_byte_frames_keep_an_accepted_connection_open(Reading::Stopped).await;
}

async fn one_byte_frames_keep_an_accepted_connection_open(reading: Reading) {
    let options = TransportOptions::default();
    let window: usize = options.initial_stream_window_bytes.arch_into();
    // Every byte of the window but the one the last hand-over check needs room for.
    let frames = window
        .checked_sub(1)
        .assured("a stream window holds at least one byte");
    let (client_io, server_io) = tokio::io::duplex(PIPE_BYTES);
    let (accepted, has_accepted) = oneshot::channel();
    let (read, may_read) = oneshot::channel::<()>();
    let receiver = spawn(accepting_receiver(
        server_io, options, reading, accepted, may_read,
    ));
    let mut builder = client::Builder::new();
    builder.max_send_buffer_size(1);
    let (mut client, mut connection) = builder
        .handshake::<_, Bytes>(client_io)
        .await
        .expect("the test HTTP/2 client handshakes");
    let mut ping_pong = connection
        .ping_pong()
        .expect("a newly handshaken HTTP/2 connection has not lent out its ping handle");
    let driver = spawn(connection);
    client = client.ready().await.expect("the test client is ready");
    let (_response, mut stream) = client
        .send_request(frames_request(), false)
        .expect("the test opens one frame stream");
    has_accepted
        .await
        .expect("the receiver accepts the stream before the test writes");
    let written = write_one_byte_frames(&mut stream, frames).await;
    // The receiver answers the ping only once it has taken every frame written before it off the
    // connection.
    let pong = match written {
        Ok(()) => ping_pong.ping(Ping::opaque()).await.map(drop),
        Err(error) => Err(error),
    };
    if let Err(error) = pong {
        let received = timeout(FAILURE_REPORT_WAIT, receiver).await;
        panic!(
            "{frames} one-byte frames fit the stream's window, yet the accepting end closed its \
             connection while its reading was {reading:?}: {error:?}; it ended with {received:?}"
        );
    }
    stream
        .send_data(Bytes::new(), true)
        .expect("the written frames end their stream");
    read.send(())
        .discarded("the receiver waits for the test to let it read");
    let observed = receiver
        .await
        .expect("the receiver task joins")
        .expect("the receiver keeps its connection open until it is done");
    let expected = match reading {
        Reading::Held => frames,
        Reading::Stopped => 0,
    };
    assert_eq!(
        observed.len(),
        expected,
        "a held receiver reads every written byte"
    );
    driver.abort();
    driver
        .await
        .discarded("the test ended the connection it no longer drives");
}

/// The peer a dialing end opened its stream to. Once the test lets it, it answers with `frames`
/// one-byte DATA frames, each handed to the connection before the next, pings the dialing end,
/// which answers only once it has taken every frame before the ping off the connection, and ends
/// the stream.
async fn one_byte_answerer(
    io: tokio::io::DuplexStream,
    frames: usize,
    may_write: oneshot::Receiver<()>,
) -> Result<(), h2::Error> {
    let mut builder = server::Builder::new();
    builder.max_send_buffer_size(1);
    let mut connection = builder.handshake::<_, Bytes>(io).await?;
    let (_request, mut respond) = connection
        .accept()
        .await
        .expect("the test opens one request")?;
    let mut ping_pong = connection
        .ping_pong()
        .expect("an accepted HTTP/2 connection has not lent out its ping handle");
    // Drives the connection for as long as the dialing end keeps it, past this answer: dropping the
    // handle when the answer ends leaves the task running.
    let _driver = spawn(async move { poll_fn(|context| connection.poll_closed(context)).await });
    let mut stream = respond.send_response(Response::new(()), false)?;
    may_write
        .await
        .discarded("the test lets the answerer write once the dialing end read or stopped");
    write_one_byte_frames(&mut stream, frames).await?;
    ping_pong.ping(Ping::opaque()).await?;
    stream.send_data(Bytes::new(), true)
}

/// A dialing end, set up as the interconnect sets up the connections it dials for a pool class,
/// opens one stream, holds or drops the answer's body as `reading` says, and lets its peer write
/// the answer as one-byte DATA frames that fill all but one byte of the stream's window.
async fn one_byte_frames_keep_a_dialed_connection_open(reading: Reading) {
    let transports = crate::tests::bound_transports_with_options(TransportOptions::default()).await;
    let state = &transports.transport_a.inner;
    let class = PoolClass::Relay;
    let window: usize = state.receive_windows(class).stream.arch_into();
    // Every byte of the window but the one the last hand-over check needs room for.
    let frames = window
        .checked_sub(1)
        .assured("a stream window holds at least one byte");
    let (client_io, server_io) = tokio::io::duplex(PIPE_BYTES);
    let (write, may_write) = oneshot::channel::<()>();
    let answerer = spawn(one_byte_answerer(server_io, frames, may_write));
    let mut builder = client::Builder::new();
    super::super::configure_client_builder(&mut builder, state, class)
        .expect("the default transport options configure a dialing connection");
    let (mut client, connection) = builder
        .handshake::<_, Bytes>(client_io)
        .await
        .expect("the dialing end handshakes");
    let driver = spawn(connection);
    client = client.ready().await.expect("the dialing end is ready");
    let (response, _request) = client
        .send_request(frames_request(), false)
        .expect("the dialing end opens one stream");
    let body = response
        .await
        .expect("the peer answers the stream")
        .into_body();
    let held = match reading {
        Reading::Held => Some(body),
        Reading::Stopped => {
            drop(body);
            None
        }
    };
    write
        .send(())
        .discarded("the answerer waits for the test to let it write");
    let answered = answerer.await.expect("the answering task joins");
    if let Err(error) = answered {
        let closed = timeout(FAILURE_REPORT_WAIT, driver).await;
        panic!(
            "{frames} one-byte frames fit the stream's window, yet the dialing end closed its \
             connection while its reading was {reading:?}: {error:?}; its connection ended with \
             {closed:?}"
        );
    }
    if let Some(body) = held {
        let observed = read_all(body)
            .await
            .expect("the dialing end reads every frame once it reads");
        assert_eq!(observed.len(), frames, "every written byte arrives");
    }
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

/// The end that dialed a connection holds every one-byte frame a stream's window admits unread, and
/// its connection stays open.
#[nervix_primitives::test]
async fn one_byte_frames_that_fill_a_stream_window_unread_keep_a_dialed_connection_open() {
    one_byte_frames_keep_a_dialed_connection_open(Reading::Held).await;
}

/// The end that dialed a connection and stopped reading one of its streams has its HTTP/2 layer
/// discard what still arrives on that stream. Its connection stays open however many small frames
/// it discards.
#[nervix_primitives::test]
async fn one_byte_frames_on_a_stream_a_dialing_end_stopped_reading_keep_its_connection_open() {
    one_byte_frames_keep_a_dialed_connection_open(Reading::Stopped).await;
}

/// Write `empty_frames` empty DATA frames that do not end `stream`, then one byte, which gives the
/// stream back h2's allowance of one empty DATA frame, and ping the receiving end once all of them
/// have left for the connection. The receiving end answers only once it has taken them off the
/// connection, so an answer means it kept the connection open after them.
async fn ping_after_empty_frames(
    stream: &mut SendStream<Bytes>,
    ping_pong: &mut PingPong,
    empty_frames: usize,
) -> Result<(), h2::Error> {
    for _ in 0..empty_frames {
        nervix_primitives::task::consume_budget().await;
        stream.send_data(Bytes::new(), false)?;
    }
    write_one_byte_frames(stream, 1).await?;
    ping_pong.ping(Ping::opaque()).await.map(drop)
}

/// `ended` is how an end closed its connection on taking a peer's frames for excessive load: with
/// a GOAWAY of its own, `ENHANCE_YOUR_CALM`.
fn assert_closed_for_excessive_load(ended: &h2::Error) {
    assert!(
        ended.is_go_away()
            && ended.is_library()
            && ended.reason() == Some(h2::Reason::ENHANCE_YOUR_CALM),
        "the end closes its connection with its own GOAWAY, ENHANCE_YOUR_CALM: {ended:?}"
    );
}

/// No node sends an empty DATA frame that does not end its stream, so a peer that sends one beyond
/// what h2 lets each stream send uncounted, one when the stream opens and one again after each
/// nonempty DATA frame, breaks the interconnect's framing. The end that accepted the connection
/// keeps it open while the allowance covers such frames and closes it with `ENHANCE_YOUR_CALM` at
/// the first one beyond it.
#[nervix_primitives::test]
async fn an_empty_data_frame_beyond_a_streams_allowance_closes_an_accepted_connection() {
    let (client_io, server_io) = tokio::io::duplex(PIPE_BYTES);
    let (accepted, has_accepted) = oneshot::channel();
    // Kept until the test ends, so the receiver holds what arrives rather than reading it.
    let (_read, may_read) = oneshot::channel::<()>();
    let receiver = spawn(accepting_receiver(
        server_io,
        TransportOptions::default(),
        Reading::Held,
        accepted,
        may_read,
    ));
    let mut builder = client::Builder::new();
    builder.max_send_buffer_size(1);
    let (mut client, mut connection) = builder
        .handshake::<_, Bytes>(client_io)
        .await
        .expect("the test HTTP/2 client handshakes");
    let mut ping_pong = connection
        .ping_pong()
        .expect("a newly handshaken HTTP/2 connection has not lent out its ping handle");
    let driver = spawn(connection);
    client = client.ready().await.expect("the test client is ready");
    let (_response, mut stream) = client
        .send_request(frames_request(), false)
        .expect("the test opens one frame stream");
    has_accepted
        .await
        .expect("the receiver accepts the stream before the test writes");
    if let Err(error) = ping_after_empty_frames(&mut stream, &mut ping_pong, 1).await {
        let received = timeout(FAILURE_REPORT_WAIT, receiver).await;
        panic!(
            "the stream's allowance covers the empty frame it opens with, yet the accepting end \
             closed its connection: {error:?}; it ended with {received:?}"
        );
    }
    // The byte gave the allowance back, so it covers the first of these two empty frames.
    let beyond = ping_after_empty_frames(&mut stream, &mut ping_pong, 2).await;
    assert!(
        beyond.is_err(),
        "the accepting end keeps its connection open after an empty DATA frame beyond the \
         stream's allowance"
    );
    let ended = receiver
        .await
        .expect("the receiver task joins")
        .expect_err("the accepting end closes its connection");
    assert_closed_for_excessive_load(&ended);
    driver.abort();
    driver
        .await
        .discarded("the test ended the connection it no longer drives");
}

/// The peer a dialing end opened its stream to. Once the test lets it, it answers the stream with
/// an empty DATA frame the stream's allowance covers, then a byte, and pings; then with two empty
/// frames, the first covered by the allowance the byte gave back and the second beyond it, a byte
/// and a ping. The first ping is its result, the second the value it returns.
async fn empty_frame_answerer(
    io: tokio::io::DuplexStream,
    may_write: oneshot::Receiver<()>,
) -> Result<Result<(), h2::Error>, h2::Error> {
    let mut builder = server::Builder::new();
    builder.max_send_buffer_size(1);
    let mut connection = builder.handshake::<_, Bytes>(io).await?;
    let (_request, mut respond) = connection
        .accept()
        .await
        .expect("the test opens one request")?;
    let mut ping_pong = connection
        .ping_pong()
        .expect("an accepted HTTP/2 connection has not lent out its ping handle");
    // Drives the connection for as long as the dialing end keeps it, past this answer: dropping the
    // handle when the answer ends leaves the task running.
    let _driver = spawn(async move { poll_fn(|context| connection.poll_closed(context)).await });
    let mut stream = respond.send_response(Response::new(()), false)?;
    may_write
        .await
        .discarded("the test lets the answerer write once the dialing end holds the answer");
    ping_after_empty_frames(&mut stream, &mut ping_pong, 1).await?;
    Ok(ping_after_empty_frames(&mut stream, &mut ping_pong, 2).await)
}

/// The end that dialed a connection keeps it open while a stream's allowance covers the empty DATA
/// frames without END_STREAM its peer sends, and closes it with `ENHANCE_YOUR_CALM` at the first
/// one beyond the allowance.
#[nervix_primitives::test]
async fn an_empty_data_frame_beyond_a_streams_allowance_closes_a_dialed_connection() {
    let transports = crate::tests::bound_transports_with_options(TransportOptions::default()).await;
    let state = &transports.transport_a.inner;
    let (client_io, server_io) = tokio::io::duplex(PIPE_BYTES);
    let (write, may_write) = oneshot::channel::<()>();
    let answerer = spawn(empty_frame_answerer(server_io, may_write));
    let mut builder = client::Builder::new();
    super::super::configure_client_builder(&mut builder, state, PoolClass::Relay)
        .expect("the default transport options configure a dialing connection");
    let (mut client, connection) = builder
        .handshake::<_, Bytes>(client_io)
        .await
        .expect("the dialing end handshakes");
    let driver = spawn(connection);
    client = client.ready().await.expect("the dialing end is ready");
    let (response, _request) = client
        .send_request(frames_request(), false)
        .expect("the dialing end opens one stream");
    // Held until the test ends, so the answer's frames reach a stream the dialing end still reads.
    let _body = response
        .await
        .expect("the peer answers the stream")
        .into_body();
    write
        .send(())
        .discarded("the answerer waits for the test to let it write");
    let beyond = match answerer.await.expect("the answering task joins") {
        Ok(beyond) => beyond,
        Err(error) => {
            let closed = timeout(FAILURE_REPORT_WAIT, driver).await;
            panic!(
                "the stream's allowance covers the empty frame its answer starts with, yet the \
                 dialing end closed its connection: {error:?}; its connection ended with \
                 {closed:?}"
            );
        }
    };
    assert!(
        beyond.is_err(),
        "the dialing end keeps its connection open after an empty DATA frame beyond the stream's \
         allowance"
    );
    let ended = driver
        .await
        .expect("the dialing end's connection task joins")
        .expect_err("the dialing end closes its connection");
    assert_closed_for_excessive_load(&ended);
    transports
        .transport_a
        .shutdown(crate::test_teardown_ceiling())
        .await;
    transports
        .transport_b
        .shutdown(crate::test_teardown_ceiling())
        .await;
}

/// Each DATA frame's length, in the order a reader takes them off the one stream it accepts, until
/// the writer ends the stream. Its windows hold everything a test writes, so flow control splits no
/// frame.
async fn data_frame_lengths(io: tokio::io::DuplexStream) -> Result<Vec<usize>, h2::Error> {
    let mut connection = server::handshake(io).await?;
    let (request, _respond) = connection
        .accept()
        .await
        .expect("the test opens one request")?;
    let reading = async {
        let mut body = request.into_body();
        let mut lengths = Vec::new();
        while let Some(chunk) = body.data().await {
            nervix_primitives::task::consume_budget().await;
            let chunk = chunk?;
            body.flow_control().release_capacity(chunk.len())?;
            // The DATA frame that only ends the stream carries no bytes.
            if !chunk.is_empty() {
                lengths.push(chunk.len());
            }
        }
        Ok::<_, h2::Error>(lengths)
    };
    tokio::pin!(reading);
    nervix_primitives::select! {
        lengths = &mut reading => lengths,
        closed = poll_fn(|context| connection.poll_closed(context)) => {
            closed?;
            Err(h2::Reason::CANCEL.into())
        }
    }
}

/// A frame of `size` bytes under a charge for exactly them.
async fn charged_frame(executor: &Executor, size: usize) -> ChargedBytes {
    let reservation = executor
        .reserve(MemoryClass::Commands, size.arch_into())
        .await
        .expect("a test frame fits its memory class");
    ChargedBytes::from_owned(vec![FRAME_BYTE; size], reservation)
}

/// Write `frames` with the interconnect's frame writer, the last of them ending the stream, and
/// return the length of each DATA frame the reader took off the stream. The connection and the
/// writer are gone when this returns, so nothing of theirs holds a frame's charge.
async fn written_data_frames(frames: Vec<ChargedBytes>) -> Vec<usize> {
    let (client_io, server_io) = tokio::io::duplex(PIPE_BYTES);
    let reader = spawn(data_frame_lengths(server_io));
    let (mut client, connection) = client::handshake(client_io)
        .await
        .expect("the test HTTP/2 client handshakes");
    let driver = spawn(connection);
    client = client.ready().await.expect("the test client is ready");
    let (_response, stream) = client
        .send_request(frames_request(), false)
        .expect("the test opens one frame stream");
    let mut writer = FrameWriter::new(stream);
    let last = frames
        .len()
        .checked_sub(1)
        .assured("a test writes at least one frame");
    for (index, frame) in frames.into_iter().enumerate() {
        writer
            .send_frame(frame, index == last)
            .await
            .expect("the reader takes every frame");
    }
    let lengths = reader
        .await
        .expect("the reader task joins")
        .expect("the reader takes every DATA frame");
    drop(writer);
    driver.abort();
    driver
        .await
        .discarded("the test ended the connection it no longer drives");
    lengths
}

/// What the reader sees of frames of `sizes` that each cross with their length prefix in one DATA
/// frame.
fn one_data_frame_each(sizes: &[usize]) -> Vec<usize> {
    sizes
        .iter()
        .map(|size| {
            size.checked_add(FRAME_HEADER_BYTES)
                .assured("a test frame and its prefix fit usize")
        })
        .collect()
}

/// A frame that fits one DATA frame beside its length prefix crosses in exactly one, the prefix
/// first, so a small frame costs both nodes one DATA frame rather than two, and a frame that ends
/// the stream ends it in that same DATA frame. Its charge covers it until it is sent.
#[nervix_primitives::test]
async fn a_frame_that_fits_one_data_frame_crosses_in_one_with_its_length_prefix() {
    let executor = Executor::default();
    let largest = BODY_CHUNK_BYTES
        .checked_sub(FRAME_HEADER_BYTES)
        .assured("a body chunk holds a length prefix");
    let sizes = [0, 1, SMALLEST_DELIVERY_CHUNK_FRAME, largest];
    let mut frames = Vec::with_capacity(sizes.len());
    for size in sizes {
        frames.push(charged_frame(&executor, size).await);
    }
    let lengths = written_data_frames(frames).await;
    assert_eq!(lengths, one_data_frame_each(&sizes));
    assert_eq!(
        executor.memory(MemoryClass::Commands).reserved_bytes,
        0,
        "a sent frame gives its charge back"
    );
}

/// A frame larger than one DATA frame beside its prefix sends the prefix in a DATA frame of its own
/// and its bytes, without copying them, in DATA frames of at most one body chunk.
#[nervix_primitives::test]
async fn a_frame_larger_than_one_data_frame_sends_its_length_prefix_first() {
    let executor = Executor::default();
    let just_over = BODY_CHUNK_BYTES
        .checked_sub(FRAME_HEADER_BYTES)
        .and_then(|largest| largest.checked_add(1))
        .assured("a body chunk holds a length prefix");
    let several = BODY_CHUNK_BYTES
        .checked_mul(2)
        .and_then(|chunks| chunks.checked_add(1))
        .assured("two body chunks fit usize");
    let frames = vec![
        charged_frame(&executor, just_over).await,
        charged_frame(&executor, several).await,
    ];
    let lengths = written_data_frames(frames).await;
    assert_eq!(
        lengths,
        vec![
            FRAME_HEADER_BYTES,
            just_over,
            FRAME_HEADER_BYTES,
            BODY_CHUNK_BYTES,
            BODY_CHUNK_BYTES,
            1,
        ]
    );
    assert_eq!(
        executor.memory(MemoryClass::Commands).reserved_bytes,
        0,
        "a sent frame gives its charge back"
    );
}

/// A frame whose bytes another holder shares is sent without copying them: its prefix travels in a
/// DATA frame of its own, and the other holder keeps the bytes and their charge unchanged.
#[nervix_primitives::test]
async fn a_frame_another_holder_shares_sends_its_length_prefix_first() {
    let executor = Executor::default();
    let frame = charged_frame(&executor, SMALLEST_DELIVERY_CHUNK_FRAME).await;
    let kept = frame.clone();
    let lengths = written_data_frames(vec![frame]).await;
    assert_eq!(
        lengths,
        vec![FRAME_HEADER_BYTES, SMALLEST_DELIVERY_CHUNK_FRAME]
    );
    assert_eq!(&*kept, &[FRAME_BYTE; SMALLEST_DELIVERY_CHUNK_FRAME][..]);
    assert_eq!(
        executor.memory(MemoryClass::Commands).reserved_bytes,
        u64::try_from(SMALLEST_DELIVERY_CHUNK_FRAME).assured("a test frame's size fits u64"),
        "the other holder keeps the frame's charge"
    );
    drop(kept);
    assert_eq!(executor.memory(MemoryClass::Commands).reserved_bytes, 0);
}

/// A small frame prepared with [`FrameWriter::prepare_frame`] keeps its length prefix inline even
/// when cloned for resend after a stream break, so each send still crosses in one DATA frame
/// instead of two.
#[nervix_primitives::test]
async fn a_prepared_frame_shared_for_resend_still_crosses_in_one_data_frame() {
    let executor = Executor::default();
    let prepared =
        FrameWriter::prepare_frame(charged_frame(&executor, SMALLEST_DELIVERY_CHUNK_FRAME).await)
            .expect("small frame prepares cleanly");
    let kept = prepared.clone();

    let (client_io, server_io) = tokio::io::duplex(PIPE_BYTES);
    let reader = spawn(data_frame_lengths(server_io));
    let (mut client, connection) = client::Builder::new()
        .handshake::<_, Bytes>(client_io)
        .await
        .expect("the test HTTP/2 client handshakes");
    let driver = spawn(connection);
    client = client.ready().await.expect("the test client is ready");
    let (_response, stream) = client
        .send_request(frames_request(), false)
        .expect("the test opens one frame stream");
    let mut writer = FrameWriter::new(stream);
    writer
        .send_prepared(prepared, true)
        .await
        .expect("the reader takes the prepared frame");
    let lengths = reader
        .await
        .expect("the reader task joins")
        .expect("the reader takes every DATA frame");
    drop(writer);
    driver.abort();
    driver
        .await
        .discarded("the test ended the connection it no longer drives");

    assert_eq!(
        lengths,
        one_data_frame_each(&[SMALLEST_DELIVERY_CHUNK_FRAME])
    );
    assert_eq!(
        executor.memory(MemoryClass::Commands).reserved_bytes,
        u64::try_from(SMALLEST_DELIVERY_CHUNK_FRAME).assured("a test frame's size fits u64"),
        "the retained resend handle keeps the frame's charge"
    );
    drop(kept);
    assert_eq!(executor.memory(MemoryClass::Commands).reserved_bytes, 0);
}
