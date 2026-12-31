//! Syslog stream framing qualification.
//!
//! Layer: test harness.
//! - **Owns.** RFC 6587 frames and failures at every read boundary, the read cursor and its single
//!   compaction per read, the property that framing does not depend on how reads split a stream,
//!   the connection handoff and listener lifecycle that retain frames and established connections,
//!   the deadlines of an accepted connection, and the oversized datagram a listener drops.
//! - **Depends on.** The production stream frame decoder, connection reader, TLS acceptance and UDP
//!   listener, the scripted host handle an ingestor is opened and resumed with, the execution
//!   clock's paused test mode, and a generated TLS server identity.
//! - **Must not know.** Codecs, runtime collectors or graph placement.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{
    collections::{BTreeSet, VecDeque},
    future::{Future as _, poll_fn},
    net::SocketAddr,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use nervix_connector::{ClientConfigKey, DeadlineElapsed};
use nervix_models::IngestorEntityCapabilities;
use nervix_primitives::time::Instant;
use nonzero_ext::nonzero;
use tokio::io::{AsyncWriteExt as _, DuplexStream, ReadBuf};

use super::*;

/// The frames a whole stream produced, and how the stream ended.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Framing {
    frames: Vec<Vec<u8>>,
    ending: Ending,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Ending {
    /// Every byte belonged to a complete frame.
    Clean,
    /// The stream ended inside a frame.
    Incomplete,
    /// Framing failed.
    Failed(FrameFailure),
}

/// A framing failure with the values it reports.
#[derive(Debug, Clone, PartialEq, Eq)]
enum FrameFailure {
    MalformedOctetCount,
    InvalidOctetCount,
    OversizedOctetCount { length: usize },
    OversizedNonTransparentFrame,
    OversizedBufferedFrame,
    NonOctetFrame,
}

impl FrameFailure {
    fn of(error: &Report<SyslogFrameError>) -> Self {
        match error.current_context() {
            SyslogFrameError::MalformedOctetCount => Self::MalformedOctetCount,
            SyslogFrameError::InvalidOctetCount { .. } => Self::InvalidOctetCount,
            SyslogFrameError::OversizedOctetCount { length, .. } => {
                Self::OversizedOctetCount { length: *length }
            }
            SyslogFrameError::OversizedNonTransparentFrame { .. } => {
                Self::OversizedNonTransparentFrame
            }
            SyslogFrameError::OversizedBufferedFrame { .. } => Self::OversizedBufferedFrame,
            SyslogFrameError::NonOctetFrame => Self::NonOctetFrame,
        }
    }
}

/// Appends the start of `bytes` through the decoder's read buffer, as one read does, and answers
/// how many bytes the read took.
fn read_into(decoder: &mut StreamFrameDecoder, bytes: &[u8]) -> Result<usize, FrameFailure> {
    let mut buffer = match decoder.read_buffer() {
        Ok(buffer) => buffer,
        Err(error) => return Err(FrameFailure::of(&error)),
    };
    let taken = bytes.len().min(buffer.remaining_mut());
    buffer.put_slice(&bytes[..taken]);
    Ok(taken)
}

/// Frames `stream` the way a connection reads it: every complete frame before the next read, and
/// reads of the sizes in `reads` in turn, each further bounded by what the decoder admits. Without
/// read sizes every read takes as much as the decoder admits.
fn frame_in_reads(
    stream: &[u8],
    reads: &[usize],
    max_message_size: NonZeroUsize,
    framing: Option<SyslogFraming>,
) -> Framing {
    let mut decoder = StreamFrameDecoder::new(
        max_message_size,
        framing,
        SyslogListenerSettings::default().read_chunk_bytes(),
    );
    let mut frames = Vec::new();
    let mut position = 0;
    let mut reads = reads.iter().cycle();
    loop {
        match decoder.next_frame() {
            Ok(Some(frame)) => {
                frames.push(frame);
                continue;
            }
            Ok(None) => {}
            Err(error) => {
                return Framing {
                    frames,
                    ending: Ending::Failed(FrameFailure::of(&error)),
                };
            }
        }
        if position == stream.len() {
            let ending = if decoder.is_empty() {
                Ending::Clean
            } else {
                Ending::Incomplete
            };
            return Framing { frames, ending };
        }
        let read = match reads.next() {
            Some(read) => (*read).max(1),
            None => usize::MAX,
        };
        let end = stream.len().min(position.saturating_add(read));
        match read_into(&mut decoder, &stream[position..end]) {
            Ok(taken) => position += taken,
            Err(failure) => {
                return Framing {
                    frames,
                    ending: Ending::Failed(failure),
                };
            }
        }
    }
}

/// RFC 6587 framing of a whole stream, written from the framing rules rather than from the
/// decoder: without a declared framing a frame beginning with a digit is octet counted and any
/// other is terminated by LF with a CR before it removed, and a declared framing holds every frame
/// to itself. A frame the stream ends inside fails when its bytes already break a rule, and is
/// incomplete otherwise.
fn reference_framing(
    stream: &[u8],
    max_message_size: usize,
    framing: Option<SyslogFraming>,
) -> Framing {
    let mut frames = Vec::new();
    let mut rest = stream;
    let ending = loop {
        let Some(first) = rest.first() else {
            break Ending::Clean;
        };
        let octet_counted = match framing {
            None => first.is_ascii_digit(),
            Some(SyslogFraming::OctetCounting) => true,
            Some(SyslogFraming::NonTransparent) => false,
        };
        if octet_counted {
            if !first.is_ascii_digit() {
                break Ending::Failed(FrameFailure::NonOctetFrame);
            }
            let digits = rest.iter().take_while(|byte| byte.is_ascii_digit()).count();
            if digits > SYSLOG_FRAME_LIMITS.octet_count_digits() {
                break Ending::Failed(FrameFailure::MalformedOctetCount);
            }
            match rest.get(digits) {
                None => break Ending::Incomplete,
                Some(b' ') => {}
                Some(_) => break Ending::Failed(FrameFailure::MalformedOctetCount),
            }
            if *first == b'0' {
                break Ending::Failed(FrameFailure::MalformedOctetCount);
            }
            let length = std::str::from_utf8(&rest[..digits])
                .expect("the prefix is ASCII digits")
                .parse::<usize>()
                .expect("ten digits fit a 64-bit usize");
            if length > max_message_size {
                break Ending::Failed(FrameFailure::OversizedOctetCount { length });
            }
            let payload_start = digits + 1;
            let Some(payload) = rest.get(payload_start..payload_start + length) else {
                break Ending::Incomplete;
            };
            frames.push(payload.to_vec());
            rest = &rest[payload_start + length..];
        } else {
            let Some(delimiter) = rest.iter().position(|byte| *byte == b'\n') else {
                let pending = rest.len() - usize::from(rest.last() == Some(&b'\r'));
                if pending > max_message_size {
                    break Ending::Failed(FrameFailure::OversizedNonTransparentFrame);
                }
                break Ending::Incomplete;
            };
            let payload = match rest[..delimiter].strip_suffix(b"\r") {
                Some(payload) => payload,
                None => &rest[..delimiter],
            };
            if payload.len() > max_message_size {
                break Ending::Failed(FrameFailure::OversizedNonTransparentFrame);
            }
            frames.push(payload.to_vec());
            rest = &rest[delimiter + 1..];
        }
    };
    Framing { frames, ending }
}

fn whole(stream: &[u8], max_message_size: NonZeroUsize, framing: Option<SyslogFraming>) -> Framing {
    frame_in_reads(stream, &[], max_message_size, framing)
}

/// What a TLS connection and a TCP connection that declares octet counting read.
const OCTET_COUNTED: Option<SyslogFraming> = Some(SyslogFraming::OctetCounting);
const NON_TRANSPARENT: Option<SyslogFraming> = Some(SyslogFraming::NonTransparent);

fn frames(frames: &[&[u8]]) -> Vec<Vec<u8>> {
    frames.iter().map(|frame| frame.to_vec()).collect()
}

#[test]
fn stream_decoder_interleaves_both_rfc6587_framings() {
    assert_eq!(
        whole(b"5 helloalpha\r\n4 test", nonzero!(128usize), None),
        Framing {
            frames: frames(&[b"hello", b"alpha", b"test"]),
            ending: Ending::Clean,
        }
    );
}

#[test]
fn stream_decoder_rejects_malformed_and_oversized_frames() {
    let failure = |stream: &[u8], max: NonZeroUsize| whole(stream, max, None).ending;
    assert_eq!(
        failure(b"12x payload", nonzero!(128usize)),
        Ending::Failed(FrameFailure::MalformedOctetCount)
    );
    assert_eq!(
        failure(b"5 hello", nonzero!(4usize)),
        Ending::Failed(FrameFailure::OversizedOctetCount { length: 5 })
    );
    assert_eq!(
        failure(b"hello\n", nonzero!(4usize)),
        Ending::Failed(FrameFailure::OversizedNonTransparentFrame)
    );
    assert_eq!(
        failure(b"hello", nonzero!(4usize)),
        Ending::Failed(FrameFailure::OversizedNonTransparentFrame)
    );
}

#[test]
fn stream_decoder_limits_octet_count_prefix_to_ten_digits() {
    assert_eq!(
        whole(b"12345678901", nonzero!(128usize), None).ending,
        Ending::Failed(FrameFailure::MalformedOctetCount)
    );
    assert_eq!(
        whole(b"12345678901 x", nonzero!(128usize), None).ending,
        Ending::Failed(FrameFailure::MalformedOctetCount)
    );
    assert_eq!(
        whole(b"1234567890", nonzero!(128usize), None).ending,
        Ending::Incomplete
    );
}

#[test]
fn stream_decoder_rejects_zero_and_leading_zero_octet_counts() {
    for stream in [b"0 ".as_slice(), b"05 hello".as_slice()] {
        assert_eq!(
            whole(stream, nonzero!(128usize), None).ending,
            Ending::Failed(FrameFailure::MalformedOctetCount)
        );
    }
}

#[test]
fn stream_decoder_accepts_a_maximum_size_frame_with_split_crlf() {
    assert_eq!(
        frame_in_reads(b"hello\r\n", &[6, 1], nonzero!(5usize), None),
        Framing {
            frames: frames(&[b"hello"]),
            ending: Ending::Clean,
        }
    );
}

#[test]
fn stream_decoder_holds_an_octet_counted_connection_to_its_counts() {
    assert_eq!(
        whole(b"<13>line framed\n", nonzero!(128usize), OCTET_COUNTED).ending,
        Ending::Failed(FrameFailure::NonOctetFrame)
    );
    assert_eq!(
        whole(b"4 tls!4 tl", nonzero!(128usize), OCTET_COUNTED),
        Framing {
            frames: frames(&[b"tls!"]),
            ending: Ending::Incomplete,
        }
    );
}

#[test]
fn a_declared_non_transparent_connection_reads_a_leading_digit_as_its_line() {
    assert_eq!(
        whole(
            b"2003 line\r\n<13>next\n",
            nonzero!(128usize),
            NON_TRANSPARENT
        ),
        Framing {
            frames: frames(&[b"2003 line", b"<13>next"]),
            ending: Ending::Clean,
        }
    );
}

/// Streams covering both framings, every failure and every way a stream can end, each split at
/// every byte into two reads and read one byte at a time.
#[test]
fn every_split_of_every_stream_frames_like_one_read() {
    let streams: [&[u8]; 14] = [
        b"5 hello<13>line one\r\n11 octet framed<14>line two\n",
        b"123 ",
        b"12",
        b"<13>unterminated",
        b"<13>ends in a carriage return\r",
        b"2 ab12x",
        b"9999999999 x",
        b"12345678901",
        b"0 ",
        b"40 too long for the limit",
        b"<13>this line is longer than the limit\n",
        b"<13>this line is longer than the limit and has no end",
        b"\n\r\n3 abc",
        b"",
    ];
    let max_message_size = nonzero!(24usize);
    for stream in streams {
        for framing in [None, OCTET_COUNTED, NON_TRANSPARENT] {
            let expected = reference_framing(stream, max_message_size.get(), framing);
            assert_eq!(
                whole(stream, max_message_size, framing),
                expected,
                "{stream:?} under {framing:?}"
            );
            assert_eq!(
                frame_in_reads(stream, &[1], max_message_size, framing),
                expected,
                "{stream:?} under {framing:?}"
            );
            for split in 1..stream.len() {
                assert_eq!(
                    frame_in_reads(stream, &[split, usize::MAX], max_message_size, framing),
                    expected,
                    "{stream:?} under {framing:?} split at {split}"
                );
            }
        }
    }
}

#[test]
fn a_read_compacts_the_bytes_framed_before_it_once() {
    let mut decoder = StreamFrameDecoder::new(
        nonzero!(128usize),
        None,
        SyslogListenerSettings::default().read_chunk_bytes(),
    );
    assert_eq!(read_into(&mut decoder, b"5 hello5 world4 te"), Ok(18));
    assert_eq!(
        decoder.next_frame().expect("valid frame"),
        Some(b"hello".to_vec())
    );
    assert_eq!(
        decoder.next_frame().expect("valid frame"),
        Some(b"world".to_vec())
    );
    assert_eq!(decoder.next_frame().expect("valid prefix"), None);
    // Framing only moves the cursor; the bytes before it stay until the next read discards them.
    assert_eq!((decoder.cursor, decoder.buffer.len()), (14, 18));
    assert_eq!(read_into(&mut decoder, b"st"), Ok(2));
    assert_eq!(
        (decoder.cursor, decoder.buffer.as_slice()),
        (0, b"4 test".as_slice())
    );
    assert_eq!(
        decoder.next_frame().expect("valid frame"),
        Some(b"test".to_vec())
    );
    assert!(decoder.is_empty());
}

#[test]
fn a_line_split_across_reads_is_searched_once() {
    let mut decoder = StreamFrameDecoder::new(
        nonzero!(128usize),
        None,
        SyslogListenerSettings::default().read_chunk_bytes(),
    );
    assert_eq!(read_into(&mut decoder, b"<13>split"), Ok(9));
    assert_eq!(decoder.next_frame().expect("a line may continue"), None);
    assert_eq!(
        decoder.progress,
        FrameProgress::NonTransparent { searched: 9 }
    );
    assert_eq!(read_into(&mut decoder, b" line\r"), Ok(6));
    assert_eq!(decoder.next_frame().expect("a line may continue"), None);
    assert_eq!(
        decoder.progress,
        FrameProgress::NonTransparent { searched: 15 }
    );
    assert_eq!(read_into(&mut decoder, b"\n"), Ok(1));
    assert_eq!(
        decoder.next_frame().expect("valid line"),
        Some(b"<13>split line".to_vec())
    );
    assert_eq!(decoder.progress, FrameProgress::Unread);
}

#[test]
fn an_octet_counted_payload_split_across_reads_keeps_its_count() {
    let mut decoder = StreamFrameDecoder::new(
        nonzero!(128usize),
        None,
        SyslogListenerSettings::default().read_chunk_bytes(),
    );
    assert_eq!(read_into(&mut decoder, b"12 octet"), Ok(8));
    assert_eq!(decoder.next_frame().expect("valid prefix"), None);
    assert_eq!(
        decoder.progress,
        FrameProgress::OctetCounted {
            payload_start: 3,
            frame_end: 15,
        }
    );
    assert_eq!(read_into(&mut decoder, b" framed"), Ok(7));
    assert_eq!(
        decoder.next_frame().expect("valid frame"),
        Some(b"octet framed".to_vec())
    );
}

#[test]
fn a_read_never_takes_more_than_the_frame_bound_admits() {
    let max_message_size = nonzero!(16usize);
    let mut decoder = StreamFrameDecoder::new(
        max_message_size,
        None,
        SyslogListenerSettings::default().read_chunk_bytes(),
    );
    let bound = max_message_size.get() + SYSLOG_FRAME_LIMITS.octet_count_prefix();
    let stream = vec![b'7'; 64];
    assert_eq!(read_into(&mut decoder, &stream), Ok(bound));
    assert_eq!(
        decoder
            .next_frame()
            .map_err(|error| FrameFailure::of(&error)),
        Err(FrameFailure::MalformedOctetCount)
    );
}

#[test]
fn bolero_stream_framing_matches_the_reference_however_reads_split_it() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(512)
        .with_type::<(u8, u8, Vec<(u8, u8)>, Vec<u8>)>()
        .for_each(|(max, framing, fragments, reads)| {
            let max_message_size = NonZeroUsize::new(usize::from(*max % 48) + 1)
                .expect("one is added to the remainder");
            let framing = match framing % 3 {
                0 => None,
                1 => OCTET_COUNTED,
                _ => NON_TRANSPARENT,
            };
            // Frames of both kinds around the size limit, with stray bytes, digits, carriage
            // returns and line feeds between them, so streams reach every failure and ending.
            let mut stream = Vec::new();
            for (kind, value) in fragments {
                let length = usize::from(*value) % (max_message_size.get() + 4);
                match kind % 8 {
                    0 | 1 => {
                        stream.extend_from_slice(length.to_string().as_bytes());
                        stream.push(b' ');
                        stream.extend(std::iter::repeat_n(b'o', length));
                    }
                    2 | 3 => {
                        stream.push(b'<');
                        stream.extend(std::iter::repeat_n(b'l', length));
                        if kind & 0x10 != 0 {
                            stream.push(b'\r');
                        }
                        stream.push(b'\n');
                    }
                    4 => stream.push(*value),
                    5 => stream.push(b'0' + value % 10),
                    6 => stream.push(b'\r'),
                    _ => stream.push(b'\n'),
                }
            }
            let reads = reads
                .iter()
                .map(|read| usize::from(*read))
                .collect::<Vec<_>>();
            let expected = reference_framing(&stream, max_message_size.get(), framing);
            assert_eq!(
                frame_in_reads(&stream, &reads, max_message_size, framing),
                expected
            );
            assert_eq!(whole(&stream, max_message_size, framing), expected);
        });
}

/// A connection that hands its reader the scripted chunks one read at a time, then ends.
struct ScriptedStream {
    chunks: VecDeque<Vec<u8>>,
}

impl ScriptedStream {
    fn new(chunks: &[&[u8]]) -> Self {
        Self {
            chunks: chunks.iter().map(|chunk| chunk.to_vec()).collect(),
        }
    }
}

impl AsyncRead for ScriptedStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if let Some(mut chunk) = self.chunks.pop_front() {
            let taken = chunk.len().min(buffer.remaining());
            buffer.put_slice(&chunk[..taken]);
            if taken < chunk.len() {
                chunk.drain(..taken);
                self.chunks.push_front(chunk);
            }
        }
        Poll::Ready(Ok(()))
    }
}

async fn read_connection(
    chunks: &[&[u8]],
    framing: Option<SyslogFraming>,
) -> (error_stack::Result<(), SyslogConnectionError>, Vec<Vec<u8>>) {
    let (tx, mut rx) = mpsc::channel(SyslogListenerSettings::default().queue_capacity());
    let (_paused, paused_rx) = watch::channel(false);
    let peer_addr = SocketAddr::from(([127, 0, 0, 1], 6514));
    let outcome = read_stream_connection(
        ScriptedStream::new(chunks),
        SyslogPeer::Tcp(peer_addr),
        StreamReadLimits {
            max_message_size: nonzero!(128usize),
            read_chunk_bytes: SyslogListenerSettings::default().read_chunk_bytes(),
            buffer_memory: SyslogBufferMemory::default(),
        },
        framing,
        None,
        tx,
        paused_rx,
    )
    .await;
    let mut frames = Vec::new();
    while let Ok(frame) = rx.try_recv() {
        assert_eq!(frame.peer.address(), peer_addr);
        frames.push(frame.payload);
    }
    (outcome, frames)
}

#[nervix_primitives::test]
async fn a_connection_delivers_frames_its_reads_split() {
    let (outcome, delivered) = read_connection(
        &[b"1", b"2 octet", b" framed<13>li", b"ne\r", b"\n4 tls!"],
        None,
    )
    .await;
    outcome.expect("every frame was complete when the connection ended");
    assert_eq!(delivered, frames(&[b"octet framed", b"<13>line", b"tls!"]));
}

#[nervix_primitives::test]
async fn a_connection_that_ends_inside_a_frame_reports_it_incomplete() {
    let (outcome, delivered) = read_connection(&[b"5 hello", b"9 trunc"], None).await;
    let error = outcome.expect_err("the second frame never completed");
    assert!(matches!(
        error.current_context(),
        SyslogConnectionError::IncompleteFrame
    ));
    assert_eq!(delivered, frames(&[b"hello"]));
}

#[nervix_primitives::test]
async fn a_connection_closes_on_the_first_malformed_frame() {
    let (outcome, delivered) = read_connection(&[b"4 tls!", b"<13>line\n"], OCTET_COUNTED).await;
    let error = outcome.expect_err("TLS admits octet counting only");
    assert!(matches!(
        error.current_context(),
        SyslogConnectionError::Frame
    ));
    assert!(error.contains::<SyslogFrameError>());
    assert_eq!(delivered, frames(&[b"tls!"]));
}

#[nervix_primitives::test]
async fn a_decoded_frame_waiting_for_intake_survives_suspension() {
    let (tx, mut rx) = mpsc::channel(1);
    let host = nervix_connector_fake::FakeIngestorHost::on(Default::default());
    let held = |buffer| host.observations().counted_buffers[&buffer];
    let peer_addr = SocketAddr::from(([127, 0, 0, 1], 6514));
    tx.send(ReceivedSyslogFrame {
        payload: b"first".to_vec(),
        peer: SyslogPeer::Tcp(peer_addr),
        _held: None,
    })
    .await
    .expect("the intake queue is open");
    let (pause_tx, pause_rx) = watch::channel(false);
    let mut connection = Box::pin(read_stream_connection(
        ScriptedStream::new(&[b"6 second"]),
        SyslogPeer::Tcp(peer_addr),
        StreamReadLimits {
            max_message_size: nonzero!(128usize),
            read_chunk_bytes: SyslogListenerSettings::default().read_chunk_bytes(),
            buffer_memory: SyslogBufferMemory::of(&host.host()),
        },
        None,
        None,
        tx,
        pause_rx,
    ));

    // Poll through decoding to the full queue. This is the exact cancellation point: a pause
    // change used to win the select and discard the already decoded second frame.
    poll_fn(|context| {
        assert!(matches!(connection.as_mut().poll(context), Poll::Pending));
        Poll::Ready(())
    })
    .await;
    assert!(
        held(SYSLOG_FRAME_ASSEMBLY) > 0,
        "the decoder still owns the buffer it read into"
    );
    assert_eq!(
        held(SYSLOG_COMPLETED_FRAMES),
        6,
        "the completed frame owns its copy"
    );
    pause_tx.send_replace(true);
    assert_eq!(
        rx.recv()
            .await
            .expect("the first frame stays queued")
            .payload,
        b"first"
    );
    pause_tx.send_replace(false);
    nervix_primitives::time::timeout(Duration::from_secs(1), connection)
        .await
        .expect("the connection resumes")
        .expect("the second frame is complete");
    let frame = rx
        .recv()
        .await
        .assured("the decoded frame survives suspension");
    assert_eq!(frame.payload, b"second");
    assert_eq!(held(SYSLOG_FRAME_ASSEMBLY), 0, "the connection has ended");
    assert_eq!(held(SYSLOG_COMPLETED_FRAMES), 6);
    let message = frame.into_message();
    assert_eq!(held(SYSLOG_COMPLETED_FRAMES), 0);
    assert_eq!(message.payload(), b"second");
}

/// The listener counts exactly the buffers its entity declares as measured, whatever its transport,
/// so a memory report shows each of them by itself, the unused ones as empty.
#[nervix_primitives::test]
async fn a_listener_counts_the_buffers_its_entity_declares_as_measured() {
    for protocol in ["udp", "tcp"] {
        let entry = |key: &str, value: &str| ClientConfigEntry {
            key: key.to_string(),
            value: value.to_string(),
        };
        let mut entries = vec![entry("protocol", protocol), entry("addr", "127.0.0.1:0")];
        if protocol == "tcp" {
            entries.push(entry("max_connections", "1"));
        }
        let plan = SyslogListenerIngestorPlan::new(entries, SyslogListenerSettings::default())
            .assured("the plan declares a transport, an address and what a stream listener needs");
        let host = nervix_connector_fake::FakeIngestorHost::on(Default::default());
        let mut ingestor = SyslogListenerIngestor::open(plan, &host.host(), 0)
            .await
            .assured("the ingestor opens");
        ingestor
            .resume(&host.host())
            .await
            .assured("the listener binds a free loopback port");

        let counted = host.observations().counted_buffers;
        let entity = IngestorEntityCapabilities::of(SyslogListenerIngestor::KIND);
        assert_eq!(
            counted.keys().copied().collect::<BTreeSet<_>>(),
            entity.bounds.measured_buffers(),
            "{protocol}"
        );
        let scratch = if protocol == "udp" { 65_535 } else { 0 };
        assert_eq!(counted[&SYSLOG_DATAGRAMS], scratch, "{protocol}");
        assert_eq!(counted[&SYSLOG_FRAME_ASSEMBLY], 0, "{protocol}");
        assert_eq!(counted[&SYSLOG_COMPLETED_FRAMES], 0, "{protocol}");
    }
}

/// Receives the next frame the stream listener hands over, accepting connections meanwhile.
async fn next_stream_frame(ingestor: &mut SyslogListenerIngestor) -> Vec<u8> {
    let max_message_size = ingestor.client.max_message_size;
    let framing = ingestor.client.transport.stream_framing();
    let deadlines = ingestor.connections;
    let Some(SyslogListener::Stream(listener)) = ingestor.listener.as_mut() else {
        panic!("the ingestor has a stream listener");
    };
    let received = nervix_primitives::time::timeout(
        Duration::from_secs(5),
        listener.receive(max_message_size, framing, None, deadlines),
    )
    .await
    .expect("the listener hands a frame over")
    .expect("the listener keeps receiving");
    let SyslogReceived::Message(message) = received else {
        panic!("a stream listener hands over messages");
    };
    message.payload
}

/// A TCP listener holds at most its client's `max_connections` connections: one beyond them is
/// accepted and closed at once, and the connection it already holds keeps delivering frames.
#[nervix_primitives::test]
async fn a_connection_beyond_max_connections_is_closed_and_the_held_one_keeps_reading() {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    let reservation = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("reserve an available listener port");
    let bind_addr = reservation
        .local_addr()
        .expect("the reserved port has an address");
    drop(reservation);
    let entry = |key: &str, value: &str| ClientConfigEntry {
        key: key.to_string(),
        value: value.to_string(),
    };
    let plan = SyslogListenerIngestorPlan::new(
        vec![
            entry("protocol", "tcp"),
            entry("addr", "127.0.0.1:5514"),
            entry("max_connections", "1"),
        ],
        SyslogListenerSettings::default(),
    )
    .expect("the TCP plan is valid");
    let host = nervix_connector_fake::FakeIngestorHost::default()
        .with_listener_bind_addr(bind_addr)
        .host();
    let mut ingestor = SyslogListenerIngestor::open(plan, &host, 0)
        .await
        .expect("the ingestor opens");
    ingestor.resume(&host).await.expect("the listener binds");

    let mut held = TcpStream::connect(bind_addr)
        .await
        .expect("the first sender connects");
    held.write_all(b"5 first")
        .await
        .expect("the first sender writes");
    assert_eq!(next_stream_frame(&mut ingestor).await, b"first");

    let mut refused = TcpStream::connect(bind_addr)
        .await
        .expect("the kernel completes the second sender's handshake");
    held.write_all(b"6 second")
        .await
        .expect("the held connection writes again");
    // The listener accepts the second connection, closes it at once, and goes on reading the
    // connection it holds.
    assert_eq!(next_stream_frame(&mut ingestor).await, b"second");
    let mut byte = [0_u8; 1];
    let read = nervix_primitives::time::timeout(Duration::from_secs(5), refused.read(&mut byte))
        .await
        .expect("the refused connection is closed promptly");
    assert!(
        matches!(read, Ok(0) | Err(_)),
        "a connection beyond max_connections is closed, read {read:?}"
    );

    // Once the held connection ends, its task gives its place back for another sender.
    drop(held);
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let Some(SyslogListener::Stream(listener)) = ingestor.listener.as_ref() else {
            panic!("the ingestor has a stream listener");
        };
        if listener.connection_permits.available_permits() == 1 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the ended connection gives its place back"
        );
        nervix_primitives::time::sleep(Duration::from_millis(10)).await;
    }
    let mut next = TcpStream::connect(bind_addr)
        .await
        .expect("a later sender connects");
    next.write_all(b"5 third")
        .await
        .expect("the later sender writes");
    assert_eq!(next_stream_frame(&mut ingestor).await, b"third");
    ingestor.close().await.expect("the ingestor closes");
}

#[nervix_primitives::test]
async fn a_failed_accept_keeps_an_established_connection_and_rebinds() {
    use tokio::io::AsyncWriteExt as _;

    let reservation = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("reserve an available listener port");
    let bind_addr = reservation
        .local_addr()
        .expect("the reserved port has an address");
    drop(reservation);
    let plan = SyslogListenerIngestorPlan::new(
        vec![
            ClientConfigEntry {
                key: "protocol".to_string(),
                value: "tcp".to_string(),
            },
            ClientConfigEntry {
                key: "addr".to_string(),
                value: "127.0.0.1:5514".to_string(),
            },
            ClientConfigEntry {
                key: "max_connections".to_string(),
                value: "16".to_string(),
            },
        ],
        SyslogListenerSettings::default(),
    )
    .expect("the TCP plan is valid");
    // The client's configured address is fixed, so only the address the node's handle gives its
    // listeners can be the one the ingestor binds.
    let host = nervix_connector_fake::FakeIngestorHost::default()
        .with_listener_bind_addr(bind_addr)
        .host();
    let mut ingestor = SyslogListenerIngestor::open(plan, &host, 0)
        .await
        .expect("the ingestor opens");
    ingestor.resume(&host).await.expect("the listener binds");
    {
        let Some(SyslogListener::Stream(listener)) = ingestor.listener.as_ref() else {
            panic!("the ingestor has a stream listener");
        };
        let socket = listener
            .listener
            .as_ref()
            .expect("a resumed listener has its socket");
        assert_eq!(
            socket.local_addr().expect("a bound socket has an address"),
            bind_addr
        );
    }
    let peer_addr = SocketAddr::from(([127, 0, 0, 1], 6514));
    let (mut client, server) = tokio::io::duplex(128);
    let Some(SyslogListener::Stream(listener)) = ingestor.listener.as_mut() else {
        panic!("the ingestor has a stream listener");
    };
    let tx = listener.frame_tx.clone();
    let paused = listener.paused.subscribe();
    listener.connections.spawn(read_stream_connection(
        server,
        SyslogPeer::Tcp(peer_addr),
        StreamReadLimits {
            max_message_size: nonzero!(128usize),
            read_chunk_bytes: SyslogListenerSettings::default().read_chunk_bytes(),
            buffer_memory: SyslogBufferMemory::default(),
        },
        None,
        None,
        tx,
        paused,
    ));

    let failure = ingestor.on_listener_error(Report::new(SyslogListenerError::StreamAccept {
        source: std::io::Error::other("accept failed"),
    }));
    assert!(failure.contains::<SyslogListenerError>());
    // The ingestor names its connector as the vocabulary spells it, as every connector does.
    let syslog = nervix_models::ConnectorKind::Syslog.keyword();
    assert_eq!(
        failure.current_context(),
        &IngestorError::Read { connector: syslog }
    );
    assert_eq!(
        failure.current_context().to_string(),
        format!("failed to read from {syslog} ingestor")
    );
    assert!(ingestor.needs_resume());

    let blocker = TcpListener::bind(ingestor.bind_addr)
        .await
        .expect("another listener claims the retired socket's port");
    let retry_failure = ingestor
        .resume(&host)
        .await
        .expect_err("rebinding must report a transient error while the port is busy");
    assert!(retry_failure.contains::<SyslogListenerError>());
    assert_eq!(
        retry_failure.current_context(),
        &IngestorError::Resume { connector: syslog }
    );
    assert!(ingestor.needs_resume());

    client
        .write_all(b"6 second")
        .await
        .expect("the established connection remains writable");
    client.shutdown().await.expect("the client closes cleanly");
    let Some(SyslogListener::Stream(listener)) = ingestor.listener.as_mut() else {
        panic!("the ingestor retains its stream state");
    };
    let frame = nervix_primitives::time::timeout(Duration::from_secs(1), listener.frame_rx.recv())
        .await
        .expect("the connection keeps reading")
        .expect("the connection keeps its intake channel");
    assert_eq!(frame.payload, b"second");
    drop(blocker);
    ingestor.resume(&host).await.expect("the listener rebinds");
    assert!(!ingestor.needs_resume());
    ingestor.close().await.expect("the ingestor closes");
}

#[test]
fn listener_connection_and_frame_failures_name_their_cause_once() {
    let refused = || std::io::Error::other("the peer reset the connection");
    let parse_failure = "4294967296000000000000"
        .parse::<usize>()
        .expect_err("the count exceeds every usize");
    let rendered = [
        format!(
            "{:#}",
            Report::new(SyslogListenerError::Bind {
                transport: "UDP",
                addr: SocketAddr::from(([127, 0, 0, 1], 5514)),
                source: refused(),
            })
        ),
        format!(
            "{:#}",
            Report::new(SyslogListenerError::UdpReceive { source: refused() })
        ),
        format!(
            "{:#}",
            Report::new(SyslogListenerError::StreamAccept { source: refused() })
        ),
        format!(
            "{:#}",
            Report::new(SyslogConnectionError::TlsHandshake { source: refused() })
        ),
        format!(
            "{:#}",
            Report::new(SyslogConnectionError::StreamRead { source: refused() })
        ),
        format!(
            "{:#}",
            Report::new(DeadlineElapsed {
                operation: "the TLS handshake",
                key: &ClientConfigKey::CONNECT_TIMEOUT,
                bound: Duration::from_secs(1),
            })
            .change_context(SyslogConnectionError::Deadline)
        ),
        format!(
            "{:#}",
            Report::new(SyslogFrameError::InvalidOctetCount {
                source: parse_failure.clone(),
            })
        ),
    ];

    assert_eq!(
        rendered,
        [
            "Syslog UDP bind '127.0.0.1:5514' failed: the peer reset the connection".to_string(),
            "Syslog UDP listener receive failed: the peer reset the connection".to_string(),
            "Syslog stream listener accept failed: the peer reset the connection".to_string(),
            "TLS handshake failed: the peer reset the connection".to_string(),
            "stream read failed: the peer reset the connection".to_string(),
            "connection ran out of its deadline: the TLS handshake did not finish within \
             connect_timeout_ms 1s"
                .to_string(),
            format!("malformed Syslog octet count: {parse_failure}"),
        ]
    );
}

#[cfg(feature = "shuttle")]
#[test]
fn shuttle_a_decoded_frame_racing_suspension_is_handed_off_once() {
    nervix_model_harness::shuttle::check_random_and_pct(|| {
        shuttle::future::block_on(async {
            let (tx, mut rx) = mpsc::channel(1);
            let peer_addr = SocketAddr::from(([127, 0, 0, 1], 6514));
            tx.send(ReceivedSyslogFrame {
                payload: b"first".to_vec(),
                peer: SyslogPeer::Tcp(peer_addr),
                _held: None,
            })
            .await
            .expect("the intake queue is open");
            let (pause_tx, pause_rx) = watch::channel(false);
            let mut connection = Box::pin(read_stream_connection(
                ScriptedStream::new(&[b"6 second"]),
                SyslogPeer::Tcp(peer_addr),
                StreamReadLimits {
                    max_message_size: nonzero!(128usize),
                    read_chunk_bytes: SyslogListenerSettings::default().read_chunk_bytes(),
                    buffer_memory: SyslogBufferMemory::default(),
                },
                None,
                None,
                tx,
                pause_rx,
            ));
            poll_fn(|context| {
                assert!(matches!(connection.as_mut().poll(context), Poll::Pending));
                Poll::Ready(())
            })
            .await;

            let reader = nervix_primitives::task::spawn(connection);
            let pauser_tx = pause_tx.clone();
            let pauser = nervix_primitives::task::spawn(async move {
                pauser_tx.send_replace(true);
                nervix_primitives::task::yield_now().await;
                pauser_tx.send_replace(false);
            });
            let first = rx.recv().await.assured("the queued frame is retained");
            let second = rx.recv().await.assured("the pending frame is retained");
            assert_eq!(first.payload, b"first");
            assert_eq!(second.payload, b"second");
            for frame in [first, second] {
                use nervix_connector::{
                    IngestMessageMetadata as _, RetainedIngestMetadata,
                    RetainedIngestMetadataValue as Value,
                };
                let payload_bytes = frame.payload.len();
                let message = frame.into_message();
                let retained = RetainedIngestMetadata::capture(&message);
                drop(message);
                assert_eq!(retained.payload_bytes(), payload_bytes);
                assert_eq!(
                    retained.values(),
                    [
                        Value::String(peer_addr.to_string()),
                        Value::String("tcp".to_string()),
                        Value::Absent,
                        Value::String(peer_addr.ip().to_string()),
                    ]
                );
            }
            reader
                .await
                .expect("the connection task finishes")
                .expect("the stream has complete frames");
            pauser.await.expect("the pause task finishes");
            assert!(rx.try_recv().is_err(), "the pending frame is sent once");
        });
    });
}

/// The idle deadline every connection check below gives its client's `idle_timeout_ms`.
const IDLE: Duration = Duration::from_secs(5);

fn idle_deadline() -> ConfiguredDeadline {
    let entries = [ClientConfigEntry {
        key: "idle_timeout_ms".to_string(),
        value: IDLE.as_millis().to_string(),
    }];
    ConfiguredDeadline::idle(ClientConfigReader::for_connector::<
        syslog_decl::SyslogDeclarations,
    >(&entries))
    .assured("five seconds is a valid deadline")
    .assured("the entry sets idle_timeout_ms")
}

/// The deadline whose elapsed wait ended `outcome`, which the connection's failure keeps beneath it.
fn elapsed_deadline(outcome: &error_stack::Result<(), SyslogConnectionError>) -> DeadlineElapsed {
    let error = outcome
        .as_ref()
        .err()
        .assured("the connection ended at its deadline");
    assert!(matches!(
        error.current_context(),
        SyslogConnectionError::Deadline
    ));
    *error
        .frames()
        .find_map(|frame| frame.downcast_ref::<DeadlineElapsed>())
        .assured("the elapsed deadline stays beneath the connection's failure")
}

/// A connection the check writes to through `client`, read by the production connection reader
/// with the idle deadline, and the frames it delivered.
struct IdleConnection {
    client: DuplexStream,
    reader: nervix_primitives::task::JoinHandle<error_stack::Result<(), SyslogConnectionError>>,
    frames: mpsc::Receiver<ReceivedSyslogFrame>,
    paused: watch::Sender<bool>,
}

impl IdleConnection {
    fn open() -> Self {
        let (client, server) = tokio::io::duplex(1024);
        let (tx, frames) = mpsc::channel(SyslogListenerSettings::default().queue_capacity());
        let (paused, paused_rx) = watch::channel(false);
        let reader = nervix_primitives::task::spawn(read_stream_connection(
            server,
            SyslogPeer::Tcp(SocketAddr::from(([127, 0, 0, 1], 6514))),
            StreamReadLimits {
                max_message_size: nonzero!(128usize),
                read_chunk_bytes: SyslogListenerSettings::default().read_chunk_bytes(),
                buffer_memory: SyslogBufferMemory::default(),
            },
            None,
            Some(idle_deadline()),
            tx,
            paused_rx,
        ));
        Self {
            client,
            reader,
            frames,
            paused,
        }
    }

    async fn ended(self) -> error_stack::Result<(), SyslogConnectionError> {
        self.reader
            .await
            .assured("the connection reader does not panic")
    }
}

#[nervix_primitives::test(start_paused = true)]
async fn a_connection_that_sends_nothing_is_closed_at_its_idle_deadline() {
    let started = Instant::now();
    let connection = IdleConnection::open();

    let outcome = connection.ended().await;

    assert_eq!(started.elapsed(), IDLE);
    let elapsed = elapsed_deadline(&outcome);
    assert_eq!(elapsed.key, &ClientConfigKey::IDLE_TIMEOUT);
    assert_eq!(elapsed.bound, IDLE);
    assert_eq!(
        elapsed.to_string(),
        "waiting for the connection's next bytes did not finish within idle_timeout_ms 5s"
    );
}

#[nervix_primitives::test(start_paused = true)]
async fn each_read_restarts_the_idle_deadline() {
    let mut connection = IdleConnection::open();
    let mut last_frame = Instant::now();
    for frame in [b"5 first", b"5 again", b"5 third"] {
        nervix_primitives::time::sleep(IDLE * 3 / 4).await;
        connection
            .client
            .write_all(frame)
            .await
            .assured("the connection reads what the client writes");
        let delivered = connection
            .frames
            .recv()
            .await
            .assured("the reader delivers each frame");
        assert_eq!(delivered.payload, &frame[2..]);
        last_frame = Instant::now();
    }

    let outcome = connection.ended().await;

    assert_eq!(last_frame.elapsed(), IDLE);
    assert_eq!(
        elapsed_deadline(&outcome).key,
        &ClientConfigKey::IDLE_TIMEOUT
    );
}

#[nervix_primitives::test(start_paused = true)]
async fn a_suspended_connection_is_not_closed_for_idleness() {
    let connection = IdleConnection::open();
    connection.paused.send_replace(true);
    nervix_primitives::time::sleep(IDLE * 4).await;
    assert!(
        !connection.reader.is_finished(),
        "a connection the listener does not read is never idle"
    );
    let resumed = Instant::now();
    connection.paused.send_replace(false);

    let outcome = connection.ended().await;

    assert_eq!(resumed.elapsed(), IDLE);
    assert_eq!(
        elapsed_deadline(&outcome).key,
        &ClientConfigKey::IDLE_TIMEOUT
    );
}

#[nervix_primitives::test(start_paused = true)]
async fn a_connection_without_an_idle_deadline_waits_for_its_sender() {
    let (mut client, server) = tokio::io::duplex(1024);
    let (tx, mut frames) = mpsc::channel(SyslogListenerSettings::default().queue_capacity());
    let (_paused, paused_rx) = watch::channel(false);
    let reader = nervix_primitives::task::spawn(read_stream_connection(
        server,
        SyslogPeer::Tcp(SocketAddr::from(([127, 0, 0, 1], 6514))),
        StreamReadLimits {
            max_message_size: nonzero!(128usize),
            read_chunk_bytes: SyslogListenerSettings::default().read_chunk_bytes(),
            buffer_memory: SyslogBufferMemory::default(),
        },
        None,
        None,
        tx,
        paused_rx,
    ));
    nervix_primitives::time::sleep(Duration::from_secs(3_600)).await;
    client
        .write_all(b"4 late")
        .await
        .assured("the connection reads what the client writes");
    let delivered = frames.recv().await.assured("the reader delivers the frame");
    assert_eq!(delivered.payload, b"late");
    drop(client);
    reader
        .await
        .assured("the connection reader does not panic")
        .assured("the client closed the connection after a complete frame");
}

/// A TLS acceptor for a self-signed `localhost` identity.
fn tls_acceptor() -> TlsAcceptor {
    nervix_crypto::tls::install_default_provider();
    let identity = rcgen::generate_simple_self_signed(vec!["localhost".to_string()])
        .assured("a self-signed identity for a fixed name can be generated");
    let key = rustls_pki_types::PrivateKeyDer::Pkcs8(rustls_pki_types::PrivatePkcs8KeyDer::from(
        identity.key_pair.serialize_der(),
    ));
    let config = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(vec![identity.cert.der().clone()], key)
        .assured("a generated identity is a valid server identity");
    TlsAcceptor::from(nervix_primitives::sync::StdArc::new(config))
}

#[nervix_primitives::test(start_paused = true)]
async fn a_tls_handshake_that_never_completes_is_closed_at_connect_timeout() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .assured("a loopback TCP port is available");
    let address = listener.local_addr().assured("the listener is bound");
    // Opens the connection and never sends its client hello.
    let client = TcpStream::connect(address)
        .await
        .assured("the listener accepts connections");
    let (accepted, _) = listener.accept().await.assured("the connection arrives");
    let entries = [ClientConfigEntry {
        key: "connect_timeout_ms".to_string(),
        value: "2000".to_string(),
    }];
    let handshake = ConfiguredDeadline::connect(ClientConfigReader::for_connector::<
        syslog_decl::SyslogDeclarations,
    >(&entries))
    .assured("two seconds is a valid deadline");
    let started = Instant::now();

    let outcome = accept_tls(&tls_acceptor(), accepted, handshake).await;

    assert_eq!(started.elapsed(), Duration::from_secs(2));
    let error = outcome
        .err()
        .assured("a client that never says hello is not accepted");
    assert!(matches!(
        error.current_context(),
        SyslogConnectionError::Deadline
    ));
    let elapsed = error
        .frames()
        .find_map(|frame| frame.downcast_ref::<DeadlineElapsed>())
        .assured("the elapsed deadline stays beneath the connection's failure");
    assert_eq!(elapsed.key, &ClientConfigKey::CONNECT_TIMEOUT);
    assert_eq!(elapsed.bound, Duration::from_secs(2));
    drop(client);
}

#[nervix_primitives::test]
async fn a_client_that_does_not_speak_tls_fails_its_handshake() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .assured("a loopback TCP port is available");
    let address = listener.local_addr().assured("the listener is bound");
    let mut client = TcpStream::connect(address)
        .await
        .assured("the listener accepts connections");
    let (accepted, _) = listener.accept().await.assured("the connection arrives");
    // A plain TCP sender writes a frame where the listener expects its client hello.
    client
        .write_all(b"<13>1 - - - - - - sent without TLS\n")
        .await
        .assured("the loopback connection takes the frame");
    let handshake = ConfiguredDeadline::connect(ClientConfigReader::for_connector::<
        syslog_decl::SyslogDeclarations,
    >(&[]))
    .assured("an omitted key takes the default deadline");

    let outcome = accept_tls(&tls_acceptor(), accepted, handshake).await;

    let error = outcome
        .err()
        .assured("bytes that are not a TLS record never complete a handshake");
    assert!(matches!(
        error.current_context(),
        SyslogConnectionError::TlsHandshake { .. }
    ));
    drop(client);
}

#[nervix_primitives::test]
async fn an_oversized_datagram_is_dropped_and_the_next_one_received() {
    let socket = UdpSocket::bind("127.0.0.1:0")
        .await
        .assured("a loopback UDP port is available");
    let address = socket.local_addr().assured("the socket is bound");
    let mut listener = SyslogUdpListener {
        socket,
        datagram: vec![0_u8; 65_535],
        _datagram_held: None,
    };
    let sender = UdpSocket::bind("127.0.0.1:0")
        .await
        .assured("a loopback UDP port is available");
    let bound = nonzero!(32usize);
    sender
        .send_to(&[b'x'; 33], address)
        .await
        .assured("the oversized datagram is sent");
    sender
        .send_to(b"<13>1 - - - - - -", address)
        .await
        .assured("the datagram within the bound is sent");

    let oversized = listener
        .receive(bound)
        .await
        .assured("the listener receives the first datagram");
    let within = listener
        .receive(bound)
        .await
        .assured("the listener receives the second datagram");

    assert!(matches!(oversized, SyslogReceived::OversizedDatagram));
    let SyslogReceived::Message(message) = within else {
        panic!("a datagram within max_message_size is a message");
    };
    assert_eq!(message.payload(), b"<13>1 - - - - - -");
    assert_eq!(
        message.peer.address(),
        sender.local_addr().assured("the sender is bound")
    );
}

/// A listener message hands over its complete declared metadata row and names its peer position.
#[test]
fn a_message_hands_over_every_declared_field_and_names_its_peer_position() {
    use nervix_connector::{
        IngestMessageMetadata as _, IngestTransportPosition, RetainedIngestMetadata,
        RetainedIngestMetadataValue as Value,
    };
    use nervix_models::{IngestorEntityCapabilities, IngestorEntityKind, SyslogIngestorEntity};

    let peer = std::net::SocketAddr::from(([192, 0, 2, 7], 5514));
    let message = SyslogListenerIngestorMessage::new(b"<13>event".to_vec(), SyslogPeer::Udp(peer));
    let metadata = message.metadata();

    let retained = RetainedIngestMetadata::capture(metadata.fields);
    assert_eq!(retained.payload_bytes(), message.payload().len());
    assert_eq!(
        retained.values(),
        [
            Value::String("192.0.2.7:5514".to_string()),
            Value::String("udp".to_string()),
            Value::Absent,
            Value::String("192.0.2.7".to_string()),
        ]
    );
    let declared =
        IngestorEntityCapabilities::of(IngestorEntityKind::Syslog(SyslogIngestorEntity::Listener))
            .metadata;
    let declared_types = declared
        .fields()
        .iter()
        .map(|field| Some(field.ty()))
        .collect::<Vec<_>>();
    let handed_types = retained.values().iter().map(Value::ty).collect::<Vec<_>>();
    assert_eq!(handed_types.len(), declared_types.len());
    for (handed, declared) in handed_types.into_iter().zip(declared_types) {
        if let Some(ty) = handed {
            assert_eq!(Some(ty), declared);
        }
    }
    assert_eq!(
        metadata.position,
        Some(IngestTransportPosition::Syslog { peer })
    );
    let mut headers = 0;
    metadata.headers.headers().visit(&mut |_, _| headers += 1);
    assert_eq!(headers, 0);
}

#[test]
fn a_configured_read_chunk_preserves_frames_across_small_reads() {
    use meticulous::ResultExt as _;
    let settings = SyslogListenerSettings::resolve(Some(nonzero!(2usize)), Some(3))
        .assured("the selected local bounds validate");
    let mut decoder =
        StreamFrameDecoder::new(nonzero!(128usize), None, settings.read_chunk_bytes());
    let mut remaining = b"5 hello5 world".as_slice();
    let mut frames = Vec::new();
    while !remaining.is_empty() {
        let read = read_into(&mut decoder, remaining).assured("bounded input fits the frame limit");
        assert!(read <= 3);
        remaining = &remaining[read..];
        while let Some(frame) = decoder.next_frame().assured("each split frame is valid") {
            frames.push(frame);
        }
    }
    assert_eq!(frames, [b"hello".to_vec(), b"world".to_vec()]);
    assert!(decoder.is_empty());
    let (tx, mut rx) = mpsc::channel::<u8>(settings.queue_capacity());
    assert!(tx.try_send(1).is_ok());
    assert!(tx.try_send(2).is_ok());
    assert!(matches!(
        tx.try_send(3),
        Err(mpsc::error::TrySendError::Full(3))
    ));
    assert_eq!(rx.try_recv().ok(), Some(1));
    assert!(tx.try_send(3).is_ok());
}
