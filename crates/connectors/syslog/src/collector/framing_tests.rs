//! What a Syslog collector puts on a stream connection, against an independent reader of RFC 6587
//! and the listener's own decoder.
//!
//! Layer: test harness.
//! - **Owns.** Bounded scripts of a connection that takes its writes in parts of any size and breaks
//!   at any byte, the reader that says which frames such a connection carried, and what the
//!   collector must report of the frame it broke in.
//! - **Depends on.** The payload check, the frame and the stream writer of an opened collector, and
//!   the listener's stream frame decoder.
//! - **Must not know.** Graph, registry or host internals.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test boundary declared above")
)]

use std::{
    io::{ErrorKind, IoSlice},
    pin::Pin,
    task::Poll,
};

use bytes::BufMut as _;
use meticulous::ResultExt as _;
use nervix_primitives::runtime::Builder;
use nonzero_ext::nonzero;
use tokio::io::AsyncWrite;

use super::{
    tests::{entries, opened},
    *,
};
use crate::listener::{StreamFrameDecoder, SyslogListenerSettings};

/// How a connection takes one write.
#[derive(Debug, Clone, Copy, bolero::TypeGenerator)]
struct Take {
    /// It is busy once before it takes the write.
    busy: bool,
    /// It takes at most this many bytes and one more.
    most: u8,
}

/// Where a connection breaks.
#[derive(Debug, Clone, Copy, bolero::TypeGenerator)]
struct Break {
    /// How many bytes it takes first, counted around the end of the whole stream.
    after: u16,
    /// Whether it still flushes the last byte it took.
    flushes: bool,
}

#[derive(Debug, Clone, bolero::TypeGenerator)]
struct Payload {
    first: u8,
    rest: Vec<u8>,
}

impl Payload {
    /// The payload a record carries under `framing`. RFC 6587 has no octet count for an empty
    /// message, so an octet-counted payload always holds its first byte.
    fn bytes(&self, framing: SyslogFraming) -> Vec<u8> {
        match framing {
            SyslogFraming::OctetCounting => [&[self.first], self.rest.as_slice()].concat(),
            SyslogFraming::NonTransparent => self.rest.clone(),
        }
    }
}

/// The records of one collector and the connection they are written to.
#[derive(Debug, Clone, bolero::TypeGenerator)]
struct FramingScript {
    non_transparent: bool,
    payloads: Vec<Payload>,
    /// Whether the connection takes several buffers in one write, as a socket does.
    vectored: bool,
    /// How it takes its writes, in turn. Without any it takes each one whole.
    takes: Vec<Take>,
    breaks: Option<Break>,
}

impl FramingScript {
    fn framing(&self) -> (SyslogFraming, &'static str) {
        if self.non_transparent {
            (SyslogFraming::NonTransparent, "non-transparent")
        } else {
            (SyslogFraming::OctetCounting, "octet-counting")
        }
    }

    /// Writes every payload its framing can hold until the connection breaks. The connection then
    /// carries exactly the frames reported as written and the part of the next one it took, and the
    /// failure says at which step the frame broke, whether any of it was taken, and why.
    async fn check(&self) {
        let (framing, declared) = self.framing();
        let collector = opened(entries(&[
            ("protocol", "tcp"),
            ("addr", "127.0.0.1:6514"),
            ("framing", declared),
        ]))
        .await
        .assured("the client is valid");
        let mut held = Vec::new();
        for payload in &self.payloads {
            let payload = payload.bytes(framing);
            let holds = !self.non_transparent || !payload.contains(&b'\n');
            assert_eq!(collector.validate_payload(&payload).is_ok(), holds);
            if holds {
                held.push(payload);
            }
        }
        let mut connection = ScriptedConnection::new(self, stream_length(framing, &held));

        let mut written = 0;
        let mut failed = None;
        for payload in &held {
            match collector
                .write_stream(&mut connection, StreamFrame::new(framing, payload))
                .await
            {
                Ok(()) => {
                    assert_eq!(connection.flushed, connection.taken.len());
                    written += 1;
                }
                Err(failure) => {
                    failed = Some(failure);
                    break;
                }
            }
        }

        let (frames, part) = read_back(framing, &connection.taken);
        assert_eq!(
            listener_reads(framing, &connection.taken),
            as_lines_end(framing, &frames)
        );
        let Some(failure) = failed else {
            assert_eq!(frames, held);
            assert!(part.is_empty());
            return;
        };
        assert!(connection.is_broken());
        let step = failure.error.downcast_ref::<SyslogWriteError>();
        let taken_whole = frames.len() > written;
        if taken_whole {
            assert_eq!(step, Some(&SyslogWriteError::Flush));
            assert_eq!(frames, held[..=written]);
            assert!(part.is_empty());
        } else {
            assert_eq!(step, Some(&SyslogWriteError::Write));
            assert_eq!(frames, held[..written]);
            assert!(is_part_of_frame(framing, part, &held[written]));
        }
        assert_eq!(
            failure.transfer,
            FrameTransfer::Stream {
                partly_written: taken_whole || !part.is_empty()
            }
        );
        let reset = failure
            .error
            .downcast_ref::<std::io::Error>()
            .assured("the connection's own error stays beneath the step");
        assert_eq!(reset.kind(), ErrorKind::ConnectionReset);
    }
}

/// A connection that takes its writes as its script says, and answers a reset once it broke.
struct ScriptedConnection {
    vectored: bool,
    takes: Vec<Take>,
    next: usize,
    was_busy: bool,
    /// How many bytes it takes before it breaks, when it does.
    breaks_at: Option<usize>,
    flushes_at_break: bool,
    taken: Vec<u8>,
    flushed: usize,
}

impl ScriptedConnection {
    /// The connection of `script`, which breaks at one of the `length` bytes its payloads need or
    /// right after the last one.
    fn new(script: &FramingScript, length: usize) -> Self {
        let mut takes = script.takes.clone();
        if takes.is_empty() {
            takes.push(Take {
                busy: false,
                most: u8::MAX,
            });
        }
        Self {
            vectored: script.vectored,
            takes,
            next: 0,
            was_busy: false,
            breaks_at: script
                .breaks
                .map(|breaks| usize::from(breaks.after) % (length + 1)),
            flushes_at_break: script.breaks.is_some_and(|breaks| breaks.flushes),
            taken: Vec::new(),
            flushed: 0,
        }
    }

    fn is_broken(&self) -> bool {
        self.breaks_at == Some(self.taken.len())
    }

    fn take(
        &mut self,
        context: &mut std::task::Context<'_>,
        buffers: &[IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
        if self.is_broken() {
            return Poll::Ready(Err(ErrorKind::ConnectionReset.into()));
        }
        let take = self.takes[self.next];
        if take.busy && !self.was_busy {
            self.was_busy = true;
            context.waker().wake_by_ref();
            return Poll::Pending;
        }
        self.was_busy = false;
        self.next = (self.next + 1) % self.takes.len();
        let mut room = usize::from(take.most) + 1;
        if let Some(end) = self.breaks_at {
            room = room.min(end - self.taken.len());
        }
        let before = self.taken.len();
        for buffer in buffers {
            let part = buffer.len().min(room);
            self.taken.extend_from_slice(&buffer[..part]);
            room -= part;
        }
        Poll::Ready(Ok(self.taken.len() - before))
    }
}

impl AsyncWrite for ScriptedConnection {
    fn poll_write(
        mut self: Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
        buffer: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        self.take(context, &[IoSlice::new(buffer)])
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
        buffers: &[IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
        self.take(context, buffers)
    }

    fn is_write_vectored(&self) -> bool {
        self.vectored
    }

    fn poll_flush(
        mut self: Pin<&mut Self>,
        _context: &mut std::task::Context<'_>,
    ) -> Poll<std::io::Result<()>> {
        if self.is_broken() && !self.flushes_at_break {
            return Poll::Ready(Err(ErrorKind::ConnectionReset.into()));
        }
        self.flushed = self.taken.len();
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(
        self: Pin<&mut Self>,
        _context: &mut std::task::Context<'_>,
    ) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

/// The payloads of the whole frames `stream` holds as RFC 6587 defines them, and the bytes of the
/// frame it ends in.
fn read_back(framing: SyslogFraming, stream: &[u8]) -> (Vec<Vec<u8>>, &[u8]) {
    let mut frames = Vec::new();
    let mut rest = stream;
    loop {
        let read = match framing {
            SyslogFraming::OctetCounting => read_octet_counted(rest),
            SyslogFraming::NonTransparent => rest
                .iter()
                .position(|byte| *byte == b'\n')
                .map(|trailer| (&rest[..trailer], &rest[trailer + 1..])),
        };
        let Some((payload, after)) = read else {
            return (frames, rest);
        };
        frames.push(payload.to_vec());
        rest = after;
    }
}

/// The payload of the octet-counted frame `stream` starts with, and the bytes after it, once the
/// stream holds all of it.
fn read_octet_counted(stream: &[u8]) -> Option<(&[u8], &[u8])> {
    let space = stream.iter().position(|byte| *byte == b' ')?;
    assert!(space <= SYSLOG_FRAME_LIMITS.octet_count_digits());
    let mut count = 0;
    for digit in &stream[..space] {
        assert!(digit.is_ascii_digit(), "an octet count holds only digits");
        count = count * 10 + usize::from(digit - b'0');
    }
    assert_ne!(
        stream.first(),
        Some(&b'0'),
        "an octet count has no leading zero"
    );
    stream[space + 1..].split_at_checked(count)
}

/// The frames a listener whose client declares `framing` reads from `stream`.
fn listener_reads(framing: SyslogFraming, stream: &[u8]) -> Vec<Vec<u8>> {
    const FRAMED: &str = "the listener frames whatever the collector wrote";
    let mut decoder = StreamFrameDecoder::new(
        nonzero!(1024usize),
        Some(framing),
        SyslogListenerSettings::default().read_chunk_bytes(),
    );
    let mut frames = Vec::new();
    let mut rest = stream;
    loop {
        while let Some(frame) = decoder.next_frame().assured(FRAMED) {
            frames.push(frame);
        }
        if rest.is_empty() {
            return frames;
        }
        let mut buffer = decoder.read_buffer().assured(FRAMED);
        let read = rest.len().min(buffer.remaining_mut());
        buffer.put_slice(&rest[..read]);
        rest = &rest[read..];
    }
}

/// `payloads` as a listener hands them on. Some senders end a non-transparent frame with CR LF, so
/// the listener takes one CR before the LF for a part of the frame's end.
fn as_lines_end(framing: SyslogFraming, payloads: &[Vec<u8>]) -> Vec<Vec<u8>> {
    let mut lines = Vec::with_capacity(payloads.len());
    for payload in payloads {
        let line = match framing {
            SyslogFraming::OctetCounting => payload.as_slice(),
            SyslogFraming::NonTransparent => payload.strip_suffix(b"\r").unwrap_or(payload),
        };
        lines.push(line.to_vec());
    }
    lines
}

/// Whether `part` is how the frame of `payload` starts, short of the whole frame.
fn is_part_of_frame(framing: SyslogFraming, part: &[u8], payload: &[u8]) -> bool {
    match framing {
        SyslogFraming::OctetCounting => {
            let count = payload.len().to_string();
            match part.iter().position(|byte| *byte == b' ') {
                Some(space) => {
                    let sent = &part[space + 1..];
                    part[..space] == *count.as_bytes()
                        && sent.len() < payload.len()
                        && payload.starts_with(sent)
                }
                None => count.as_bytes().starts_with(part),
            }
        }
        SyslogFraming::NonTransparent => payload.starts_with(part),
    }
}

/// How many bytes RFC 6587 needs for `payloads`.
fn stream_length(framing: SyslogFraming, payloads: &[Vec<u8>]) -> usize {
    let mut length = 0;
    for payload in payloads {
        length += payload.len()
            + match framing {
                SyslogFraming::OctetCounting => payload.len().to_string().len() + 1,
                SyslogFraming::NonTransparent => 1,
            };
    }
    length
}

fn runtime() -> nervix_primitives::runtime::Runtime {
    Builder::new_current_thread()
        .enable_all()
        .build()
        .assured("the test process can create its current-thread runtime")
}

/// Every byte two frames need is one the connection can break at, whether it takes one byte, a few
/// or all of a write, and whether it flushed the last one.
#[test]
fn a_connection_broken_at_any_byte_carries_whole_frames_and_an_exact_part() {
    let runtime = runtime();
    // Both payload lengths sit at a boundary of the count's digits.
    let payloads = vec![
        Payload {
            first: b'<',
            rest: vec![b'a'; 8],
        },
        Payload {
            first: b'7',
            rest: vec![b' '; 9],
        },
    ];
    for non_transparent in [false, true] {
        for after in 0..=24 {
            for (vectored, most) in [(false, 0), (true, 2), (true, u8::MAX)] {
                for flushes in [false, true] {
                    let script = FramingScript {
                        non_transparent,
                        payloads: payloads.clone(),
                        vectored,
                        takes: vec![Take { busy: true, most }],
                        breaks: Some(Break { after, flushes }),
                    };
                    runtime.block_on(script.check());
                }
            }
        }
    }
}

#[test]
fn bolero_a_collector_writes_the_frames_rfc_6587_reads_back() {
    let runtime = runtime();
    bolero::check!()
        .with_iterations(256)
        .with_max_len(512)
        .with_type::<FramingScript>()
        .for_each(|script| runtime.block_on(script.check()));
}
