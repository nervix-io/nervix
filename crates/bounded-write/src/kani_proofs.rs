//! The `write_with` proof establishes the empty starting state and classifies the final one.
//! Each `Write::write` proof starts with any valid prefix of at most eight bytes, which covers
//! the result of zero, one or two writes. A step preserves the limit and the buffer bounds.
//! Together the checks cover every sequence of up to three writes and its encoder result.

use std::{io::Write as _, num::NonZeroUsize};

use super::{BoundedWrite, BoundedWriter};

const MAX_WRITES: usize = 3;
const MAX_CHUNK_BYTES: usize = 4;
const MAX_PREFIX_BEFORE_WRITE: usize = (MAX_WRITES - 1) * MAX_CHUNK_BYTES;
const MAX_ENCODING_BYTES: usize = MAX_WRITES * MAX_CHUNK_BYTES;

struct Buffer {
    bytes: [u8; MAX_ENCODING_BYTES],
    len: usize,
    capacity: usize,
    limit: NonZeroUsize,
}

impl Buffer {
    fn symbolic(max_len: usize) -> Self {
        let len = usize::from(kani::any::<u8>());
        let capacity = usize::from(kani::any::<u8>());
        let limit = usize::from(kani::any::<u8>());
        kani::assume(len <= max_len && len <= capacity);
        kani::assume(capacity <= limit && limit <= MAX_ENCODING_BYTES);
        kani::assume(limit > 0);
        let Some(limit) = NonZeroUsize::new(limit) else {
            panic!("the proof assumes a positive limit");
        };
        Self {
            bytes: kani::any(),
            len,
            capacity,
            limit,
        }
    }

    fn writer(&self, reached: bool) -> BoundedWriter {
        let mut bytes = Vec::with_capacity(self.capacity);
        bytes.extend_from_slice(&self.bytes[..self.len]);
        BoundedWriter {
            bytes,
            limit: self.limit,
            reached,
        }
    }

    fn byte_at(&self, index: usize) -> Option<u8> {
        self.bytes[..self.len].get(index).copied()
    }

    fn check_bounds(&self, writer: &BoundedWriter, len: usize) {
        assert!(writer.len() == len, "the retained length is exact");
        assert!(writer.limit == self.limit, "the limit is preserved");
        assert!(
            len <= writer.bytes.capacity() && writer.bytes.capacity() <= self.limit.get(),
            "the capacity remains within the buffer bounds"
        );
    }
}

struct Chunk {
    bytes: [u8; MAX_CHUNK_BYTES],
    len: usize,
}

impl Chunk {
    fn symbolic() -> Self {
        let len = usize::from(kani::any::<u8>());
        kani::assume(len <= MAX_CHUNK_BYTES);
        Self {
            bytes: kani::any(),
            len,
        }
    }

    fn as_slice(&self) -> &[u8] {
        &self.bytes[..self.len]
    }
}

// The index is independent of the buffer and chunk. Checking it proves equality at every
// retained byte, while the length checks prove there are no missing or extra bytes.
fn byte_index() -> usize {
    let index = usize::from(kani::any::<u8>());
    kani::assume(index < MAX_ENCODING_BYTES);
    index
}

#[kani::proof]
fn a_fitting_write_appends_the_whole_chunk() {
    let prefix = Buffer::symbolic(MAX_PREFIX_BEFORE_WRITE);
    let chunk = Chunk::symbolic();
    let required = prefix.len + chunk.len;
    kani::assume(required <= prefix.limit.get());
    let index = byte_index();
    let expected_byte = if index < prefix.len {
        prefix.byte_at(index)
    } else {
        chunk.as_slice().get(index - prefix.len).copied()
    };

    let mut writer = prefix.writer(false);
    let written = writer.write(chunk.as_slice());
    assert!(
        written.ok() == Some(chunk.len),
        "a fitting write returns its whole length"
    );
    assert!(
        !writer.reached,
        "the next write can still use available room"
    );
    prefix.check_bounds(&writer, required);
    assert!(
        writer.bytes.get(index).copied() == expected_byte,
        "the result contains the prefix followed by the chunk"
    );

    kani::cover!(
        chunk.len == 0 && required == prefix.limit.get(),
        "an empty write at the limit succeeds"
    );
    kani::cover!(
        chunk.len > 0 && required == prefix.limit.get(),
        "a nonempty write fits exactly"
    );
    kani::cover!(
        prefix.len > 0 && required > prefix.capacity,
        "a fitting write grows a nonempty buffer"
    );
}

#[kani::proof]
fn a_crossing_or_later_write_preserves_the_prefix() {
    let prefix = Buffer::symbolic(MAX_PREFIX_BEFORE_WRITE);
    let chunk = Chunk::symbolic();
    let reached = kani::any::<bool>();
    let required = prefix.len + chunk.len;
    kani::assume(reached || required > prefix.limit.get());
    let index = byte_index();

    let mut writer = prefix.writer(reached);
    let written = writer.write(chunk.as_slice());
    assert!(
        written.is_err(),
        "a crossing write and every later write are refused"
    );
    assert!(writer.reached, "the refusal is remembered");
    prefix.check_bounds(&writer, prefix.len);
    assert!(
        writer.bytes.get(index).copied() == prefix.byte_at(index),
        "refusal preserves every retained byte"
    );

    kani::cover!(
        !reached && prefix.len > 0,
        "a crossing leaves an earlier prefix intact"
    );
    kani::cover!(
        reached && chunk.len == 0,
        "an empty write after refusal is refused"
    );
    kani::cover!(
        reached && chunk.len > 0 && required <= prefix.limit.get(),
        "a later nonempty write that would fit is refused"
    );
}

struct EncoderFailure(u8);

#[kani::proof]
fn write_with_starts_empty_and_classifies_the_encoder_result() {
    let final_buffer = Buffer::symbolic(MAX_ENCODING_BYTES);
    let reached = kani::any::<bool>();
    let encoder_error = kani::any::<Option<u8>>();
    let index = byte_index();
    let outcome = BoundedWriter::write_with(final_buffer.limit, |writer| {
        assert!(
            writer.is_empty() && writer.bytes.capacity() == 0,
            "the initial buffer is empty"
        );
        assert!(
            writer.limit == final_buffer.limit && !writer.reached,
            "the initial limit is active"
        );
        // Supply any state the write transition can leave when the encoder returns.
        *writer = final_buffer.writer(reached);
        match encoder_error {
            Some(error) => Err(EncoderFailure(error)),
            None => Ok(()),
        }
    });

    if reached {
        assert!(
            matches!(outcome, Ok(BoundedWrite::LimitReached)),
            "a refusal takes precedence over either encoder result"
        );
    } else if let Some(expected) = encoder_error {
        assert!(
            matches!(outcome, Err(EncoderFailure(error)) if error == expected),
            "the encoder error is preserved"
        );
    } else {
        let Ok(BoundedWrite::Complete(bytes)) = outcome else {
            panic!("a successful fitting encoding completes");
        };
        assert!(
            bytes.len() == final_buffer.len,
            "the completed length is exact"
        );
        assert!(
            bytes.get(index).copied() == final_buffer.byte_at(index),
            "the completed bytes are exact"
        );
    }

    kani::cover!(
        final_buffer.len == 0 && !reached && encoder_error.is_none(),
        "no writes completes"
    );
    kani::cover!(
        final_buffer.len > 0 && !reached && encoder_error.is_none(),
        "accepted output completes"
    );
    kani::cover!(
        final_buffer.len == 0 && !reached && encoder_error.is_some(),
        "encoder fails before writing"
    );
    kani::cover!(
        final_buffer.len > 0 && !reached && encoder_error.is_some(),
        "encoder fails after accepted output"
    );
    kani::cover!(
        reached && encoder_error.is_none(),
        "encoder swallows a refusal and returns success"
    );
    kani::cover!(
        reached && encoder_error.is_some(),
        "encoder returns an independent error after refusal"
    );
}

#[kani::proof]
fn the_third_write_is_refused_after_a_crossing() {
    let Some(limit) = NonZeroUsize::new(3) else {
        panic!("three bytes is a positive limit");
    };
    let prefix = kani::any::<[u8; 2]>();
    let crossing = kani::any::<[u8; 2]>();
    let next = kani::any::<[u8; 1]>();
    let outcome = BoundedWriter::write_with(limit, |writer| {
        assert!(
            writer.write(&prefix).ok() == Some(prefix.len()),
            "the first two bytes fit"
        );
        assert!(
            writer.write(&crossing).is_err(),
            "two more bytes cross the limit"
        );
        assert!(
            writer.write(&next).is_err(),
            "the later one-byte chunk is refused"
        );
        assert!(
            writer.bytes.as_slice() == prefix,
            "only the first chunk is retained"
        );
        Ok::<(), EncoderFailure>(())
    });
    assert!(matches!(outcome, Ok(BoundedWrite::LimitReached)));
    kani::cover!(
        matches!(outcome, Ok(BoundedWrite::LimitReached)),
        "the three-write sequence remembers the refusal"
    );
}
