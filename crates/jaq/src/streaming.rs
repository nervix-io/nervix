//! Reading the values of a JSON or CBOR payload piece by piece, with jaq's own readers.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Where each value of a streaming format ends in a piece of its payload, read with
//!   jaq's slice reader, which tells how far it read, for JSON, and with jaq's byte reader on a
//!   source that counts what the reader took, for CBOR and for telling a value the piece cut off
//!   from a malformed one; where the space before a value ends; and the memory a value read this
//!   way holds.
//! - **Depends on.** `jaq-json`'s JSON readers, the `hifijson` lexer they read with, which decides
//!   what JSON space is, and `jaq-fmts`' CBOR reader, which decide what a value is. Nothing here
//!   reads JSON or CBOR syntax itself.
//! - **Must not know.** Programs, schemas, ingest groups or what a caller does with a value.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{io, mem::size_of};

use arch_into::ArchInto as _;
use bytes::Bytes;
use error_stack::Report;
use hifijson::{SliceLexer, token::Lex as _};
use jaq_fmts::read as jaq_read;
use jaq_json::{Num as JaqNum, Val as JaqVal};
use meticulous::OptionExt as _;
use thiserror::Error;

use crate::{JaqFormatError, JaqInput, JaqNativeFormat};

/// A format whose payload is a sequence of self-contained values, each of which ends where its own
/// syntax says: JSON values and CBOR data items. Only these are read piece by piece; every other
/// format needs its whole text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JaqStreamingFormat {
    Json,
    Cbor,
}

impl JaqStreamingFormat {
    pub fn native(self) -> JaqNativeFormat {
        match self {
            Self::Json => JaqNativeFormat::Json,
            Self::Cbor => JaqNativeFormat::Cbor,
        }
    }

    /// Reads the values of `piece`: bytes of a payload from where a value may start, holding the
    /// payload's last byte when `reach` says so.
    pub fn piece_values(self, piece: &[u8], reach: PieceReach) -> PieceValues<'_> {
        let json = match self {
            Self::Json => Some(jaq_json::read::Values::new(piece)),
            Self::Cbor => None,
        };
        PieceValues {
            format: self,
            piece,
            reach,
            json,
            read: 0,
        }
    }

    /// The bytes at the start of `bytes`, which start where a value may start, that are space
    /// before the next value: the JSON whitespace the lexer of jaq's JSON reader skips there. A
    /// comment jaq's reader also skips is not counted, so it stays with the value after it. CBOR
    /// has no space between its data items.
    pub fn leading_space(self, bytes: &[u8]) -> usize {
        match self {
            Self::Json => {
                let mut lexer = SliceLexer::new(bytes);
                lexer.eat_whitespace();
                bytes
                    .len()
                    .checked_sub(lexer.as_slice().len())
                    .assured("the lexer skips only bytes it was given")
            }
            Self::Cbor => 0,
        }
    }
}

impl JaqNativeFormat {
    /// The streaming format this format is, when it reads its payload value by value.
    pub fn streaming(self) -> Option<JaqStreamingFormat> {
        match self {
            Self::Json => Some(JaqStreamingFormat::Json),
            Self::Cbor => Some(JaqStreamingFormat::Cbor),
            Self::Yaml | Self::Toml | Self::Xml | Self::Raw => None,
        }
    }
}

/// Whether a piece of a payload holds the payload's last byte.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PieceReach {
    /// More of the payload follows the piece, so a value that reaches the piece's last byte may
    /// go on after it.
    More,
    /// The piece ends where the payload ends.
    PayloadEnd,
}

/// The values of one piece of a payload of a streaming format, read one at a time in payload
/// order.
///
/// A JSON piece is read with jaq's slice reader, as a whole payload always was, and a CBOR piece
/// with jaq's byte reader, which reads it as fast. Both tell where each value ends, so a caller
/// that reads the rest of the payload later starts the next piece exactly where this one stopped,
/// and reads nothing twice but a value a piece cut off. The first read that is not a value ends
/// the piece: a caller reads no further.
pub struct PieceValues<'p> {
    format: JaqStreamingFormat,
    piece: &'p [u8],
    reach: PieceReach,
    /// jaq's slice reader over a JSON piece. A CBOR piece is read one value at a time from where
    /// the previous value ended.
    json: Option<jaq_json::read::Values<'p>>,
    /// The bytes of the piece read so far: the next value starts here.
    read: usize,
}

impl std::fmt::Debug for PieceValues<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PieceValues")
            .field("format", &self.format)
            .field("piece_bytes", &self.piece.len())
            .field("reach", &self.reach)
            .field("read", &self.read)
            .finish_non_exhaustive()
    }
}

/// What the next read of a piece found.
#[derive(Debug)]
pub enum PieceValue {
    /// A complete value, which ends where [`PieceValues::read_bytes`] now stands.
    Value(JaqInput),
    /// The piece ends before the next value does. That value is read again from
    /// [`PieceValues::read_bytes`], in a piece that holds more of the payload after it.
    NeedMore,
    /// The payload holds no further value.
    End,
    /// The next value is malformed.
    Malformed(Report<JaqFormatError>),
}

impl PieceValues<'_> {
    /// Reads the next value of the piece.
    pub fn next_value(&mut self) -> PieceValue {
        match self.format {
            JaqStreamingFormat::Json => self.next_json(),
            JaqStreamingFormat::Cbor => self.next_cbor(),
        }
    }

    /// The bytes of the piece read so far: where the next value starts.
    pub fn read_bytes(&self) -> usize {
        self.read
    }

    fn next_json(&mut self) -> PieceValue {
        let values = self
            .json
            .as_mut()
            .verified("a JSON piece opens jaq's slice reader when it is created");
        let start = values.offset();
        let Some(read) = values.next() else {
            // Only space and comments remain, which the payload's next bytes may follow.
            return match self.reach {
                PieceReach::PayloadEnd => PieceValue::End,
                PieceReach::More => PieceValue::NeedMore,
            };
        };
        let end = values.offset();
        match read {
            Ok(value) => {
                let reaches_piece_end = end == self.piece.len();
                if self.reach == PieceReach::More && reaches_piece_end && ends_with_digits(&value) {
                    // The number may have more digits after the piece's last byte.
                    return PieceValue::NeedMore;
                }
                self.read = end;
                PieceValue::Value(JaqInput(value))
            }
            Err(error) => {
                if self.reach == PieceReach::More && self.cut_off(start) {
                    return PieceValue::NeedMore;
                }
                let error = io::Error::new(io::ErrorKind::InvalidData, error);
                PieceValue::Malformed(self.format.native().read_failure(error))
            }
        }
    }

    /// Whether the value that starts `start` bytes into the piece, which jaq's slice reader
    /// failed to read, is cut off by the piece's end rather than malformed. The slice reader
    /// reports a word the piece cuts off, such as `nu` of `null`, where the word starts, so jaq's
    /// byte reader, which tells the two apart, decides.
    fn cut_off(&self, start: usize) -> bool {
        let rest = self.piece.get(start..).unwrap_or_default();
        let read = read_one(self.format, rest, Input::Arriving);
        matches!(read, ValueEnd::NeedMore | ValueEnd::End)
    }

    fn next_cbor(&mut self) -> PieceValue {
        let rest = self.piece.get(self.read..).unwrap_or_default();
        let input = match self.reach {
            PieceReach::More => Input::Arriving,
            PieceReach::PayloadEnd => Input::Finished,
        };
        match read_one(self.format, rest, input) {
            ValueEnd::Value { value, end } => {
                self.read = self
                    .read
                    .checked_add(end)
                    .assured("a value ends within the piece it was read from");
                PieceValue::Value(JaqInput(value))
            }
            ValueEnd::NeedMore => PieceValue::NeedMore,
            ValueEnd::End => match self.reach {
                PieceReach::PayloadEnd => PieceValue::End,
                PieceReach::More => PieceValue::NeedMore,
            },
            ValueEnd::Malformed(error) => {
                PieceValue::Malformed(self.format.native().read_failure(error))
            }
        }
    }
}

/// Whether the bytes a reader is given are all the rest of the payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Input {
    /// More bytes may follow, so a value that reaches the last byte may not be complete.
    Arriving,
    /// The bytes are the whole rest of the payload.
    Finished,
}

/// What reading the first value of some bytes found.
enum ValueEnd {
    /// A complete value, which ends `end` bytes in.
    Value { value: JaqVal, end: usize },
    /// The bytes hold the start of a value, or only space before one, and the rest has not
    /// arrived.
    NeedMore,
    /// The value is malformed, as the reader's error says.
    Malformed(io::Error),
    /// The payload holds no further value.
    End,
}

/// The answer of a source that has no more bytes yet, which ends the read where it stands.
#[derive(Debug, Error)]
#[error("the payload's next bytes have not arrived yet")]
struct NoMoreBytesYet;

/// The bytes a jaq byte reader reads, counting how many it took.
struct CountingSource<'b> {
    bytes: &'b [u8],
    taken: usize,
    input: Input,
    /// Whether the source told the reader that the payload ended.
    ended: bool,
}

impl io::Read for CountingSource<'_> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let rest = self.bytes.get(self.taken..).unwrap_or_default();
        if rest.is_empty() {
            return match self.input {
                Input::Finished => {
                    self.ended = true;
                    Ok(0)
                }
                Input::Arriving => Err(io::Error::new(io::ErrorKind::WouldBlock, NoMoreBytesYet)),
            };
        }
        let count = rest.len().min(buffer.len());
        buffer[..count].copy_from_slice(&rest[..count]);
        self.taken = self
            .taken
            .checked_add(count)
            .assured("the source hands out at most the bytes it holds");
        Ok(count)
    }
}

impl io::BufRead for CountingSource<'_> {
    fn fill_buf(&mut self) -> io::Result<&[u8]> {
        Ok(self.bytes.get(self.taken..).unwrap_or_default())
    }

    fn consume(&mut self, amount: usize) {
        self.taken = self
            .taken
            .checked_add(amount)
            .assured("a reader consumes at most the bytes it was handed");
    }
}

/// Reads the first value of `bytes` with jaq's byte reader, and where it ends.
///
/// The reader takes exactly the bytes of a value, except after a number, whose end it sees only by
/// taking the byte that follows: that byte is not the number's, unless the payload ended there,
/// when there was none to take. Bytes that have not arrived stop the reader with the source's own
/// error, so a number at the end of arriving bytes, which more digits may continue, is never taken
/// as complete.
fn read_one(format: JaqStreamingFormat, bytes: &[u8], input: Input) -> ValueEnd {
    let mut source = CountingSource {
        bytes,
        taken: 0,
        input,
        ended: false,
    };
    let read = match format {
        JaqStreamingFormat::Json => jaq_json::read::read_many(&mut source).next(),
        JaqStreamingFormat::Cbor => jaq_read::cbor::read_many(&mut source).next(),
    };
    let value = match read {
        None => return ValueEnd::End,
        Some(Ok(value)) => value,
        Some(Err(error)) => {
            let arrived_whole = error
                .get_ref()
                .is_none_or(|cause| !cause.is::<NoMoreBytesYet>());
            if arrived_whole {
                return ValueEnd::Malformed(error);
            }
            return ValueEnd::NeedMore;
        }
    };
    let took_the_next_byte =
        format == JaqStreamingFormat::Json && ends_with_digits(&value) && !source.ended;
    let end = if took_the_next_byte {
        source
            .taken
            .checked_sub(1)
            .assured("the reader took the number's own bytes before the byte that ended it")
    } else {
        source.taken
    };
    ValueEnd::Value { value, end }
}

/// Whether a JSON value read whole ends with the digits of a number, whose end its reader sees only
/// at the byte after it. `NaN` and `Infinity` are words the reader matches exactly, and every other
/// value ends with a byte of its own.
fn ends_with_digits(value: &JaqVal) -> bool {
    match value {
        JaqVal::Num(JaqNum::Int(_) | JaqNum::BigInt(_) | JaqNum::Dec(_)) => true,
        JaqVal::Num(JaqNum::Float(_))
        | JaqVal::Null
        | JaqVal::Bool(_)
        | JaqVal::BStr(_)
        | JaqVal::TStr(_)
        | JaqVal::Arr(_)
        | JaqVal::Obj(_) => false,
    }
}

/// An overflow of a sum of in-memory sizes, which the memory the sizes describe rules out.
const BYTES_IN_MEMORY: &str = "sizes of values held in memory sum to less than the address space";

impl JaqInput {
    /// The bytes this value holds in memory: the node of every value in it, the bytes of every
    /// string and number kept as text, and the room every array and object keeps for its members.
    pub fn held_bytes(&self) -> u64 {
        let node: u64 = size_of::<JaqVal>().arch_into();
        node.checked_add(heap_bytes(&self.0))
            .assured(BYTES_IN_MEMORY)
    }
}

/// The bytes `value` keeps outside its own node.
fn heap_bytes(value: &JaqVal) -> u64 {
    // A shared allocation's two reference counts precede its value.
    let shared: u64 = (2 * size_of::<usize>()).arch_into();
    let node: u64 = size_of::<JaqVal>().arch_into();
    match value {
        JaqVal::Null | JaqVal::Bool(_) | JaqVal::Num(JaqNum::Int(_) | JaqNum::Float(_)) => 0,
        JaqVal::Num(JaqNum::BigInt(number)) => {
            let digits = number.bits().div_ceil(8);
            shared
                .checked_add(size_of_val(number.as_ref()).arch_into())
                .and_then(|bytes| bytes.checked_add(digits))
                .assured(BYTES_IN_MEMORY)
        }
        JaqVal::Num(JaqNum::Dec(text)) => {
            let text_bytes: u64 = text.capacity().arch_into();
            let string: u64 = size_of::<String>().arch_into();
            shared
                .checked_add(string)
                .and_then(|bytes| bytes.checked_add(text_bytes))
                .assured(BYTES_IN_MEMORY)
        }
        JaqVal::BStr(bytes) | JaqVal::TStr(bytes) => {
            let boxed: u64 = size_of::<Bytes>().arch_into();
            let content: u64 = bytes.len().arch_into();
            boxed.checked_add(content).assured(BYTES_IN_MEMORY)
        }
        JaqVal::Arr(items) => {
            let vector: u64 = size_of::<Vec<JaqVal>>().arch_into();
            let capacity: u64 = items.capacity().arch_into();
            let mut bytes = shared
                .checked_add(vector)
                .and_then(|bytes| bytes.checked_add(capacity.checked_mul(node)?))
                .assured(BYTES_IN_MEMORY);
            for item in items.iter() {
                bytes = bytes.checked_add(heap_bytes(item)).assured(BYTES_IN_MEMORY);
            }
            bytes
        }
        JaqVal::Obj(members) => {
            let map: u64 = size_of_val(members.as_ref()).arch_into();
            // Each member keeps its key, its value and its hash, and the index keeps one slot and
            // one control byte for it.
            let member: u64 = (2 * size_of::<JaqVal>() + 2 * size_of::<usize>() + 1).arch_into();
            let capacity: u64 = members.capacity().arch_into();
            let mut bytes = shared
                .checked_add(map)
                .and_then(|bytes| bytes.checked_add(capacity.checked_mul(member)?))
                .assured(BYTES_IN_MEMORY);
            for (key, value) in members.iter() {
                bytes = bytes
                    .checked_add(heap_bytes(key))
                    .and_then(|bytes| bytes.checked_add(heap_bytes(value)))
                    .assured(BYTES_IN_MEMORY);
            }
            bytes
        }
    }
}

#[cfg(test)]
#[path = "streaming_tests.rs"]
mod tests;
