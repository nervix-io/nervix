//! The body of an outside system's answer that a connector reads whole, within a bound its entity
//! declares.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The bytes of such a body as its chunks arrive, the refusal of a chunk that would
//!   take the body past its bound, an allocation that doubles as the body grows but never passes
//!   the bound, and the body's count on its connector's held-memory line.
//! - **Depends on.** The held-memory line the host hands a connector.
//! - **Must not know.** Transports, how a body arrives, which entity reads it, or what a body past
//!   its bound means: the connector that reads the chunks reports that as its own failure.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use arch_into::ArchInto as _;
use meticulous::OptionExt as _;
use nervix_execution::{HeldBytes, HeldLine};

/// The body of an outside system's answer that a connector reads whole, chunk by chunk, within the
/// bound its entity declares, counted on the connector's held-memory line until it is dropped.
///
/// The body's allocation doubles as chunks arrive, as a vector's does, but stops at the bound, so
/// what the body holds, and what its line counts for it, never passes the bound however its chunks
/// arrive.
#[derive(Debug)]
pub struct BoundedBody {
    bytes: Vec<u8>,
    /// The most bytes the body holds, and the most its allocation grows to.
    bound: usize,
    /// What the body's allocation holds, on the connector's held-memory line.
    held: Option<HeldBytes>,
}

/// What became of a chunk offered to a [`BoundedBody`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use = "a chunk past the bound is not part of the body, so the read cannot end with it"]
pub enum BodyChunk {
    /// The chunk is part of the body.
    Taken,
    /// The chunk would take the body past its bound: the body did not take it and is unchanged.
    PastBound,
}

/// The bytes a [`BoundedBody`] read, and what still counts their allocation on the held-memory
/// line for as long as its owner keeps it.
#[derive(Debug)]
pub struct ReadBody {
    pub bytes: Vec<u8>,
    pub held: Option<HeldBytes>,
}

impl BoundedBody {
    /// A body that holds nothing yet, bounded by `bound` bytes and counted on `line` as it grows.
    pub fn empty(bound: u64, line: Option<&HeldLine>) -> Self {
        Self {
            bytes: Vec::new(),
            bound: bound.arch_into(),
            held: line.map(|line| line.hold(0)),
        }
    }

    /// Appends `chunk` when the body stays within its bound with it.
    ///
    /// When the allocation must grow, it doubles, as a vector's does, or grows to exactly what the
    /// body and the chunk need when that is more, but never past the bound.
    pub fn take(&mut self, chunk: &[u8]) -> BodyChunk {
        let remaining = self
            .bound
            .checked_sub(self.bytes.len())
            .verified("every chunk taken so far kept the body within its bound");
        if chunk.len() > remaining {
            return BodyChunk::PastBound;
        }
        let needed = self
            .bytes
            .len()
            .checked_add(chunk.len())
            .verified("the body and the chunk together stay within the bound checked above");
        if needed > self.bytes.capacity() {
            let doubled = self.bytes.capacity().checked_mul(2).assured(
                "an allocation of bytes never passes isize::MAX, so twice its capacity fits usize",
            );
            let grown = doubled.max(needed).min(self.bound);
            let additional = grown
                .checked_sub(self.bytes.len())
                .verified("the grown allocation holds at least the body and the chunk");
            self.bytes.reserve_exact(additional);
            if let Some(held) = self.held.as_mut() {
                held.resize(self.bytes.capacity().arch_into());
            }
        }
        self.bytes.extend_from_slice(chunk);
        BodyChunk::Taken
    }

    /// The bytes the body holds so far.
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// The bytes the body read, with the count of their allocation, which stays on the
    /// held-memory line for as long as the caller keeps it.
    pub fn into_read(self) -> ReadBody {
        let Self { bytes, held, .. } = self;
        ReadBody { bytes, held }
    }
}

#[cfg(test)]
#[path = "bounded_body_tests.rs"]
mod tests;
