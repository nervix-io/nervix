//! The opaque byte cadence used by the paced interconnect fixture.
//!
//! Outside the layer order: a test harness.
//! - **Owns.** Deadlines for bounded inbound chunks at a configured byte rate, which late wakes
//!   leave unchanged and an idle sender moves.
//! - **Depends on.** The monotonic test clock and bounded duration arithmetic.
//! - **Must not know.** TLS, HTTP/2, Raft or the product's progress deadlines.

use std::time::Duration;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_primitives::time::Instant;

#[derive(Debug)]
pub(super) struct BytePace {
    bytes_per_second: u64,
    next_due: Option<Instant>,
}

/// How a chunk met the pacer that came to read it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ChunkArrival {
    /// It was already there, however late the pacer came.
    Ready,
    /// The sender had nothing for the pacer, which waited for this chunk.
    Awaited,
}

impl BytePace {
    pub(super) fn new(bytes_per_second: u64) -> Self {
        assert!(bytes_per_second > 0, "the pacer needs a nonzero rate");
        Self {
            bytes_per_second,
            next_due: None,
        }
    }

    /// When the next `bytes`, read at `read_at`, are due.
    ///
    /// Each chunk is due one interval after the one before it. A busy runtime wakes the pacer late,
    /// by many intervals at a high rate. A chunk that was ready meanwhile keeps its due time, which
    /// may have passed, so the chunks behind a late wake go at once until the schedule is caught
    /// up. Time the sender left idle is not caught up: the chunk that ends it goes promptly, and
    /// the schedule continues from there.
    pub(super) fn deadline(
        &mut self,
        bytes: usize,
        arrival: ChunkArrival,
        read_at: Instant,
    ) -> Instant {
        let bytes = u64::try_from(bytes).assured("one bounded read fits in u64");
        let nanos = bytes
            .checked_mul(1_000_000_000)
            .assured("one bounded chunk's nanoseconds fit in u64")
            .div_ceil(self.bytes_per_second);
        let interval = Duration::from_nanos(nanos);
        let deadline = match (self.next_due, arrival) {
            (None, _) => read_at + interval,
            (Some(due), ChunkArrival::Ready) => due + interval,
            (Some(due), ChunkArrival::Awaited) => (due + interval).max(read_at),
        };
        self.next_due = Some(deadline);
        deadline
    }
}
