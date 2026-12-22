//! The paced direction of one interconnect connection.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** Reading bounded chunks from the accepted socket, holding each until it is due and
//!   writing it to the private target, until the sender ends or the scenario releases the cadence.
//! - **Depends on.** The byte schedule and primitive sockets, timers and cancellation.
//! - **Must not know.** TLS records, HTTP/2 frames, Raft entries or product deadlines.

use std::io;

use meticulous::ResultExt as _;
use nervix_primitives::{
    net::tcp::{OwnedReadHalf, OwnedWriteHalf},
    sync::CancellationToken,
    time::{Instant, sleep_until},
};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

use super::byte_pace::BytePace;

/// The most one read takes, which bounds how much goes at once while the schedule is on time.
const CHUNK_BYTES: usize = 1024;

/// One connection's inbound bytes, forwarded to its target at the configured rate.
pub(super) struct PacedUpstream {
    incoming: OwnedReadHalf,
    outgoing: OwnedWriteHalf,
    pace: BytePace,
    /// Cancelled once the scenario releases the cadence.
    released: CancellationToken,
}

impl PacedUpstream {
    pub(super) fn new(
        incoming: OwnedReadHalf,
        outgoing: OwnedWriteHalf,
        bytes_per_second: u64,
        released: CancellationToken,
    ) -> Self {
        Self {
            incoming,
            outgoing,
            pace: BytePace::new(bytes_per_second),
            released,
        }
    }

    /// Forwards until the sender ends, and tells `forwarded` the bytes of each chunk it wrote.
    pub(super) async fn forward(mut self, mut forwarded: impl FnMut(u64)) -> io::Result<()> {
        let mut buffer = [0_u8; CHUNK_BYTES];
        loop {
            nervix_primitives::task::consume_budget().await;
            let count = self.incoming.read(&mut buffer).await?;
            if count == 0 {
                return self.outgoing.shutdown().await;
            }
            // Delaying each bounded chunk before writing prevents an initial unpaced burst.
            if !self.released.is_cancelled() {
                nervix_primitives::select! {
                    _ = self.released.cancelled() => {},
                    _ = sleep_until(self.pace.deadline(count, Instant::now())) => {},
                }
            }
            self.outgoing.write_all(&buffer[..count]).await?;
            forwarded(u64::try_from(count).assured("one bounded chunk's bytes fit in u64"));
        }
    }
}
