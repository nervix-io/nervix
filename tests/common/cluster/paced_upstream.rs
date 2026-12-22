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
use tokio::io::AsyncWriteExt as _;

use super::byte_pace::{BytePace, ChunkArrival};

/// The most one read takes, which bounds how much goes at once while the schedule is on time.
const CHUNK_BYTES: usize = 1024;

/// One read from the accepted socket.
struct Chunk {
    /// Zero once the sender ended.
    bytes: usize,
    arrival: ChunkArrival,
}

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
            let chunk = self.read(&mut buffer).await?;
            if chunk.bytes == 0 {
                return self.outgoing.shutdown().await;
            }
            // Delaying each bounded chunk before writing prevents an initial unpaced burst.
            if !self.released.is_cancelled() {
                let due = self
                    .pace
                    .deadline(chunk.bytes, chunk.arrival, Instant::now());
                nervix_primitives::select! {
                    _ = self.released.cancelled() => {},
                    _ = sleep_until(due) => {},
                }
            }
            self.outgoing.write_all(&buffer[..chunk.bytes]).await?;
            forwarded(u64::try_from(chunk.bytes).assured("one bounded chunk's bytes fit in u64"));
        }
    }

    /// Reads the next chunk, and tells one the socket already held from one it had to wait for.
    async fn read(&self, buffer: &mut [u8]) -> io::Result<Chunk> {
        let mut arrival = ChunkArrival::Ready;
        loop {
            nervix_primitives::task::consume_budget().await;
            match self.incoming.try_read(buffer) {
                Ok(bytes) => return Ok(Chunk { bytes, arrival }),
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    arrival = ChunkArrival::Awaited;
                    self.incoming.readable().await?;
                }
                Err(error) => return Err(error),
            }
        }
    }
}
