//! The requests no wait could end.

use thiserror::Error;

/// Why staging room was refused. A full area is never a reason: the request waits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum RoomRefusal {
    #[error("{asked} blocks of staging room were asked for, and the whole area has {area}")]
    LargerThanArea { asked: u64, area: u64 },
    #[error("{asked} blocks were asked of a staging claim that has {left} left")]
    BeyondClaim { asked: u64, left: u64 },
}
