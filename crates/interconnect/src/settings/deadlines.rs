//! The deadlines an exchange with another node may carry beyond the liveness of its peer.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The three kinds of deadline a caller may name for one exchange, how long a stream
//!   request may wait at the node that received it, and what bounds opening a duplex stream.
//! - **Depends on.** The monotonic clock of the execution primitives.
//! - **Must not know.** Message payloads, graph state, the operations deadlines bound or their
//!   retries.
#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the deadlines of node-to-node exchanges")
)]
use std::time::Duration;

use nervix_primitives::time::Instant;

/// What may end one exchange with another node before it is answered, beyond liveness.
///
/// The transport ends every exchange whose peer or connection is gone: its HTTP/2 pings and
/// application-health probes decide that a connection is gone, and membership that a peer left.
/// Nothing else ends an exchange unless its caller names one of these deadlines, and the caller
/// says which kind it is. A live peer that is slow, busy or applying backpressure costs the
/// exchange latency, never failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExchangeDeadline {
    /// The ceiling the operator set for the whole operation the exchange belongs to, such as an
    /// entity gate's deadline, a drain's or a shutdown's budget, or a backup's `TIMEOUT`.
    OperationCeiling(Instant),
    /// The deadline of a caller that still holds its input and waits for the answer, such as a
    /// client's state read. The caller answers its own caller with a typed retryable refusal.
    Caller(Instant),
    /// A timer the protocol itself defines, such as a Raft RPC's or a liveness probe's.
    Protocol(Instant),
}

impl ExchangeDeadline {
    /// The instant the exchange ends unanswered.
    pub fn at(self) -> Instant {
        match self {
            Self::OperationCeiling(at) | Self::Caller(at) | Self::Protocol(at) => at,
        }
    }

    /// How long the exchange may still wait, zero once the deadline passed.
    pub fn remaining(self) -> Duration {
        self.at().saturating_duration_since(Instant::now())
    }

    /// Which kind of deadline this is, without its instant.
    pub fn kind(self) -> ExchangeDeadlineKind {
        match self {
            Self::OperationCeiling(_) => ExchangeDeadlineKind::OperationCeiling,
            Self::Caller(_) => ExchangeDeadlineKind::Caller,
            Self::Protocol(_) => ExchangeDeadlineKind::Protocol,
        }
    }
}

/// Run `operation` to its end, or until `deadline` passes when its caller named one, reporting
/// the kind of deadline that ended it. Without a deadline only the operation itself ends it.
pub(crate) async fn within<F: std::future::Future>(
    deadline: Option<ExchangeDeadline>,
    operation: F,
) -> Result<F::Output, ExchangeDeadlineKind> {
    match deadline {
        Some(deadline) => nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            nervix_primitives::time::timeout_at(deadline.at(), operation)
        )
        .await
        .map_err(|_| deadline.kind()),
        None => Ok(operation.await),
    }
}

/// Resolve once `deadline` passes, with its kind; without a deadline, never. A `select!` arm on it
/// ends a wait only at the deadline its caller named.
pub(crate) async fn passed(deadline: Option<ExchangeDeadline>) -> ExchangeDeadlineKind {
    match deadline {
        Some(deadline) => {
            nervix_primitives::declare_timer!(
                deadline,
                "Bounds the wait by the operation's deadline",
                nervix_primitives::time::sleep_until(deadline.at())
            )
            .await;
            deadline.kind()
        }
        None => std::future::pending().await,
    }
}

/// The kind of [`ExchangeDeadline`] an exchange passed, as its failure reports it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::AsRefStr, strum::Display)]
#[strum(serialize_all = "snake_case")]
pub enum ExchangeDeadlineKind {
    OperationCeiling,
    Caller,
    Protocol,
}

/// How long a stream request may wait for others at the node that received it, for room, a permit
/// or another task, until that node has something to answer it with.
///
/// The request's sender names that time. It runs from the request's arrival, so waiting for room to
/// read the request uses it up as much as whatever its handler waits for. A node that has nothing
/// when the time is over says so and is done with the request. Saying so takes no memory on either
/// node, so no full memory class can keep it from the sender.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamRequestWait {
    arrived_at: Instant,
    ends_at: Instant,
}

impl StreamRequestWait {
    /// The wait of a request that arrives now and may wait as long as `allowed`, or nothing when
    /// the clock cannot tell an instant that far away.
    pub fn beginning(allowed: Duration) -> Option<Self> {
        let arrived_at = Instant::now();
        Some(Self {
            arrived_at,
            ends_at: arrived_at.checked_add(allowed)?,
        })
    }

    /// The instant the request reached this node.
    pub fn arrived_at(self) -> Instant {
        self.arrived_at
    }

    /// The instant the wait is over.
    pub fn ends_at(self) -> Instant {
        self.ends_at
    }

    /// The end of the wait as the deadline of the caller that named it.
    pub(crate) fn deadline(self) -> ExchangeDeadline {
        ExchangeDeadline::Caller(self.ends_at)
    }
}

/// What bounds opening one duplex stream, independently of its lifetime.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DuplexSetupDeadline {
    /// Open the link within this transport's connection-setup budget, the liveness of dialing.
    ConnectionSetup,
    /// Open it with no bound beyond liveness: the link's owner waits for its peer while the peer
    /// and its connection live, and a deadline of its own, if any, is the one it passes.
    Liveness,
}
