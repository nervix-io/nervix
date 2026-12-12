//! A charge of transfer memory that waits for room in the node's total instead of being refused.
//!
//! Layer: data plane.
//!
//! - **Owns.** The wait of relay work for room in the node's total, how the wait ends when its work
//!   is cancelled, and the bound it waits within.
//! - **Depends on.** The executor's admission and the primitive boundary's timers.
//! - **Must not know.** What the charge pays for: acknowledgement watches, record storage, relays,
//!   deliveries or the interconnect protocol.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "remote deliveries charge their acknowledgement watches and record storage \
                  through this hold"
    )
)]

use std::future::Future;

use nervix_execution::{AdmissionError, DataKind, Reservation};

use super::*;

/// A charge of `bytes` of a transfer's bookkeeping that waits for room until `deadline`.
#[derive(Debug, Clone, Copy)]
pub(super) struct TransferHold {
    bytes: u64,
    deadline: Instant,
}

/// How a hold for transfer memory ended without a refusal.
#[derive(Debug)]
pub(super) enum TransferHolding {
    /// The node's total took the charge.
    Charged(Reservation),
    /// The work stopped needing the charge while it was held.
    Cancelled,
}

impl TransferHold {
    pub(super) fn new(bytes: u64, deadline: Instant) -> Self {
        Self { bytes, deadline }
    }

    /// Reserve the charge in the node's total as transfer work, holding the work back while the
    /// total has no room for it.
    ///
    /// Held work is neither charged nor refused: it waits in line, holding nothing, and takes its
    /// charge once the total has room for it, from Data or the Transfer Extra. It ends without a
    /// charge as soon as `cancelled` resolves. A charge transfer work could never hold is refused
    /// at once, and one still without room at its deadline is refused as without room.
    pub(super) async fn charge(
        self,
        executor: &Executor,
        cancelled: impl Future<Output = ()>,
    ) -> Result<TransferHolding, Report<AdmissionError>> {
        // A charge the total has room for takes it at once. Only a charge without room waits, and
        // its wait lives on the heap: every remote delivery builds this future, and the wait's
        // timer and place in line would otherwise grow each of them, and the stack that builds
        // them, by their size.
        match executor.try_reserve(DataKind::Transfer, self.bytes) {
            Ok(reservation) => return Ok(TransferHolding::Charged(reservation)),
            Err(refusal)
                if matches!(
                    refusal.current_context(),
                    AdmissionError::BudgetExhausted { .. }
                ) => {}
            Err(refusal) => return Err(refusal),
        }
        Box::pin(self.wait_for_room(executor, cancelled)).await
    }

    /// Wait in line for room for the charge, until `cancelled` resolves or the deadline passes.
    async fn wait_for_room(
        self,
        executor: &Executor,
        cancelled: impl Future<Output = ()>,
    ) -> Result<TransferHolding, Report<AdmissionError>> {
        let mut cancelled = std::pin::pin!(cancelled);
        let reserving = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait for room by the delivery's admission bound",
            timeout_at(
                self.deadline,
                executor.reserve(DataKind::Transfer, self.bytes),
            )
        );
        let mut reserving = std::pin::pin!(reserving);
        nervix_primitives::select! {
            biased;
            () = &mut cancelled => Ok(TransferHolding::Cancelled),
            reserved = &mut reserving => match reserved {
                Ok(reserved) => reserved.map(TransferHolding::Charged),
                // The deadline passed with the charge still in line: it was given up there, and
                // only room free now takes it.
                Err(_) => executor
                    .try_reserve(DataKind::Transfer, self.bytes)
                    .map(TransferHolding::Charged),
            },
        }
    }
}
