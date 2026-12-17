//! How one wait of a relay interaction takes input, and the wait of a consumer that cannot read its
//! domain clock.
//!
//! Layer: data plane.
//!
//! - **Owns.** Whether a wait dequeues relay input and releases or times collected input.
//! - **Depends on.** The relay interaction's own wait and its consumer's command drain policy.
//! - **Must not know.** Why a consumer cannot read its clock, or what it does with its work.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use super::{
    RelayCommandDrain, RelayInteraction, RelayInteractionCommand, RelayInteractionFailure,
    RelayInteractionWork, RuntimeWake,
};

/// How one wait of a relay interaction takes input.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RelayIntake {
    /// Takes new input and releases collected input when its collection is due.
    Receive,
    /// Takes no new input; collected input is still released when its collection is due.
    Pause,
    /// Takes no new input and neither releases collected input nor waits for its collection,
    /// while the consumer cannot read the domain clock its collections are timed by.
    Hold,
}

impl RelayIntake {
    pub(super) const fn of(receive_input: bool) -> Self {
        if receive_input {
            Self::Receive
        } else {
            Self::Pause
        }
    }

    pub(super) const fn receives(self) -> bool {
        matches!(self, Self::Receive)
    }

    pub(super) const fn releases_collections(self) -> bool {
        !matches!(self, Self::Hold)
    }
}

impl<C: RelayInteractionCommand> RelayInteraction<C> {
    /// Returns the next control or wake event while the consumer cannot read its domain clock: no
    /// relay input is dequeued, and collected input is neither released nor timed, because its
    /// collections read the same clock. Commands, stops, shutdown and force flushes still reach the
    /// consumer, and so does `wake`, which then holds only physical deadlines.
    pub(in crate::runtime) async fn next_holding_input(
        &mut self,
        wake: RuntimeWake,
    ) -> Result<RelayInteractionWork<C>, RelayInteractionFailure> {
        self.next_with_intake(wake, RelayIntake::Hold, |command| {
            if command.drain_inputs_before_handling() {
                RelayCommandDrain::Ready
            } else {
                RelayCommandDrain::Skip
            }
        })
        .await
    }
}
