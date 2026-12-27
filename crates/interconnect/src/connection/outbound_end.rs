//! How one outbound pool connection ends.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** When a slot stops offering its connection for new streams, why it does, and how the
//!   connection finishes the streams it still carries before it closes.
//! - **Depends on.** The parent connection state's connections, the stream slots each one counts,
//!   and the transport's tasks and forced close.
//! - **Must not know.** Dialing, when the slot dials again, or what a stream carries.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use nervix_primitives::sync::{CancellationToken, StdArc};
use tracing::Instrument as _;

use super::{ClientConnection, TransportState};

/// Why a slot no longer offers its connection for new streams.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum OutboundConnectionEnd {
    /// The peer takes no new stream on it, as after it replaced its credentials, and finishes the
    /// ones it carries.
    Refused,
    /// This node retires it, or it closed.
    Retired,
}

/// Waits until a slot has to stop offering its connection, and says why. A kept connection still
/// carries health probes. Refresh its relay binding once a delivery needs it and membership lists
/// the peer again.
pub(super) async fn wait_for_outbound_connection_end(
    relay_rebind: &CancellationToken,
    peer_returned: impl Future<Output = ()>,
    slot_retired: &CancellationToken,
    admission_closed: &CancellationToken,
    connection_closed: &CancellationToken,
    streams_refused: &CancellationToken,
) -> OutboundConnectionEnd {
    let relay_binding_ended = async {
        relay_rebind.cancelled().await;
        peer_returned.await;
    };
    nervix_primitives::select! {
        biased;
        () = relay_binding_ended => OutboundConnectionEnd::Retired,
        _ = slot_retired.cancelled() => OutboundConnectionEnd::Retired,
        _ = admission_closed.cancelled() => OutboundConnectionEnd::Retired,
        _ = connection_closed.cancelled() => OutboundConnectionEnd::Retired,
        _ = streams_refused.cancelled() => OutboundConnectionEnd::Refused,
    }
}

impl TransportState {
    /// Closes a `connection` its slot no longer offers, once every stream it still carries has
    /// ended. The slot waits for that unless the peer refused it.
    pub(super) async fn finish_outbound_connection(
        &self,
        connection: StdArc<ClientConnection>,
        end: OutboundConnectionEnd,
    ) {
        match end {
            OutboundConnectionEnd::Retired => self.close_once_drained(&connection).await,
            // An answer the peer still owes on this connection may wait for a request only the next
            // one can carry, so the slot does not wait for these streams to end. The peer keeps one
            // connection that finishes beside the one that serves the slot.
            OutboundConnectionEnd::Refused => {
                let state = self.clone();
                self.tasks.spawn(async move {
                    state.close_once_drained(&connection).await;
                });
            }
        }
    }

    async fn close_once_drained(&self, connection: &ClientConnection) {
        self.drain_outbound_connection(connection).await;
        connection.cancel.cancel();
    }

    /// Wait until every stream a retired connection still carries has ended: its retirement, a
    /// rotation or a departure, costs those streams nothing. Long-lived streams (such as the relay
    /// acknowledgement stream) watch `connection.draining` so they end cleanly instead of holding
    /// the drain open indefinitely. Only a forced close, at the end of the shutdown budget, cuts
    /// streams that do not finish on their own.
    async fn drain_outbound_connection(&self, connection: &ClientConnection) {
        connection.draining.cancel();
        if connection.closed.is_cancelled() {
            return;
        }
        let drain_span = tracing::debug_span!(
            "interconnect_connection_drain",
            node = %connection.key.node_id,
            class = ?connection.key.class,
            slot = connection.key.slot,
        );
        let drained = connection.stream_slots.drain().instrument(drain_span);
        nervix_primitives::select! {
            _ = self.force_close.cancelled() => {}
            _ = connection.closed.cancelled() => {}
            _ = drained => {}
        }
    }
}
