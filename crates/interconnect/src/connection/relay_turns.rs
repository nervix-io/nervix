//! The line of the deliveries that ask one peer to take a relay batch.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** One peer's turns, handed out in the order the deliveries came, and a delivery's wait
//!   for its turn while the peer has no target.
//! - **Depends on.** The published targets, the wakeup of the peers' connection changes and the
//!   transport's shutdown.
//! - **Must not know.** Streams, grants, what a delivery carries, or the memory its ask takes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::ClusterNodeName;
use nervix_primitives::{
    publication::ArcSwap,
    sync::{CancellationToken, Notify, OwnedSemaphorePermit, Semaphore, StdArc},
};

use super::{OutboundTargets, PoolClass, TransportError, TransportState};

/// One delivery's turn to ask a peer to take its batch, until it is dropped.
#[must_use]
#[derive(Debug)]
pub struct RelayTurn {
    _place: OwnedSemaphorePermit,
}

/// The line of one peer. The deliveries without a turn wait in the order they came and hold nothing
/// yet, so what a peer that takes no batches ties up on this node ends at its own turns.
pub(super) struct RelayTurns {
    places: StdArc<Semaphore>,
}

impl RelayTurns {
    pub(super) fn new() -> Self {
        // As many turns as the peer has relay streams, so a delivery that has its turn finds one.
        let turns_per_peer = PoolClass::Relay
            .connections_per_peer()
            .checked_mul(PoolClass::Relay.stream_slots_per_connection())
            .assured("a peer's relay stream slots fit in usize");
        Self {
            places: StdArc::new(Semaphore::new(turns_per_peer)),
        }
    }
}

impl OutboundTargets {
    /// Waits for a delivery's turn to ask `node_id` to take a batch, also while `published` has no
    /// target for the node. `changed` announces every new publication after it is stored. Only
    /// `closed` ends the wait without a turn, as `None`.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "every relay delivery to another node waits for its turn there"
        )
    )]
    async fn relay_turn(
        published: &ArcSwap<Self>,
        changed: &Notify,
        closed: &CancellationToken,
        node_id: &ClusterNodeName,
    ) -> Option<RelayTurn> {
        let places = loop {
            nervix_primitives::task::consume_budget().await;
            // Registered before the targets are read, so one that appears in between is not missed.
            let changed = changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            {
                let targets = published.load();
                if let Some(target) = targets.get(node_id) {
                    break target.pool.relay_turns.places.clone();
                }
            }
            nervix_primitives::select! {
                biased;
                () = closed.cancelled() => return None,
                () = &mut changed => {}
            }
        };
        // The line outlives a target that is replaced meanwhile, and whoever has a turn there
        // passes it on. So a delivery keeps its place in the line it came to.
        nervix_primitives::select! {
            biased;
            () = closed.cancelled() => None,
            place = places.acquire_owned() => Some(RelayTurn {
                _place: place.verified("nothing closes the line of a peer"),
            }),
        }
    }
}

impl TransportState {
    /// Waits for a delivery's turn to ask `node_id` to take a batch. Only the shutdown of this
    /// transport ends the wait without a turn.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "every relay delivery to another node waits for its turn there"
        )
    )]
    pub(crate) async fn relay_turn(
        &self,
        node_id: &ClusterNodeName,
    ) -> Result<RelayTurn, Report<TransportError>> {
        let turn = OutboundTargets::relay_turn(
            &self.targets,
            &self.connection_changed,
            &self.admission_closed,
            node_id,
        );
        match turn.await {
            Some(turn) => Ok(turn),
            None => Err(Report::new(TransportError::ShuttingDown)),
        }
    }
}

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_checks;
