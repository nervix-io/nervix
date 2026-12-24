//! Reaching the peer of one pool slot.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The dials a slot without a connection makes until one of them sets a connection up:
//!   at the peer's registered endpoint and, beside it, at the address announced for the peer.
//! - **Depends on.** The transport's connection setup, its pause between two dials, the live
//!   membership it was given, and the wait for an announced address the endpoint does not lead to.
//! - **Must not know.** Name resolution, TLS, HTTP/2, or the operations a connection will carry.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{net::SocketAddr, ops::ControlFlow};

use error_stack::Report;
use nervix_primitives::sync::{StdArc, watch};
use tracing::{debug, info};

use super::{
    ClientConnection, SlotControl, TransportState,
    announced::{AnnouncedAddress, NameTrail},
    dial::DialAttempt,
};
use crate::{
    TransportError, TransportOptions, observation::ConnectionFailureReason, retry::RetryBackoff,
};

/// The pauses between a slot's dials to the address announced for its peer. Failures at one address
/// say nothing about the next one, so another address starts from the first delay.
struct AnnouncedBackoff {
    /// The address dialled last.
    address: Option<SocketAddr>,
    backoff: RetryBackoff,
}

impl AnnouncedBackoff {
    fn new(options: &TransportOptions) -> Self {
        Self {
            address: None,
            backoff: RetryBackoff::new(options),
        }
    }

    /// The pauses for a dial to `address`.
    fn towards(&mut self, address: SocketAddr) -> &mut RetryBackoff {
        if self.address.replace(address) != Some(address) {
            self.backoff.reset();
        }
        &mut self.backoff
    }
}

impl TransportState {
    /// Dials the slot's peer until a connection to it is set up, or returns `None` once the slot is
    /// retired or the transport stops admitting.
    ///
    /// The peer's name has the first dial and goes on being dialled, with `backoff` between two
    /// dials. Once a dial by name has failed, the address announced for a live peer is dialled
    /// beside it, unless that dial tried the address already. So a name that leads nowhere, to an
    /// address the peer has left or to another server keeps nobody from a peer that runs. The first
    /// dial that sets a connection up ends the other.
    pub(super) async fn reach_peer(
        &self,
        slot: &SlotControl,
        backoff: &mut RetryBackoff,
    ) -> Option<StdArc<ClientConnection>> {
        let trail = watch::Sender::new(NameTrail::Untested);
        let announced = AnnouncedAddress::new(slot.announced.clone(), trail.subscribe());
        nervix_primitives::select! {
            biased;
            _ = slot.cancel.cancelled() => None,
            _ = self.admission_closed.cancelled() => None,
            connection = self.dial_name(slot, backoff, &trail) => connection,
            connection = self.dial_announced(slot, announced) => connection,
        }
    }

    /// Dials the endpoint the slot's peer is registered at until a connection is set up, and leaves
    /// in `trail` which addresses the last failed dial tried.
    async fn dial_name(
        &self,
        slot: &SlotControl,
        backoff: &mut RetryBackoff,
        trail: &watch::Sender<NameTrail>,
    ) -> Option<StdArc<ClientConnection>> {
        loop {
            nervix_primitives::task::consume_budget().await;
            let mut attempt = DialAttempt::registered();
            match self.connect(&slot.key, &mut attempt, &slot.cancel).await {
                Ok(connection) => return Some(connection),
                Err(error) => {
                    self.note_failed_dial(slot, &attempt, &error);
                    trail.send_replace(NameTrail::LedNowhere {
                        dialled: attempt.into_dialled(),
                    });
                }
            }
            if !self.pause_before_redial(slot, &slot.redial, backoff).await {
                return None;
            }
        }
    }

    /// Dials the address `announced` names, whenever it names one, until a connection is set up.
    /// Another address announced meanwhile is dialled at once in place of the earlier one, which
    /// can be a server that no longer answers.
    ///
    /// A peer membership does not hold live is dialled by name alone. Its target is kept for as long
    /// as it is a member, and the address it announced last can belong to somebody else by then.
    async fn dial_announced(
        &self,
        slot: &SlotControl,
        mut announced: AnnouncedAddress,
    ) -> Option<StdArc<ClientConnection>> {
        let peer = &slot.key.node_id;
        let mut backoff = AnnouncedBackoff::new(&self.options);
        loop {
            nervix_primitives::task::consume_budget().await;
            let address = announced.wanted().await;
            if !self.requests().target_is_live(peer) {
                self.requests().target_returned(peer).await;
                // Meanwhile another address may have been announced, or the name may lead to this
                // one.
                continue;
            }
            // Few slots ever dial an announced address, so a dial takes its memory only then.
            let dial = Box::pin(self.dial_address(slot, address, backoff.towards(address)));
            let dialled = nervix_primitives::select! {
                biased;
                dialled = dial => dialled,
                () = announced.moved_from(address) => ControlFlow::Continue(()),
            };
            if let ControlFlow::Break(connection) = dialled {
                return connection;
            }
        }
    }

    /// Dials `address` once for the slot's peer. Breaks with the connection this sets up, or with
    /// `None` when no dial may follow, and otherwise continues after the pause a failed dial takes.
    async fn dial_address(
        &self,
        slot: &SlotControl,
        address: SocketAddr,
        backoff: &mut RetryBackoff,
    ) -> ControlFlow<Option<StdArc<ClientConnection>>> {
        let key = &slot.key;
        let mut attempt = DialAttempt::announced(address);
        match self.connect(key, &mut attempt, &slot.cancel).await {
            Ok(connection) => {
                info!(
                    node = %key.node_id,
                    endpoint = %key.endpoint,
                    %address,
                    class = ?key.class,
                    slot = key.slot,
                    "reached a peer at the address announced for it, because its advertised name \
                     did not lead to it"
                );
                return ControlFlow::Break(Some(connection));
            }
            Err(error) => self.note_failed_dial(slot, &attempt, &error),
        }
        if self
            .pause_before_redial(slot, &slot.redial_announced, backoff)
            .await
        {
            ControlFlow::Continue(())
        } else {
            ControlFlow::Break(None)
        }
    }

    fn note_failed_dial(
        &self,
        slot: &SlotControl,
        attempt: &DialAttempt,
        error: &Report<TransportError>,
    ) {
        let key = &slot.key;
        self.observations.connection_failed(
            key.class,
            ConnectionFailureReason::of(error.current_context()),
        );
        self.note_join_failure(error.current_context());
        debug!(
            ?error,
            node = %key.node_id,
            endpoint = %key.endpoint,
            ?attempt,
            class = ?key.class,
            slot = key.slot,
            "interconnect pool connection failed"
        );
    }
}

#[cfg(all(test, not(any(feature = "shuttle", feature = "turmoil"))))]
#[path = "reach_tests.rs"]
mod tests;
