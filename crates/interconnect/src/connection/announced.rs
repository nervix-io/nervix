//! Where a peer is said to be reached, and when a pool slot dials that address.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The address each registered peer announced for itself or other members reported for
//!   it, where the peer's name was found to lead, and the wait for an address the name does not
//!   lead to.
//! - **Depends on.** The primitive boundary's `watch` publication.
//! - **Must not know.** Sockets, name resolution, TLS, back-off, or who delivers an announcement.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{collections::BTreeSet, future::pending, net::SocketAddr};

use nervix_primitives::sync::watch;

/// Where a peer is said to be reached.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PeerAddress {
    /// Nobody has said it yet.
    Unknown,
    /// Other members say so. They can still pass on what an earlier run of the peer said.
    Reported(SocketAddr),
    /// The peer says so itself.
    Announced(SocketAddr),
}

impl PeerAddress {
    fn address(self) -> Option<SocketAddr> {
        match self {
            Self::Unknown => None,
            Self::Reported(address) | Self::Announced(address) => Some(address),
        }
    }
}

/// What is said about the address of one registered peer. A clone shares it.
///
/// A peer's name can lead nowhere while the peer runs: a resolver keeps an answer it was given
/// before the peer existed or before it moved. The peer resolved its own endpoint as it started, so
/// the address it announces is as new as its run. Whoever dials the address authenticates the peer
/// there as everywhere, so a wrong address costs failed dials and nothing else.
#[derive(Clone)]
pub(super) struct PeerAnnouncement(watch::Sender<PeerAddress>);

impl PeerAnnouncement {
    /// Of a peer whose address nobody has said yet.
    pub(super) fn unknown() -> Self {
        Self(watch::Sender::new(PeerAddress::Unknown))
    }

    /// The peer itself says that it is reached at `address`. Saying it again changes nothing, so a
    /// peer can repeat it with every exchange.
    pub(super) fn announce(&self, address: SocketAddr) {
        self.0.send_if_modified(|said| {
            let moved = said.address() != Some(address);
            *said = PeerAddress::Announced(address);
            moved
        });
    }

    /// Other members say that the peer is reached at `address`. Once the peer has spoken for itself
    /// this changes nothing: the members may not have heard of its present run yet.
    pub(super) fn report(&self, address: SocketAddr) {
        self.0.send_if_modified(|said| {
            if let PeerAddress::Announced(_) = said {
                return false;
            }
            let moved = said.address() != Some(address);
            *said = PeerAddress::Reported(address);
            moved
        });
    }

    /// The address as one slot follows it.
    pub(super) fn follow(&self) -> watch::Receiver<PeerAddress> {
        self.0.subscribe()
    }
}

/// Where a slot without a connection found its peer's name to lead.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum NameTrail {
    /// No dial by name has failed yet.
    Untested,
    /// The last dial by name failed. It tried these addresses, and none when the name did not
    /// resolve.
    LedNowhere { dialled: BTreeSet<SocketAddr> },
}

/// The address one slot dials beside its peer's name: the one announced for the peer, once a dial
/// by name has failed without trying it.
pub(super) struct AnnouncedAddress {
    announced: watch::Receiver<PeerAddress>,
    trail: watch::Receiver<NameTrail>,
}

impl AnnouncedAddress {
    pub(super) fn new(
        announced: watch::Receiver<PeerAddress>,
        trail: watch::Receiver<NameTrail>,
    ) -> Self {
        Self { announced, trail }
    }

    /// Waits until there is an address to dial beside the name, and returns it.
    pub(super) async fn wanted(&mut self) -> SocketAddr {
        loop {
            nervix_primitives::task::consume_budget().await;
            if let Some(address) = self.current() {
                return address;
            }
            nervix_primitives::select! {
                () = next_change(&mut self.announced) => {}
                () = next_change(&mut self.trail) => {}
            }
        }
    }

    /// Waits until another address than `address` is announced for the peer. A dial by name that
    /// tried `address` meanwhile does not end this wait: a dial to it that is under way may be the
    /// one that sets the connection up.
    pub(super) async fn moved_from(&mut self, address: SocketAddr) {
        loop {
            nervix_primitives::task::consume_budget().await;
            if self.announced.borrow_and_update().address() != Some(address) {
                return;
            }
            next_change(&mut self.announced).await;
        }
    }

    /// The address to dial beside the name now. Both inputs count as seen from here on, so a change
    /// after this read ends the next wait.
    fn current(&mut self) -> Option<SocketAddr> {
        let announced = *self.announced.borrow_and_update();
        let trail = self.trail.borrow_and_update();
        let address = announced.address()?;
        match &*trail {
            NameTrail::Untested => None,
            NameTrail::LedNowhere { dialled } if dialled.contains(&address) => None,
            NameTrail::LedNowhere { .. } => Some(address),
        }
    }
}

/// Waits for a value `input` has not seen. An input whose sender is gone never changes again: the
/// peer's registration was retired, and the slot that follows it is being cancelled.
async fn next_change<T>(input: &mut watch::Receiver<T>) {
    if input.changed().await.is_err() {
        pending::<()>().await;
    }
}

#[cfg(all(test, not(any(feature = "shuttle", feature = "turmoil"))))]
#[path = "announced_tests.rs"]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_checks;
