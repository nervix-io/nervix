//! A delivery's wait for its turn at a peer, explored under Shuttle.
//!
//! Layer: test harness.
//!
//! - **Owns.** The invariants of the wait while the peer's target appears, is replaced, and while
//!   the transport ends.
//! - **Depends on.** The production wait over published targets and the interconnect Shuttle runner.
//! - **Must not know.** Sockets, connections, or what a delivery carries.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_model_harness::shuttle::check_interleavings;
use nervix_models::NodeEndpoint;
use nervix_primitives::{sync::Arc, task};

use super::*;
use crate::connection::OutboundDial;

const JOINED: &str = "nothing cancels the delivery";

/// What a transport publishes for its peers' deliveries.
struct Published {
    targets: ArcSwap<OutboundTargets>,
    changed: Notify,
    closed: CancellationToken,
    peer: ClusterNodeName,
}

impl Published {
    fn without_a_target() -> Arc<Self> {
        Arc::new(Self {
            targets: ArcSwap::from_pointee(OutboundTargets::default()),
            changed: Notify::new(),
            closed: CancellationToken::new(),
            peer: ClusterNodeName::parse("peer").assured("the fixture's node name is valid"),
        })
    }

    /// Publishes a target of the peer at `port`, as the transport does: stored, then announced.
    fn publish_target(&self, port: u16) {
        let mut next = (*self.targets.load_full()).clone();
        let target = next.new_target(
            &self.peer,
            NodeEndpoint::new("localhost", port),
            OutboundDial::Advertised,
        );
        next.peers.insert(self.peer.clone(), target);
        self.targets.store(StdArc::new(next));
        self.changed.notify_waiters();
    }
}

/// A delivery that waits for its turn and gives it back at once, and says whether it had one.
fn delivery(published: &Arc<Published>) -> task::JoinHandle<bool> {
    let published = published.clone();
    task::spawn(async move {
        let turn = OutboundTargets::relay_turn(
            &published.targets,
            &published.changed,
            &published.closed,
            &published.peer,
        );
        turn.await.is_some()
    })
}

/// Deliveries that came before the peer's target get their turns once it appears, also when another
/// target replaces it at once.
#[test]
fn shuttle_deliveries_get_their_turns_once_their_peer_has_a_target() {
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let published = Published::without_a_target();
            let deliveries = [delivery(&published), delivery(&published)];
            published.publish_target(1);
            task::yield_now().await;
            published.publish_target(2);
            for delivery in deliveries {
                assert!(delivery.await.assured(JOINED));
            }
        });
    });
}

/// The end of the transport ends the wait of a delivery whose peer has no target.
#[test]
fn shuttle_the_end_of_the_transport_ends_the_wait_for_a_turn() {
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let published = Published::without_a_target();
            let waiting = delivery(&published);
            published.closed.cancel();
            assert!(!waiting.await.assured(JOINED));
        });
    });
}
