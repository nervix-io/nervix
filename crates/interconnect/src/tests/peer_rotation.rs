//! A member whose credentials were replaced while it still answers what it took before.
//!
//! Layer: test harness.
//!
//! - **Owns.** That a connection its peer takes no new stream on is replaced while the streams it
//!   carries end, so an unanswered request keeps no later one from being answered.
//! - **Depends on.** Two bound production transports, their typed requests and reissued credentials.
//! - **Must not know.** Certificate files, gossip or what a request asks.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use nervix_models::NodeEndpoint;
use nervix_primitives::time::timeout;

use super::*;
use crate::observation::ConnectionDirection;

/// The bound of every wait in these tests, which only a failure reaches.
const WAIT: Duration = Duration::from_secs(30);

/// The management connections `transport` serves its peers on, a draining one included.
fn management_connections_from_peers(transport: &Transport) -> usize {
    transport.snapshot().connections[ConnectionDirection::Inbound.index()]
        [PoolClass::Management.index()]
}

/// A node that replaced its credentials takes no new stream on the connections its peers dialled
/// before, and finishes the streams they carry. A request it answers only once something else has
/// happened keeps such a connection open, so its peer needs another connection for everything it
/// sends meanwhile, which may be what that request waits for.
#[nervix_primitives::test]
async fn a_request_is_answered_beside_one_the_peer_held_when_it_replaced_its_credentials() {
    let fixture = bound_transports_with_options(TransportOptions::default()).await;
    let holder = fixture.transport_a.clone();
    let requester = fixture.transport_b.clone();
    let node = fixture.node_a.clone();
    requester.register_outbound_target(
        node.clone(),
        NodeEndpoint::new("localhost", holder.local_addr().port()),
    );
    let (holding, mut held) = mpsc::channel(1);
    let (release, released) = watch::channel(false);
    holder
        .register_handler::<BlockingManagementRequest, _, _>(move |_context, _request| {
            let holding = holding.clone();
            let mut released = released.clone();
            async move {
                holding
                    .send(())
                    .await
                    .assured("the test waits for the request to be held");
                released
                    .wait_for(|released| *released)
                    .await
                    .assured("the test keeps the release sender");
                BlockingManagementResponse
            }
        })
        .assured("the handler registers once");
    holder
        .register_handler::<ManagementRequest, _, _>(|_, _| async { ManagementResponse })
        .assured("the handler registers once");
    let unanswered = nervix_primitives::task::spawn({
        let requester = requester.clone();
        let node = node.clone();
        async move { requester.request(&node, BlockingManagementRequest).await }
    });
    timeout(WAIT, held.recv())
        .await
        .assured("the peer takes the request within the test's bound")
        .assured("the handler keeps its sender");

    holder
        .replace_tls(fixture.reissued_tls_a())
        .await
        .assured("the peer's own identity is reissued");

    // The peer's notice that it takes no new stream crosses the requests sent here, so the first of
    // them may still travel on the connection that carries the held one. They go on until the peer
    // serves this node on two connections, which it does only once the next one was dialled.
    timeout(WAIT, async {
        loop {
            nervix_primitives::task::consume_budget().await;
            let answered = requester
                .retry::<ManagementRequest>(&node)
                .until_answered(|| requester.request(&node, ManagementRequest))
                .await
                .assured("the peer answers every request it does not hold");
            assert_eq!(answered, ManagementResponse);
            if management_connections_from_peers(&holder) == 2 {
                break;
            }
        }
    })
    .await
    .assured("later requests do not wait for the one the peer still holds");
    assert!(
        !unanswered.is_finished(),
        "the first connection still carries the request it took"
    );

    release.send_replace(true);
    let first = timeout(WAIT, unanswered)
        .await
        .assured("the held request ends within the test's bound once released")
        .assured("the requesting task does not panic")
        .assured("the replaced connection finishes the request it carries");
    assert_eq!(first, BlockingManagementResponse);
    requester.shutdown(crate::test_teardown_ceiling()).await;
    holder.shutdown(crate::test_teardown_ceiling()).await;
}
