//! The line in which relay deliveries ask one peer to take their batches.
//!
//! Layer: test harness.
//!
//! - **Owns.** Assertions that deliveries get their turns in the order they came, that a full line
//!   of one peer holds up no other, and what ends a wait for a turn.
//! - **Depends on.** The authenticated interconnect test fixture and the public wait for a turn.
//! - **Must not know.** What a delivery carries or what the runtime does with its turn.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::*;
use crate::RelayTurn;

/// How long a test waits for a turn that is free.
const TURN_LIMIT: Duration = Duration::from_secs(10);

/// Takes every turn of `peer`. A peer has as many as it has relay streams, so that a delivery that
/// got its turn finds a stream.
async fn fill_the_line(transport: &Transport, peer: &ClusterNodeName) -> Vec<RelayTurn> {
    let turns =
        PoolClass::Relay.connections_per_peer() * PoolClass::Relay.stream_slots_per_connection();
    let mut taken = Vec::with_capacity(turns);
    for _ in 0..turns {
        nervix_primitives::task::consume_budget().await;
        let turn = timeout(TURN_LIMIT, transport.relay_turn(peer))
            .await
            .expect("a free turn is given at once")
            .expect("the transport is running");
        taken.push(turn);
    }
    taken
}

/// Polls `wait` once, with the whole cooperative budget of a task that was just scheduled.
async fn turn_now<F>(wait: std::pin::Pin<&mut F>) -> Option<F::Output>
where
    F: Future,
{
    nervix_primitives::task::yield_now().await;
    wait.now_or_never()
}

/// A delivery that finds every turn taken waits, and the turns that come back go to the deliveries
/// in the order in which they started to wait.
#[nervix_primitives::test]
async fn deliveries_get_their_turns_in_the_order_they_came() {
    let pair = connected_transports().await;
    let mut turns = fill_the_line(&pair.transport_a, &pair.node_b).await;
    let mut first = Box::pin(pair.transport_a.relay_turn(&pair.node_b));
    let mut second = Box::pin(pair.transport_a.relay_turn(&pair.node_b));
    assert!(turn_now(first.as_mut()).await.is_none());
    assert!(turn_now(second.as_mut()).await.is_none());

    drop(turns.pop());
    assert!(
        turn_now(second.as_mut()).await.is_none(),
        "the turn that came back belongs to the delivery that waited longer"
    );
    let taken = turn_now(first.as_mut())
        .await
        .expect("the first delivery has the turn")
        .expect("the transport is running");
    drop(taken);
    let _turn = turn_now(second.as_mut())
        .await
        .expect("the second delivery has the turn the first one gave back")
        .expect("the transport is running");

    pair.transport_a
        .shutdown(crate::test_teardown_ceiling())
        .await;
    pair.transport_b
        .shutdown(crate::test_teardown_ceiling())
        .await;
}

/// The deliveries to one peer take none of another peer's turns.
#[nervix_primitives::test]
async fn a_full_line_of_one_peer_holds_up_no_other() {
    let pair = connected_transports().await;
    let other = ClusterNodeName::parse("node-c").expect("the fixture's node name is valid");
    pair.transport_a.register_outbound_target(
        other.clone(),
        NodeEndpoint::new("localhost", pair.transport_b.local_addr().port()),
    );
    let _taken = fill_the_line(&pair.transport_a, &pair.node_b).await;

    let mut unhindered = Box::pin(pair.transport_a.relay_turn(&other));
    let _turn = turn_now(unhindered.as_mut())
        .await
        .expect("the other peer has its own turns")
        .expect("the transport is running");

    pair.transport_a
        .shutdown(crate::test_teardown_ceiling())
        .await;
    pair.transport_b
        .shutdown(crate::test_teardown_ceiling())
        .await;
}

/// A delivery to a peer without a target waits for one, and the end of the transport ends the wait
/// of a delivery that never got its turn.
#[nervix_primitives::test]
async fn a_wait_for_a_turn_ends_with_a_target_or_with_the_transport() {
    let pair = bound_transports_with_options(TransportOptions::default()).await;
    let mut waiting = Box::pin(pair.transport_a.relay_turn(&pair.node_b));
    assert!(
        turn_now(waiting.as_mut()).await.is_none(),
        "a delivery to a peer without a target waits for one"
    );
    pair.transport_a.register_outbound_target(
        pair.node_b.clone(),
        NodeEndpoint::new("localhost", pair.transport_b.local_addr().port()),
    );
    let _turn = turn_now(waiting.as_mut())
        .await
        .expect("the peer has a target now")
        .expect("the transport is running");

    let absent = ClusterNodeName::parse("node-c").expect("the fixture's node name is valid");
    let mut unanswered = Box::pin(pair.transport_a.relay_turn(&absent));
    assert!(turn_now(unanswered.as_mut()).await.is_none());
    pair.transport_a
        .shutdown(crate::test_teardown_ceiling())
        .await;
    let error = unanswered
        .await
        .expect_err("a transport that ended gives no turns");
    assert!(
        matches!(error.current_context(), TransportError::ShuttingDown),
        "{error:?}"
    );
    pair.transport_b
        .shutdown(crate::test_teardown_ceiling())
        .await;
}
