//! Serving-node relay tests.
//!
//! Test harness outside the product layer order.
//! - **Owns.** Assertions that a forwarded consumer's relay refuses every delivery its stream
//!   contract does not allow, ends as a session that is gone once its client no longer reads, and
//!   holds the next delivery's place only once its client took the last one.
//! - **Depends on.** The production delivery relay and the bounded queue its client reads.
//! - **Must not know.** The duplex transport, the session's frames or the emitter behind the
//!   executing node.

use futures_util::FutureExt as _;

use super::*;

/// The bytes of each delivery the relay takes.
const DELIVERY_BYTES: u32 = 4;
/// The largest chunk the relay takes in one frame.
const CHUNK_BYTES: u32 = 2;

/// A relay for deliveries of at most [`DELIVERY_BYTES`] in chunks of at most [`CHUNK_BYTES`], and
/// the queue its client reads.
fn serving_relay() -> (DeliveryRelay, mpsc::Receiver<ConsumerDelivery>) {
    let (session, received) = mpsc::channel(DELIVERIES_AHEAD);
    let bounds = DeliveryBounds {
        largest_delivery: u64::from(DELIVERY_BYTES),
        largest_chunk: NonZeroU32::new(CHUNK_BYTES).assured("two is not zero"),
    };
    (DeliveryRelay::new(session, bounds), received)
}

fn head(bytes: u32) -> DeliveryHead {
    DeliveryHead {
        identity: Uuid::from_bytes([1; 16]),
        reference: Uuid::from_bytes([2; 16]),
        source: RelayName::parse("orders").assured("a literal relay name is valid"),
        branch_fingerprint: None,
        members: 1,
        execution_now: Timestamp::from_unix_nanos(1),
        bytes,
    }
}

/// Asks for the next delivery, as the relay's owner does once the client's queue has its place.
async fn ask_for_next(relay: &mut DeliveryRelay) {
    let place = relay
        .place()
        .await
        .verified("the client's queue holds nothing it has not read");
    relay.ask(place);
}

#[nervix_primitives::test]
async fn a_delivery_not_asked_for_breaks_the_stream_contract() {
    let (mut relay, _received) = serving_relay();
    assert_eq!(
        relay.start(head(DELIVERY_BYTES)),
        Err(RelayEnd::BrokenContract)
    );
}

#[nervix_primitives::test]
async fn an_empty_delivery_or_one_above_the_emitters_batch_maximum_breaks_the_stream_contract() {
    let (mut relay, _received) = serving_relay();
    ask_for_next(&mut relay).await;
    assert_eq!(relay.start(head(0)), Err(RelayEnd::BrokenContract));
    assert_eq!(
        relay.start(head(DELIVERY_BYTES + 1)),
        Err(RelayEnd::BrokenContract)
    );
    assert_eq!(relay.start(head(DELIVERY_BYTES)), Ok(()));
}

#[nervix_primitives::test]
async fn a_second_head_before_the_first_delivery_is_whole_breaks_the_stream_contract() {
    let (mut relay, _received) = serving_relay();
    ask_for_next(&mut relay).await;
    assert_eq!(relay.start(head(DELIVERY_BYTES)), Ok(()));
    assert_eq!(
        relay.start(head(DELIVERY_BYTES)),
        Err(RelayEnd::BrokenContract)
    );
}

#[nervix_primitives::test]
async fn a_chunk_without_a_head_breaks_the_stream_contract() {
    let (mut relay, _received) = serving_relay();
    ask_for_next(&mut relay).await;
    assert_eq!(
        relay.chunk(vec![1, 2], false),
        Err(RelayEnd::BrokenContract)
    );
}

#[nervix_primitives::test]
async fn an_empty_oversized_or_overflowing_chunk_breaks_the_stream_contract() {
    let (mut relay, _received) = serving_relay();
    ask_for_next(&mut relay).await;
    assert_eq!(relay.start(head(DELIVERY_BYTES)), Ok(()));
    assert_eq!(
        relay.chunk(Vec::new(), false),
        Err(RelayEnd::BrokenContract)
    );
    assert_eq!(
        relay.chunk(vec![1, 2, 3], false),
        Err(RelayEnd::BrokenContract)
    );
    assert_eq!(relay.chunk(vec![1, 2], false), Ok(()));
    assert_eq!(relay.chunk(vec![3, 4], false), Ok(()));
    assert_eq!(relay.chunk(vec![5], true), Err(RelayEnd::BrokenContract));
}

#[nervix_primitives::test]
async fn a_delivery_cut_short_breaks_the_stream_contract() {
    let (mut relay, _received) = serving_relay();
    ask_for_next(&mut relay).await;
    assert_eq!(relay.start(head(DELIVERY_BYTES)), Ok(()));
    assert_eq!(relay.chunk(vec![1, 2], true), Err(RelayEnd::BrokenContract));
}

#[nervix_primitives::test]
async fn a_delivery_whose_client_no_longer_reads_ends_the_relay_as_a_session_that_is_gone() {
    let (mut relay, received) = serving_relay();
    ask_for_next(&mut relay).await;
    assert_eq!(relay.start(head(DELIVERY_BYTES)), Ok(()));
    drop(received);
    assert_eq!(relay.chunk(vec![1, 2], false), Ok(()));
    assert_eq!(relay.chunk(vec![3, 4], true), Err(RelayEnd::SessionGone));
}

#[nervix_primitives::test]
async fn the_next_place_waits_until_the_client_took_the_last_delivery_whole() {
    let (mut relay, mut received) = serving_relay();
    ask_for_next(&mut relay).await;
    assert_eq!(relay.start(head(DELIVERY_BYTES)), Ok(()));
    assert_eq!(relay.chunk(vec![1, 2], false), Ok(()));
    assert_eq!(relay.chunk(vec![3, 4], true), Ok(()));
    assert!(
        relay.place().now_or_never().is_none(),
        "the relay asks for no other delivery while its client has not read the last one"
    );
    let delivery = received
        .recv()
        .await
        .verified("the relay handed the delivery to its client's queue");
    assert_eq!(delivery.identity, Uuid::from_bytes([1; 16]));
    assert_eq!(delivery.body.as_ref(), [1, 2, 3, 4].as_slice());
    assert!(
        relay.place().await.is_ok(),
        "the client took the delivery, so its place is free again"
    );
}

#[nervix_primitives::test]
async fn a_client_that_leaves_ends_a_wait_for_the_next_place_as_a_session_that_is_gone() {
    let (mut relay, received) = serving_relay();
    ask_for_next(&mut relay).await;
    assert_eq!(relay.start(head(DELIVERY_BYTES)), Ok(()));
    assert_eq!(relay.chunk(vec![1, 2], false), Ok(()));
    assert_eq!(relay.chunk(vec![3, 4], true), Ok(()));
    let mut waiting = Box::pin(relay.place());
    assert!(
        (&mut waiting).now_or_never().is_none(),
        "the place is not free while the client has not read the last delivery"
    );
    drop(received);
    assert_eq!(waiting.await.err(), Some(RelayEnd::SessionGone));
    assert_eq!(relay.place().await.err(), Some(RelayEnd::SessionGone));
}
