//! Consumer route tests.
//!
//! Test harness outside the product layer order.
//! - **Owns.** Assertions that a forwarded consumer's relay refuses every delivery its stream
//!   contract does not allow, ends as a session that is gone once its client no longer reads,
//!   holds the next delivery's place only once its client took the last one and withdraws what
//!   waits for its client once its stream ended, that what it keeps of a delivery counts for the
//!   emitter for exactly as long, and that a consumer on the emitter's own node that its delivery
//!   owner ended leaves its client nothing to read and keeps no bytes.
//! - **Depends on.** The production delivery relay, local route and the bounded queue their
//!   client reads, and the emitter's delivery owner.
//! - **Must not know.** The duplex transport, the session's frames or the graph behind the
//!   emitter.

use std::time::Duration;

use futures_util::FutureExt as _;
use nervix_execution::{HeldAccount, HeldMemory};
use nervix_models::{AckWindow, FieldName, ParseAsType};

use super::*;
use crate::runtime::{
    ClientAttemptFailure, ClientEmitterEndpoint, ClientEmitterPayload, ClientEmitterResult,
};

/// The bytes of each delivery the relay takes.
const DELIVERY_BYTES: u32 = 4;
/// The largest chunk the relay takes in one frame.
const CHUNK_BYTES: u32 = 2;

/// A relay for deliveries of at most [`DELIVERY_BYTES`] in chunks of at most [`CHUNK_BYTES`], and
/// the queue its client reads.
fn serving_relay() -> (DeliveryRelay, ConsumerDeliveries) {
    counted_relay(&HeldMemory::default())
}

/// The same relay, whose deliveries count in `emitter`.
fn counted_relay(emitter: &HeldMemory) -> (DeliveryRelay, ConsumerDeliveries) {
    let (session, received) = delivery_queue(CancellationToken::new());
    let bounds = DeliveryBounds {
        largest_delivery: u64::from(DELIVERY_BYTES),
        largest_chunk: NonZeroU32::new(CHUNK_BYTES).assured("two is not zero"),
    };
    let emitted = emitter.line(HeldMemoryHolder::Emitters);
    (DeliveryRelay::new(session, bounds, emitted), received)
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
    let (mut relay, received) = serving_relay();
    ask_for_next(&mut relay).await;
    assert_eq!(relay.start(head(DELIVERY_BYTES)), Ok(()));
    assert_eq!(relay.chunk(vec![1, 2], false), Ok(()));
    assert_eq!(relay.chunk(vec![3, 4], true), Ok(()));
    assert!(
        relay.place().now_or_never().is_none(),
        "the relay asks for no other delivery while its client has not read the last one"
    );
    let delivery = received
        .next()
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

/// Once a forwarded consumer's stream ended, its client reads the end, never the delivery that
/// waited for it: the executing node took that attempt back with the consumer.
#[nervix_primitives::test]
async fn a_relay_whose_stream_ended_withdraws_the_delivery_its_client_has_not_read() {
    let (mut relay, received) = serving_relay();
    ask_for_next(&mut relay).await;
    assert_eq!(relay.start(head(DELIVERY_BYTES)), Ok(()));
    assert_eq!(relay.chunk(vec![1, 2], false), Ok(()));
    assert_eq!(relay.chunk(vec![3, 4], true), Ok(()));

    relay.end().await;

    assert!(
        received.next().await.is_none(),
        "the client reads the end, not the delivery that waited for it"
    );
    assert!(received.has_ended());
}

/// The copy a serving node keeps of a forwarded delivery counts for the emitter from the moment its
/// room is allocated, while its client has not read it and while the session still sends it, and
/// not a byte longer.
#[nervix_primitives::test]
async fn a_forwarded_delivery_counts_for_its_emitter_until_the_session_has_sent_it() {
    let node = HeldMemory::default();
    let emitter = node.open_account();
    let counted = || {
        let account = emitter.account().verified("the handle opened an account");
        assert_eq!(
            node.report().total_bytes,
            account.own_bytes,
            "the node counts the emitter's copy and nothing else"
        );
        account.own_bytes
    };
    let (mut relay, received) = counted_relay(&emitter);
    ask_for_next(&mut relay).await;
    assert_eq!(counted(), 0, "a delivery only asked for takes no room");

    assert_eq!(relay.start(head(DELIVERY_BYTES)), Ok(()));
    assert_eq!(counted(), u64::from(DELIVERY_BYTES));
    assert_eq!(relay.chunk(vec![1, 2], false), Ok(()));
    assert_eq!(relay.chunk(vec![3, 4], true), Ok(()));
    assert_eq!(
        counted(),
        u64::from(DELIVERY_BYTES),
        "a delivery that waits for its client counts once"
    );

    let delivery = received
        .next()
        .await
        .verified("the relay handed the delivery to its client's queue");
    let sending = delivery.body.clone();
    drop(delivery);
    assert_eq!(counted(), u64::from(DELIVERY_BYTES));
    drop(sending);
    assert_eq!(counted(), 0);
}

/// A delivery its stream cut off is dropped with the relay, and so is what it counted.
#[nervix_primitives::test]
async fn a_delivery_whose_stream_ended_no_longer_counts_for_its_emitter() {
    let emitter = HeldMemory::default().open_account();
    let (mut relay, _received) = counted_relay(&emitter);
    ask_for_next(&mut relay).await;
    assert_eq!(relay.start(head(DELIVERY_BYTES)), Ok(()));
    assert_eq!(relay.chunk(vec![1, 2], false), Ok(()));

    relay.end().await;

    assert_eq!(emitter.account(), Some(HeldAccount::default()));
}

fn emitter_fields() -> Vec<SchemaField> {
    vec![SchemaField {
        name: FieldName::parse("id").assured("literal field name"),
        ty: ParseAsType::String,
        optional: false,
        sensitive: false,
    }]
}

/// A consumer on the emitter's own node whose application holds one batch past `ACK TIMEOUT` and
/// never reads the next: the delivery owner ends the consumer, its client reads the end rather
/// than the batch that waited for it, and once `GIVE UP AFTER 0s` finished both batches no queue,
/// route or owner keeps their bytes.
#[nervix_primitives::test(start_paused = true)]
async fn a_local_consumer_ended_at_its_ack_timeout_leaves_its_client_nothing_to_read() {
    let endpoint = Arc::new(ClientEmitterEndpoint::new(
        ClientEmitterDescription {
            fields: emitter_fields(),
            maximum_payload_bytes: 1024,
            maximum_payload_rows: 64,
            window: AckWindow::Parallel {
                max: NonZeroU64::new(2).assured("literal window"),
            },
            ack_timeout: Duration::from_secs(2),
            retry_backoff: Duration::from_millis(1),
            retry_max_backoff: Duration::from_millis(8),
            give_up_after: Some(Duration::ZERO),
        },
        crate::metrics::RuntimeMetrics::default().client_emitter_series(
            &DomainName::parse("test").assured("literal domain name"),
            &EmitterName::parse("output").assured("literal emitter name"),
        ),
    ));
    let consumer = endpoint
        .open(
            &emitter_fields(),
            4,
            NonZeroU64::new(4096).assured("literal window"),
            false,
        )
        .await
        .assured("the consumer opens");
    let (_responder, attempts) = consumer.split();
    let (handoff, received) = delivery_queue(attempts.ended().child_token());
    let route = nervix_primitives::task::spawn(route_local(attempts, handoff));
    let bodies = [
        Bytes::from(b"first arrow ipc bytes".to_vec()),
        Bytes::from(b"second arrow ipc bytes".to_vec()),
    ];
    let publishers = bodies.clone().map(|body| {
        let endpoint = endpoint.clone();
        nervix_primitives::task::spawn(async move {
            endpoint
                .publish(ClientEmitterPayload {
                    identity: Uuid::now_v7(),
                    source: RelayName::parse("orders").assured("a literal relay name is valid"),
                    branch: None,
                    body,
                    members: 1,
                    execution_now: Timestamp::from_unix_nanos(1),
                })
                .await
        })
    });
    let held = received
        .next()
        .await
        .verified("the route hands the client a batch");

    for publisher in publishers {
        assert_eq!(
            publisher.await.assured("the publisher completes"),
            Ok(ClientEmitterResult::GivenUp(
                ClientAttemptFailure::Unanswered
            )),
            "the attempt the consumer held, and the one waiting for it, failed with the consumer"
        );
    }
    route.await.assured("the route ends with its consumer");

    assert!(
        received.next().await.is_none(),
        "the client reads the end, not the batch that waited for it"
    );
    drop(held);
    assert!(
        bodies.iter().all(Bytes::is_unique),
        "no queue, route or owner keeps the bytes of a batch given up with its consumer"
    );
}
