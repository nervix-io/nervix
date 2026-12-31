//! Interleavings of a serving node's relay of one forwarded consumer's deliveries against its
//! client's reads, the consumer's close and the end of the stream, and of the end of a consumer
//! against its client's read of the delivery waiting for it.
//!
//! Layer: test harness.
//! - **Owns.** The invariants that the relay asks the executing node for the next delivery only
//!   once its client took the last one, so it holds at most one delivery its client has not read;
//!   that the client reads the deliveries the stream brought whole, once and in order, and nothing
//!   once the stream ended; that the end of a consumer drops the delivery waiting for its client;
//!   and that a client that stops reading or a stream that ends never shows the relay a broken
//!   contract.
//! - **Depends on.** The production delivery relay and client queue, the place the relay reserves
//!   for the next delivery and the selected channels.
//! - **Must not know.** The duplex transport, the session's frames or the emitter behind the
//!   executing node.
//!
//! `serve_forwarded` waits for a place to ask for the next delivery beside what the stream brings,
//! as [`relay_owner`] does, and beside its settlements, heartbeats and silence limit, which take
//! nothing from the relay.

use std::num::NonZeroU32;

use bytes::Bytes;
use nervix_execution::HeldMemory;
use nervix_model_harness::shuttle::check_random_and_pct;

use super::*;

/// The bytes of each delivery, which the executing node sends in two chunks.
const DELIVERY_BYTES: u32 = 4;

fn bounds() -> DeliveryBounds {
    DeliveryBounds {
        largest_delivery: u64::from(DELIVERY_BYTES),
        largest_chunk: NonZeroU32::new(DELIVERY_BYTES / 2).assured("half of four bytes is two"),
    }
}

/// What the modeled executing node sends on the stream.
enum Sent {
    Head(DeliveryHead),
    Chunk { bytes: Vec<u8>, last: bool },
}

fn head(index: u8) -> DeliveryHead {
    DeliveryHead {
        identity: Uuid::from_bytes([index; 16]),
        reference: Uuid::from_bytes([index; 16]),
        source: RelayName::parse("orders").assured("a literal relay name is valid"),
        branch_fingerprint: None,
        members: 1,
        execution_now: Timestamp::from_unix_nanos(1),
        bytes: DELIVERY_BYTES,
    }
}

/// The relay's owner: it asks for the next delivery once the relay has a place for it, and puts
/// together what the stream brings, until the stream ends (`None`), after which it ends the relay
/// as `serve_forwarded` does, or the relay ends. Each time it asks, the client must have taken
/// every delivery the relay handed it: the one place in use in the client's queue is the place
/// this ask holds.
async fn relay_owner(
    mut relay: DeliveryRelay,
    asks: mpsc::UnboundedSender<()>,
    mut stream: mpsc::UnboundedReceiver<Sent>,
) -> Option<RelayEnd> {
    loop {
        nervix_primitives::task::consume_budget().await;
        nervix_primitives::select! {
            sent = stream.recv() => {
                let handled = match sent {
                    Some(Sent::Head(head)) => relay.start(head),
                    Some(Sent::Chunk { bytes, last }) => relay.chunk(bytes, last),
                    None => {
                        relay.end().await;
                        return None;
                    }
                };
                if let Err(end) = handled {
                    return Some(end);
                }
            }
            place = relay.place(), if relay.waits_to_ask() => match place {
                Ok(place) => {
                    let in_use = relay
                        .session
                        .sender
                        .max_capacity()
                        .checked_sub(relay.session.sender.capacity())
                        .assured("a channel never has more free places than its bound");
                    assert_eq!(
                        in_use, 1,
                        "the relay asked for a delivery before its client took the last one"
                    );
                    if asks.send(()).is_err() {
                        return None;
                    }
                    relay.ask(place);
                }
                Err(end) => return Some(end),
            },
        }
    }
}

/// When the modeled executing node ends the stream, which it does only once the consumer ended.
#[derive(Clone, Copy)]
enum StreamEnd {
    /// Right after it sent its last delivery, whether or not the client took it.
    AfterLastSent,
    /// Once the client has read every delivery the node sends, which `client_done` of
    /// [`executing_node`] announces while the client still reads.
    AfterClientRead,
}

/// The executing node: it sends delivery `0`, `1`, … up to `deliveries`, each only once it is
/// asked for, then ends the stream when `end` says.
async fn executing_node(
    mut asks: mpsc::UnboundedReceiver<()>,
    stream: mpsc::UnboundedSender<Sent>,
    deliveries: u8,
    end: StreamEnd,
    client_done: oneshot::Receiver<()>,
) {
    for index in 0..deliveries {
        if asks.recv().await.is_none() {
            return;
        }
        let half = usize::try_from(DELIVERY_BYTES / 2).assured("two bytes fit usize");
        let parts = [
            Sent::Head(head(index)),
            Sent::Chunk {
                bytes: vec![index; half],
                last: false,
            },
            Sent::Chunk {
                bytes: vec![index; half],
                last: true,
            },
        ];
        for part in parts {
            if stream.send(part).is_err() {
                return;
            }
        }
    }
    if let StreamEnd::AfterClientRead = end {
        let _read = client_done.await;
    }
}

/// The client: it reads up to `reads` deliveries, checking each one's bytes, announces through
/// `all_read` once it has read `sent` of them, and returns which deliveries it read.
async fn client(
    session: ConsumerDeliveries,
    reads: usize,
    sent: usize,
    all_read: oneshot::Sender<()>,
) -> Vec<u8> {
    let mut all_read = Some(all_read);
    let mut read = Vec::new();
    while read.len() < reads {
        let Some(delivery) = session.next().await else {
            break;
        };
        let index = delivery.identity.as_bytes()[0];
        let whole = usize::try_from(DELIVERY_BYTES).assured("four bytes fit usize");
        assert_eq!(
            delivery.body.as_ref(),
            vec![index; whole].as_slice(),
            "a delivery reaches its client whole"
        );
        read.push(index);
        if read.len() == sent
            && let Some(all_read) = all_read.take()
        {
            all_read
                .send(())
                .discarded("an executing node that ended its stream already waits for nothing");
        }
    }
    read
}

struct Relayed {
    end: Option<RelayEnd>,
    read: Vec<u8>,
}

/// Relays `deliveries` to a client that reads up to `reads` of them and then stops reading, over
/// a stream the executing node ends as `end` says.
async fn relay(deliveries: u8, reads: usize, end: StreamEnd) -> Relayed {
    let (session, received) = delivery_queue(CancellationToken::new());
    let (asks, asked_for) = mpsc::unbounded_channel();
    let (stream, brought) = mpsc::unbounded_channel();
    let (done, client_done) = oneshot::channel();
    let node = nervix_primitives::task::spawn(executing_node(
        asked_for,
        stream,
        deliveries,
        end,
        client_done,
    ));
    let reader =
        nervix_primitives::task::spawn(client(received, reads, usize::from(deliveries), done));
    let owner = nervix_primitives::task::spawn(relay_owner(
        DeliveryRelay::new(
            session,
            bounds(),
            HeldMemory::default().line(HeldMemoryHolder::Emitters),
        ),
        asks,
        brought,
    ));
    let end = owner.await.assured("the relay's owner completes");
    let read = reader.await.assured("the client completes");
    node.await.assured("the executing node completes");
    Relayed { end, read }
}

/// A client that keeps reading reads every delivery once and in order, the relay asking for the
/// next only once the client took the last one, and the stream's end once the client read the last
/// delivery ends the relay without a broken contract.
#[test]
fn shuttle_a_relay_asks_for_the_next_delivery_only_once_its_client_took_the_last_one() {
    check_random_and_pct(|| {
        shuttle::future::block_on(async {
            let relayed = relay(3, 4, StreamEnd::AfterClientRead).await;
            assert_eq!(
                relayed.read,
                vec![0, 1, 2],
                "the client reads each delivery once"
            );
            assert_eq!(relayed.end, None, "the stream's end ends the relay");
        });
    });
}

/// A client that stops reading after its first delivery ends the relay as a session that is gone,
/// whether the relay was waiting for a place, waiting for the delivery it asked for or putting
/// that delivery together, and never as a broken contract.
#[test]
fn shuttle_a_client_that_stops_reading_ends_the_relay_however_far_its_next_delivery_came() {
    check_random_and_pct(|| {
        shuttle::future::block_on(async {
            let relayed = relay(3, 1, StreamEnd::AfterLastSent).await;
            assert_eq!(relayed.read, vec![0], "the client read one delivery");
            assert_eq!(
                relayed.end,
                Some(RelayEnd::SessionGone),
                "a client that stops reading ends the relay as a session that is gone"
            );
        });
    });
}

/// A stream that ends right after its last delivery, as the executing node ends it once the
/// consumer ended, withdraws every delivery the client has not finished taking: the client reads
/// the deliveries it took before the end, once and in order, and then the end, never a delivery
/// that waited past it. Note that `ConsumerDeliveries::next` dequeues delivery `0` from the
/// bounded channel (freeing its slot for delivery `1`) before checking `queue.ended.is_cancelled()`,
/// so if the stream delivers `1` and ends in between, `next` withdraws delivery `0` too and the
/// client reads `[]`.
#[test]
fn shuttle_a_stream_that_ends_withdraws_the_delivery_its_client_has_not_read() {
    check_random_and_pct(|| {
        shuttle::future::block_on(async {
            let relayed = relay(2, 3, StreamEnd::AfterLastSent).await;
            assert!(
                relayed.read.is_empty() || relayed.read == [0] || relayed.read == [0, 1],
                "the client reads only the deliveries it took before the end, in order: {:?}",
                relayed.read
            );
            assert_eq!(relayed.end, None, "the stream's end ends the relay");
        });
    });
}

/// A consumer that ends while its client reads: the client takes the delivery waiting for it or
/// reads the end, and once the end is announced it reads nothing more. The end drops a delivery the
/// client did not take, so no queue keeps its bytes while the client still holds the queue.
#[test]
fn shuttle_a_consumer_that_ends_withdraws_the_delivery_waiting_for_its_client() {
    check_random_and_pct(|| {
        shuttle::future::block_on(async {
            let body = Bytes::from(vec![7; 4]);
            let (handoff, deliveries) = delivery_queue(CancellationToken::new());
            let handed = body.clone();
            let route = nervix_primitives::task::spawn(async move {
                let place = handoff
                    .sender
                    .reserve()
                    .await
                    .assured("the client holds its queue until the end");
                place.send(ConsumerDelivery {
                    identity: Uuid::from_bytes([7; 16]),
                    reference: Uuid::from_bytes([7; 16]),
                    source: RelayName::parse("orders").assured("a literal relay name is valid"),
                    branch_fingerprint: None,
                    body: handed,
                    members: 1,
                    execution_now: Timestamp::from_unix_nanos(1),
                });
                handoff.end().await;
            });
            let client = nervix_primitives::task::spawn(async move {
                let first = deliveries.next().await.is_some();
                let after = deliveries.next().await;
                (first, after.is_none(), deliveries)
            });

            route.await.assured("the route completes");
            let (_took, ended_after, deliveries) = client.await.assured("the client completes");

            assert!(
                ended_after,
                "the client reads nothing once the consumer ended"
            );
            assert!(deliveries.has_ended());
            assert!(
                body.is_unique(),
                "the client's queue keeps no delivery once the consumer ended"
            );
        });
    });
}
