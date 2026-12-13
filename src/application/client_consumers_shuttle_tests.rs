//! Interleavings of a serving node's relay of one forwarded consumer's deliveries against its
//! client's reads, the consumer's close and the end of the stream.
//!
//! Layer: test harness.
//! - **Owns.** The invariants that the relay asks the executing node for the next delivery only
//!   once its client took the last one, so it holds at most one delivery its client has not read;
//!   that the client reads every delivery the stream brought whole, once and in order; and that a
//!   client that stops reading or a stream that ends never shows the relay a broken contract.
//! - **Depends on.** The production delivery relay, the place it reserves for the next delivery
//!   and the selected channels and atomics.
//! - **Must not know.** The duplex transport, the session's frames or the emitter behind the
//!   executing node.
//!
//! `serve_forwarded` waits for a place to ask for the next delivery beside what the stream brings,
//! as [`relay_owner`] does, and beside its settlements, heartbeats and silence limit, which take
//! nothing from the relay.

use std::num::NonZeroU32;

use nervix_model_harness::shuttle::check_random_and_pct;
use nervix_primitives::sync::atomic::AtomicUsize;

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
/// together what the stream brings, until the stream ends (`None`) or the relay does.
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
                    None => return None,
                };
                if let Err(end) = handled {
                    return Some(end);
                }
            }
            place = relay.place(), if relay.waits_to_ask() => match place {
                Ok(place) => {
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

/// The executing node: it sends delivery `0`, `1`, … up to `deliveries`, each only once it is
/// asked for, counting every ask in `asked`, then ends the stream.
async fn executing_node(
    mut asks: mpsc::UnboundedReceiver<()>,
    stream: mpsc::UnboundedSender<Sent>,
    deliveries: u8,
    asked: Arc<AtomicUsize>,
) {
    for index in 0..deliveries {
        if asks.recv().await.is_none() {
            return;
        }
        asked.fetch_add(1, Ordering::SeqCst);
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
}

/// The client: it reads up to `reads` deliveries, checking each one's bytes and that the relay had
/// asked for no more than the one after it, and returns which deliveries it read.
async fn client(
    mut session: mpsc::Receiver<ConsumerDelivery>,
    reads: usize,
    asked: Arc<AtomicUsize>,
) -> Vec<u8> {
    let mut read = Vec::new();
    while read.len() < reads {
        let Some(delivery) = session.recv().await else {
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
        let ahead = read
            .len()
            .checked_add(DELIVERIES_AHEAD)
            .assured("a handful of reads plus one fits usize");
        assert!(
            asked.load(Ordering::SeqCst) <= ahead,
            "the relay asked for a delivery before its client took the last one"
        );
    }
    read
}

struct Relayed {
    end: Option<RelayEnd>,
    read: Vec<u8>,
}

/// Relays `deliveries` to a client that reads up to `reads` of them and then stops reading.
async fn relay(deliveries: u8, reads: usize) -> Relayed {
    let (session, received) = mpsc::channel(DELIVERIES_AHEAD);
    let (asks, asked_for) = mpsc::unbounded_channel();
    let (stream, brought) = mpsc::unbounded_channel();
    let asked = Arc::new(AtomicUsize::new(0));
    let node = nervix_primitives::task::spawn(executing_node(
        asked_for,
        stream,
        deliveries,
        asked.clone(),
    ));
    let reader = nervix_primitives::task::spawn(client(received, reads, asked));
    let owner = nervix_primitives::task::spawn(relay_owner(
        DeliveryRelay::new(session, bounds()),
        asks,
        brought,
    ));
    let end = owner.await.assured("the relay's owner completes");
    let read = reader.await.assured("the client completes");
    node.await.assured("the executing node completes");
    Relayed { end, read }
}

/// A client that keeps reading reads every delivery once and in order, the relay asking for the
/// next only once the client took the last one, and the stream's end after its last delivery ends
/// the relay without a broken contract, whether or not the client took that delivery yet.
#[test]
fn shuttle_a_relay_asks_for_the_next_delivery_only_once_its_client_took_the_last_one() {
    check_random_and_pct(|| {
        shuttle::future::block_on(async {
            let relayed = relay(3, 4).await;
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
            let relayed = relay(3, 1).await;
            assert_eq!(relayed.read, vec![0], "the client read one delivery");
            assert_eq!(
                relayed.end,
                Some(RelayEnd::SessionGone),
                "a client that stops reading ends the relay as a session that is gone"
            );
        });
    });
}

/// A stream that ends while its client still reads leaves the client every delivery it brought
/// whole, the one waiting in the client's place included, and nothing more.
#[test]
fn shuttle_a_stream_that_ends_leaves_its_client_every_delivery_it_brought_whole() {
    check_random_and_pct(|| {
        shuttle::future::block_on(async {
            let relayed = relay(2, 3).await;
            assert_eq!(
                relayed.read,
                vec![0, 1],
                "the client reads what the stream brought"
            );
            assert_eq!(relayed.end, None, "the stream's end ends the relay");
        });
    });
}
