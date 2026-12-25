//! Ordering, half-close, and sender-progress coverage for bidirectional frame streams.
//!
//! Layer: test harness.
//!
//! - **Owns.** The pipelined submission, abandoned-receive, sender-progress and lost-connection
//!   scenarios for one ordered duplex stream.
//! - **Depends on.** The interconnect test fixture and typed test messages.
//! - **Must not know.** Product runtime graphs or consensus behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_primitives::sync::CancellationToken;

use super::*;
use crate::answer_admission_tests::{HeldPermits, eventually};

#[derive(Debug, Archive, Serialize, Deserialize)]
struct CountingStream {
    start: u64,
}

#[derive(Debug, Archive, Serialize, Deserialize)]
struct CountingItem {
    value: u64,
}

#[derive(Debug, Archive, Serialize, Deserialize, PartialEq, Eq)]
struct CountingAnswer {
    value: u64,
}

impl InterconnectDuplexRequest for CountingStream {
    type Item = CountingItem;
    type Response = CountingAnswer;

    const NAME: &'static str = "test_counting_stream";
    const CLASS: PoolClass = PoolClass::Replication;
    const SETUP_DEADLINE: crate::DuplexSetupDeadline = crate::DuplexSetupDeadline::Liveness;
}

#[derive(Debug, Archive, Serialize, Deserialize)]
struct ResponseOnlyOpening;

impl InterconnectDuplexRequest for ResponseOnlyOpening {
    type Item = ();
    type Response = CountingAnswer;

    const NAME: &'static str = "test_response_only_opening";
    const CLASS: PoolClass = PoolClass::Commands;
    const SETUP_DEADLINE: crate::DuplexSetupDeadline = crate::DuplexSetupDeadline::Liveness;
}

#[nervix_primitives::test]
async fn a_response_only_opening_ends_input_before_the_owner_replies() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        ..
    } = connected_transports().await;
    transport_b
        .register_duplex_handler::<ResponseOnlyOpening, _, _>(|_, _, mut items| async move {
            let input = items
                .next()
                .await
                .assured("the request direction ends cleanly");
            assert!(input.is_none(), "the opening is the whole request");
            let answers = futures_util::stream::iter([Ok(CountingAnswer { value: 1 })]);
            Ok(DuplexResponses::new(answers))
        })
        .assured("the peer registers one response-only handler");

    let (first, end) = timeout(Duration::from_secs(10), async {
        let mut answers = transport_a
            .request_response_frames(&node_b, ResponseOnlyOpening)
            .await
            .assured("the owner accepts the complete request");
        let first = answers.next().await.assured("the owner sends its answer");
        let end = answers
            .next()
            .await
            .assured("the owner ends its reply cleanly");
        (first, end)
    })
    .await
    .assured("the owner can await the input end before sending its reply");
    assert_eq!(first, Some(CountingAnswer { value: 1 }));
    assert_eq!(end, None);
    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

const PIPELINED_ITEMS: u64 = 32;

#[derive(Debug, Archive, Serialize, Deserialize)]
struct BulkOpening;

impl InterconnectDuplexRequest for BulkOpening {
    type Item = CountingItem;
    type Response = CountingAnswer;
    const NAME: &'static str = "test_bulk_opening";
    const CLASS: PoolClass = PoolClass::Bulk;
    const SUBQUOTA: RequestSubquota = RequestSubquota::Snapshot;
    const SETUP_DEADLINE: crate::DuplexSetupDeadline = crate::DuplexSetupDeadline::Liveness;
}

/// A duplex opening its responder's class has no room for now waits for that room instead of being
/// refused, and the stream opens once room frees.
#[nervix_primitives::test]
async fn a_duplex_opening_a_full_class_cannot_decode_now_waits_and_opens_once_room_frees() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        executor_b,
        ..
    } = connected_transports().await;
    transport_b
        .register_duplex_handler::<BulkOpening, _, _>(|_, _, _| async {
            Ok(DuplexResponses::new(futures_util::stream::empty()))
        })
        .assured("the fresh transport registers one bulk opening handler");
    let capacity = executor_b.memory(MemoryClass::Bulk).capacity_bytes;
    let held = executor_b
        .try_reserve(MemoryClass::Bulk, capacity)
        .assured("the fixture holds the whole untouched bulk class");
    let opener = transport_a.clone();
    let opening = nervix_primitives::task::spawn(async move {
        opener.open_duplex_stream(&node_b, BulkOpening).await
    });
    nervix_primitives::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !opening.is_finished(),
        "a full class holds the opening's decoding back instead of refusing it"
    );
    drop(held);
    let opened = opening.await.assured("the opening task is joined");
    if let Ok((_sender, mut receiver)) = opened {
        assert!(
            receiver
                .next()
                .await
                .assured("the opened stream completes")
                .is_none()
        );
    } else {
        panic!("the duplex stream must open once memory is released");
    }
    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
    assert_eq!(executor_b.memory(MemoryClass::Bulk).reserved_bytes, 0);
}

/// An opening that can be larger than the window its peer grants a stream.
#[derive(Debug, Archive, Serialize, Deserialize)]
struct PaddedOpening {
    padding: Vec<u8>,
}

impl InterconnectDuplexRequest for PaddedOpening {
    type Item = ();
    type Response = CountingAnswer;

    const NAME: &'static str = "test_padded_opening";
    const CLASS: PoolClass = PoolClass::Commands;
    const SETUP_DEADLINE: crate::DuplexSetupDeadline = crate::DuplexSetupDeadline::Liveness;
}

/// The network between two transports, which a test can cut while both transports live on.
struct Cable {
    port: u16,
    cut: CancellationToken,
}

impl Cable {
    async fn to(target: std::net::SocketAddr) -> Self {
        let listener = nervix_primitives::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("the cable binds a free port");
        let port = listener
            .local_addr()
            .expect("the bound cable has an address")
            .port();
        let cut = CancellationToken::new();
        let is_cut = cut.clone();
        // Cancelling drops the listener and both ends of every connection.
        nervix_primitives::task::spawn(is_cut.run_until_cancelled_owned(async move {
            let mut connections = nervix_primitives::task::JoinSet::new();
            loop {
                nervix_primitives::task::consume_budget().await;
                let (mut near, _) = listener
                    .accept()
                    .await
                    .expect("the cable takes each connection");
                connections.spawn(async move {
                    let mut far = nervix_primitives::net::TcpStream::connect(target).await?;
                    tokio::io::copy_bidirectional(&mut near, &mut far).await
                });
            }
        }));
        Self { port, cut }
    }
}

/// A connection lost while its peer still takes an opening ends the opening with that loss. The
/// sending direction only finds its stream closed, which does not tell the loss from a peer that
/// ended the stream.
#[nervix_primitives::test]
async fn an_opening_a_lost_connection_cuts_fails_with_that_loss() {
    let window = 64 * 1024;
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        executor_b,
        ..
    } = bound_transports_with_options(TransportOptions {
        initial_stream_window_bytes: window,
        ..TransportOptions::default()
    })
    .await;
    transport_b
        .register_duplex_handler::<PaddedOpening, _, _>(|_, _, _| async {
            Ok(DuplexResponses::new(futures_util::stream::empty()))
        })
        .assured("the fresh transport registers one padded opening handler");
    let cable = Cable::to(transport_b.local_addr()).await;
    transport_a
        .register_outbound_target(node_b.clone(), NodeEndpoint::new("localhost", cable.port));
    let opened = transport_a
        .open_duplex_stream(
            &node_b,
            PaddedOpening {
                padding: Vec::new(),
            },
        )
        .await
        .expect("a small opening crosses the cable");
    drop(opened);

    // A peer without room for an opening reads none of it, so a large one waits for its window.
    let capacity = executor_b.memory(MemoryClass::Commands).capacity_bytes;
    let held = executor_b
        .reserve(MemoryClass::Commands, capacity)
        .await
        .expect("the fixture holds the whole class");
    let padding = vec![
        3;
        usize::try_from(window)
            .expect("the window fits every supported pointer width")
            .checked_mul(4)
            .expect("four windows fit every supported pointer width")
    ];
    let opener = transport_a.clone();
    let opening = nervix_primitives::task::spawn(async move {
        opener
            .open_duplex_stream(&node_b, PaddedOpening { padding })
            .await
            .map(drop)
    });
    nervix_primitives::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !opening.is_finished(),
        "an opening larger than its window waits for a peer that reads nothing"
    );
    cable.cut.cancel();
    let lost = timeout(Duration::from_secs(10), opening)
        .await
        .expect("the lost connection ends the opening")
        .expect("the opening task joins")
        .expect_err("the connection the opening was sent on is gone");
    assert!(
        matches!(
            lost.downcast_ref::<TransportError>(),
            Some(TransportError::Http2(cause)) if cause.is_io()
        ),
        "{lost:?}"
    );

    drop(held);
    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

/// Answer every frame with its value plus the stream's starting offset, in arrival order.
fn register_counting_handler(transport: &Transport) {
    transport
        .register_duplex_handler::<CountingStream, _, _>(|_context, opening, items| async move {
            let stream = futures_util::stream::unfold(
                (opening.start, items),
                |(start, mut items)| async move {
                    let charged = match items.next().await {
                        Ok(Some(charged)) => charged,
                        Ok(None) => return None,
                        Err(error) => return Some((Err(error), (start, items))),
                    };
                    let answered = charged.item.value.checked_add(start)?;
                    Some((Ok(CountingAnswer { value: answered }), (start, items)))
                },
            );
            Ok(DuplexResponses::new(stream))
        })
        .assured("the fresh test transport has no duplex handler with this name");
}

#[nervix_primitives::test]
async fn a_duplex_stream_answers_every_frame_in_submission_order() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        ..
    } = connected_transports().await;
    register_counting_handler(&transport_b);

    let (mut sender, mut receiver) = transport_a
        .open_duplex_stream(&node_b, CountingStream { start: 100 })
        .await
        .expect("the duplex test stream should open");

    for value in 0..PIPELINED_ITEMS {
        let bytes = sender
            .send(CountingItem { value })
            .await
            .expect("every pipelined frame should be submitted");
        assert!(bytes > 0, "a submitted frame reports the bytes it carried");
    }
    sender
        .finish()
        .expect("the initiator should half-close its direction");

    for value in 0..PIPELINED_ITEMS {
        let answer = timeout(Duration::from_secs(10), receiver.next())
            .await
            .expect("the answer should arrive before the test deadline")
            .expect("the duplex stream should stay healthy")
            .expect("every submitted frame should be answered");
        assert_eq!(
            answer,
            CountingAnswer {
                value: value
                    .checked_add(100)
                    .assured("the test submits a bounded number of frames")
            },
            "answers must arrive in submission order"
        );
    }
    assert!(
        timeout(Duration::from_secs(10), receiver.next())
            .await
            .expect("the half-close should arrive before the test deadline")
            .expect("the duplex stream should stay healthy")
            .is_none(),
        "the responder ends its direction once the initiator half-closes"
    );

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

#[nervix_primitives::test]
async fn a_duplex_sender_reports_when_its_peer_last_accepted_its_bytes() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        ..
    } = connected_transports().await;
    register_counting_handler(&transport_b);

    let (mut sender, mut receiver) = transport_a
        .open_duplex_stream(&node_b, CountingStream { start: 0 })
        .await
        .expect("the duplex test stream should open");
    let progress = sender.progress();

    let before_send = Instant::now();
    sender
        .send(CountingItem { value: 7 })
        .await
        .expect("the frame should be submitted");
    let accepted_at = progress.last_accepted_at();
    assert!(
        accepted_at >= before_send,
        "a frame the peer accepted must move the sender's progress past the moment it was sent"
    );

    let answer = timeout(Duration::from_secs(10), receiver.next())
        .await
        .expect("the answer should arrive before the test deadline")
        .expect("the duplex stream should stay healthy")
        .expect("the submitted frame should be answered");
    assert_eq!(
        answer,
        CountingAnswer { value: 7 },
        "the peer answers the frame it accepted"
    );
    assert_eq!(
        progress.last_accepted_at(),
        accepted_at,
        "answers arriving from the peer must not count as the peer accepting the sender's bytes"
    );

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

#[derive(Debug, Archive, Serialize, Deserialize)]
struct ReplicationShareRequest;

#[derive(Debug, Archive, Serialize, Deserialize, PartialEq, Eq)]
struct ReplicationShareResponse;

impl InterconnectRequest for ReplicationShareRequest {
    type Response = ReplicationShareResponse;

    const NAME: &'static str = "test_replication_share";
    const CLASS: PoolClass = PoolClass::Replication;
}

#[nervix_primitives::test]
async fn an_open_append_stream_cannot_consume_shared_replication_streams() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        ..
    } = connected_transports().await;
    // The handler never answers, so the stream this opens stays open for the whole test.
    transport_b
        .register_duplex_handler::<AppendLikeStream, _, _>(|_context, _opening, items| async move {
            let held = futures_util::stream::unfold(items, |mut items| async move {
                match items.next().await {
                    Ok(Some(_)) | Ok(None) => None,
                    Err(error) => Some((Err(error), items)),
                }
            });
            Ok(DuplexResponses::new(held))
        })
        .assured("the fresh test transport has no append handler with this name");
    transport_b
        .register_handler::<ReplicationShareRequest, _, _>(|_context, _request| async move {
            ReplicationShareResponse
        })
        .assured("the fresh test transport has no shared replication handler with this name");

    let held = transport_a
        .open_duplex_stream(&node_b, AppendLikeStream)
        .await
        .expect("the reserved append stream should open");

    assert_eq!(
        timeout(
            Duration::from_secs(10),
            transport_a.request(&node_b, ReplicationShareRequest),
        )
        .await
        .expect("a shared replication request must not wait behind the append stream")
        .expect("the shared replication request should succeed"),
        ReplicationShareResponse
    );

    drop(held);
    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

#[derive(Debug, Archive, Serialize, Deserialize)]
struct AppendLikeStream;

impl InterconnectDuplexRequest for AppendLikeStream {
    type Item = CountingItem;
    type Response = CountingAnswer;

    const NAME: &'static str = "test_append_like_stream";
    const CLASS: PoolClass = PoolClass::Replication;
    const SUBQUOTA: RequestSubquota = RequestSubquota::Append;
    const SETUP_DEADLINE: crate::DuplexSetupDeadline = crate::DuplexSetupDeadline::Liveness;
}

/// How many frames the holding handler is given before the test reads what its class is charged.
const HELD_FRAMES: u64 = 4;

/// A follower whose Raft core is behind holds decoded batches instead of answering them, because
/// it answers a batch only once it has appended it durably. The charge for each decoded frame has
/// to stay with the frame for exactly that long: released at the decode boundary it would leave
/// the node holding batches no budget can see, and no backpressure would ever reach the leader.
#[nervix_primitives::test]
async fn frames_a_handler_holds_stay_charged_to_its_class_until_it_drops_them() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        executor_b,
        ..
    } = connected_transports().await;
    let (held_tx, mut held_rx) = mpsc::unbounded_channel();
    transport_b
        .register_duplex_handler::<AppendLikeStream, _, _>(move |_context, _opening, items| {
            let held = held_tx.clone();
            async move {
                // Decode every frame and hold it, answering none, as a follower does while its
                // core has not caught up with what the leader has already sent.
                nervix_primitives::task::spawn(async move {
                    let mut items = items;
                    while let Ok(Some(charged)) = items.next().await {
                        if held.send(charged).is_err() {
                            break;
                        }
                    }
                });
                Ok(DuplexResponses::new(futures_util::stream::pending()))
            }
        })
        .assured("the fresh test transport has no append handler with this name");

    let (mut sender, _receiver) = transport_a
        .open_duplex_stream(&node_b, AppendLikeStream)
        .await
        .expect("the append-like stream should open");
    let idle = executor_b.snapshot().commands_memory.reserved_bytes;

    for value in 0..HELD_FRAMES {
        sender
            .send(CountingItem { value })
            .await
            .expect("the responder keeps accepting frames while it holds the earlier ones");
    }
    let mut held = Vec::new();
    for _ in 0..HELD_FRAMES {
        let charged = timeout(Duration::from_secs(10), held_rx.recv())
            .await
            .expect("every frame should be decoded before the test deadline")
            .expect("the holding handler should still be running");
        held.push(charged);
    }

    let charged = executor_b.snapshot().commands_memory.reserved_bytes;
    assert!(
        charged > idle,
        "frames the handler still holds must stay charged to its class: it held {idle} bytes \
         before they arrived and {charged} while holding {HELD_FRAMES} of them"
    );

    drop(held);
    let released = executor_b.snapshot().commands_memory.reserved_bytes;
    assert!(
        released < charged,
        "dropping the decoded frames must return their charge: the class held {charged} bytes \
         while they were held and {released} after they were dropped"
    );

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

#[nervix_primitives::test]
async fn opening_a_duplex_stream_without_a_handler_fails() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        ..
    } = connected_transports().await;

    let opened = transport_a
        .open_duplex_stream(&node_b, CountingStream { start: 0 })
        .await;
    assert!(
        opened.is_err(),
        "a peer with no registered duplex handler must refuse the stream"
    );

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

/// How many frames a caller abandons its waits for while they are decoded.
const ABANDONED_WAIT_FRAMES: u64 = 16;

/// A caller that selects a receive against a timer or a command abandons the receive whenever the
/// other arm wins. A receive that already took its frame off the stream waits for the frame's
/// decoding on the CPU pool, so the next receive must finish that frame instead of reading past it.
#[nervix_primitives::test]
async fn a_receive_abandoned_while_its_frame_decodes_leaves_the_frame_to_the_next_receive() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        ..
    } = connected_transports().await;
    register_counting_handler(&transport_b);

    let (mut sender, mut receiver) = transport_a
        .open_duplex_stream(&node_b, CountingStream { start: 0 })
        .await
        .expect("the duplex test stream should open");
    for value in 0..ABANDONED_WAIT_FRAMES {
        sender
            .send(CountingItem { value })
            .await
            .expect("every frame should be submitted");
    }
    sender
        .finish()
        .expect("the initiator should half-close its direction");

    let deadline = Instant::now() + Duration::from_secs(10);
    let mut answered = Vec::new();
    loop {
        nervix_primitives::task::consume_budget().await;
        // Each receive is polled once and dropped unless it is ready, as a losing select arm is.
        let Some(answer) = receiver.next().now_or_never() else {
            assert!(
                Instant::now() < deadline,
                "every answer should arrive before the test deadline, and {answered:?} did"
            );
            nervix_primitives::time::sleep(Duration::from_millis(1)).await;
            continue;
        };
        let answer = answer.expect("the duplex stream should stay healthy");
        let Some(answer) = answer else {
            break;
        };
        answered.push(answer.value);
    }
    assert_eq!(
        answered,
        (0..ABANDONED_WAIT_FRAMES).collect::<Vec<_>>(),
        "abandoning a receive must lose no answer and reorder none"
    );

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

#[derive(Debug, Archive, Serialize, Deserialize)]
struct AbandoningStream;

impl InterconnectDuplexRequest for AbandoningStream {
    type Item = CountingItem;
    type Response = CountingAnswer;

    const NAME: &'static str = "test_abandoning_stream";
    const CLASS: PoolClass = PoolClass::Replication;
    const SETUP_DEADLINE: crate::DuplexSetupDeadline = crate::DuplexSetupDeadline::Liveness;
}

/// The responding side reads its frames the same way: a handler selecting its next frame against a
/// heartbeat abandons that read whenever the heartbeat wins.
#[nervix_primitives::test]
async fn a_handler_read_abandoned_while_its_frame_decodes_leaves_the_frame_to_the_next_read() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        ..
    } = connected_transports().await;
    transport_b
        .register_duplex_handler::<AbandoningStream, _, _>(|_context, _opening, items| async move {
            let answers = futures_util::stream::unfold(items, |mut items| async move {
                loop {
                    nervix_primitives::task::consume_budget().await;
                    // Each read is polled once and dropped unless it is ready.
                    let Some(read) = items.next().now_or_never() else {
                        nervix_primitives::time::sleep(Duration::from_millis(1)).await;
                        continue;
                    };
                    return match read {
                        Ok(Some(charged)) => Some((
                            Ok(CountingAnswer {
                                value: charged.item.value,
                            }),
                            items,
                        )),
                        Ok(None) => None,
                        Err(error) => Some((Err(error), items)),
                    };
                }
            });
            Ok(DuplexResponses::new(answers))
        })
        .assured("the fresh test transport has no duplex handler with this name");

    let (mut sender, mut receiver) = transport_a
        .open_duplex_stream(&node_b, AbandoningStream)
        .await
        .expect("the duplex test stream should open");
    for value in 0..ABANDONED_WAIT_FRAMES {
        sender
            .send(CountingItem { value })
            .await
            .expect("every frame should be submitted");
    }
    sender
        .finish()
        .expect("the initiator should half-close its direction");

    let mut answered = Vec::new();
    while let Some(answer) = timeout(Duration::from_secs(10), receiver.next())
        .await
        .expect("every answer should arrive before the test deadline")
        .expect("the duplex stream should stay healthy")
    {
        nervix_primitives::task::consume_budget().await;
        answered.push(answer.value);
    }
    assert_eq!(
        answered,
        (0..ABANDONED_WAIT_FRAMES).collect::<Vec<_>>(),
        "abandoning a handler's read must lose no frame and reorder none"
    );

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

/// How many frames of a stream arrive while their class has no room for them. The large ones leave
/// more behind in all than the stream's receive window holds, so a stream that does not give all of
/// it back stalls before the last one.
const FRAMES_WITHOUT_MEMORY: u64 = 8;

/// What the class has free when a small frame arrives. It is less than any frame needs.
const NO_ROOM_BYTES: u64 = 1;

/// What the class has free when a large frame arrives: room for its first chunks, but not for all
/// of it.
const ROOM_FOR_A_PART_BYTES: u64 = 20 * 1024;

const _: () = assert!(ROOM_FOR_A_PART_BYTES < LARGE_FRAME_PADDING_BYTES);

/// Hold everything the commands class of `executor` has but `free` bytes, once nothing else is
/// charged to it.
async fn hold_all_but(executor: &Executor, free: u64) -> nervix_execution::Reservation {
    eventually(executor, "an idle commands class", |executor| {
        executor.memory(MemoryClass::Commands).reserved_bytes == 0
    })
    .await;
    let held = executor
        .memory(MemoryClass::Commands)
        .capacity_bytes
        .checked_sub(free)
        .assured("the class is larger than the room a test leaves in it");
    executor
        .try_reserve(MemoryClass::Commands, held)
        .assured("an idle class admits less than its capacity")
}

/// Wait until a charge waits for room in the commands class of `executor`. A waiting charge takes
/// what little the class still has, so nothing is free from then on.
async fn waited_for_memory(executor: &Executor) {
    eventually(executor, "a frame's wait for memory", |executor| {
        executor.memory(MemoryClass::Commands).available_bytes() == 0
    })
    .await;
}

/// A stream whose answers carry the padding its opening asks for.
#[derive(Debug, Archive, Serialize, Deserialize)]
struct PaddedAnswerStream {
    padding: Vec<u8>,
}

impl InterconnectDuplexRequest for PaddedAnswerStream {
    type Item = CountingItem;
    type Response = LargeAnswer;

    const NAME: &'static str = "test_padded_answer_stream";
    const CLASS: PoolClass = PoolClass::Replication;
    const SETUP_DEADLINE: crate::DuplexSetupDeadline = crate::DuplexSetupDeadline::Liveness;
}

/// A receive that took a part of its frame off the stream may have to wait for the memory to keep
/// it. A caller that selects the receive against a timer or a command drops it while it waits, and
/// the next receive must go on with exactly that part.
#[nervix_primitives::test]
async fn a_receive_abandoned_while_its_frame_waits_for_memory_leaves_the_frame_to_the_next_receive()
{
    receives_abandoned_without_memory_leave_their_frames(Vec::new(), NO_ROOM_BYTES).await;
}

/// The same with a frame of several chunks, whose first ones the reader has already kept.
#[nervix_primitives::test]
async fn a_receive_abandoned_partway_through_its_frame_leaves_all_of_it_to_the_next_receive() {
    receives_abandoned_without_memory_leave_their_frames(
        large_frame_padding(),
        ROOM_FOR_A_PART_BYTES,
    )
    .await;
}

async fn receives_abandoned_without_memory_leave_their_frames(padding: Vec<u8>, free: u64) {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        executor_a,
        ..
    } = connected_transports().await;
    transport_b
        .register_duplex_handler::<PaddedAnswerStream, _, _>(
            |_context, opening, items| async move {
                let answers = futures_util::stream::unfold(
                    (opening.padding, items),
                    |(padding, mut items)| async move {
                        let value = match items.next().await {
                            Ok(Some(charged)) => charged.item.value,
                            Ok(None) => return None,
                            Err(error) => return Some((Err(error), (padding, items))),
                        };
                        let answer = LargeAnswer {
                            value,
                            padding: padding.clone(),
                        };
                        Some((Ok(answer), (padding, items)))
                    },
                );
                Ok(DuplexResponses::new(answers))
            },
        )
        .assured("the fresh test transport has no duplex handler with this name");

    let (mut sender, mut receiver) = transport_a
        .open_duplex_stream(
            &node_b,
            PaddedAnswerStream {
                padding: padding.clone(),
            },
        )
        .await
        .expect("the duplex test stream should open");
    for value in 0..FRAMES_WITHOUT_MEMORY {
        sender
            .send(CountingItem { value })
            .await
            .expect("every frame should be submitted");
    }
    sender
        .finish()
        .expect("the initiator should half-close its direction");

    for value in 0..FRAMES_WITHOUT_MEMORY {
        // The first answer uses up what the stream charged as it opened, so each later one has to
        // charge for itself.
        if value > 0 {
            let held = hold_all_but(&executor_a, free).await;
            nervix_primitives::select! {
                received = receiver.next() => {
                    panic!("the class has no room for answer {value}, yet it arrived: {received:?}")
                }
                () = waited_for_memory(&executor_a) => {}
            }
            drop(held);
        }
        let answer = timeout(Duration::from_secs(10), receiver.next())
            .await
            .expect("every answer should arrive before the test deadline")
            .expect("the duplex stream should stay healthy")
            .expect("every submitted frame should be answered");
        assert_eq!(
            answer.value, value,
            "the answer an abandoned receive took off the stream is the next receive's"
        );
        assert_eq!(answer.padding, padding, "answer {value} arrives unchanged");
    }
    assert!(
        timeout(Duration::from_secs(10), receiver.next())
            .await
            .expect("the half-close should arrive before the test deadline")
            .expect("the duplex stream should stay healthy")
            .is_none(),
        "the responder ends its direction once the initiator half-closes"
    );
    eventually(
        &executor_a,
        "a class that holds nothing for a finished stream",
        |executor| executor.memory(MemoryClass::Commands).reserved_bytes == 0,
    )
    .await;

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

/// How a test makes a handler drop the read it waits in.
#[derive(Clone)]
struct ReadInterrupt {
    /// Ends the handler's wait for its next frame, as a heartbeat or a command does.
    due: StdArc<Notify>,
    /// Told once the handler has dropped that read.
    dropped: StdArc<Notify>,
}

/// Answer each large frame with its value, dropping the read of the next one whenever the returned
/// interrupt is due.
fn register_interrupted_handler(transport: &Transport) -> ReadInterrupt {
    let interrupt = ReadInterrupt {
        due: StdArc::new(Notify::new()),
        dropped: StdArc::new(Notify::new()),
    };
    let interrupts = interrupt.clone();
    transport
        .register_duplex_handler::<LargeFrameStream, _, _>(move |_context, _opening, items| {
            let interrupt = interrupts.clone();
            async move {
                let answers = futures_util::stream::unfold(
                    (items, interrupt),
                    |(mut items, interrupt)| async move {
                        loop {
                            nervix_primitives::task::consume_budget().await;
                            let read = nervix_primitives::select! {
                                read = items.next() => read,
                                () = interrupt.due.notified() => {
                                    interrupt.dropped.notify_one();
                                    continue;
                                }
                            };
                            let value = match read {
                                Ok(Some(charged)) => charged.item.value,
                                Ok(None) => return None,
                                Err(error) => return Some((Err(error), (items, interrupt))),
                            };
                            return Some((Ok(CountingAnswer { value }), (items, interrupt)));
                        }
                    },
                );
                Ok(DuplexResponses::new(answers))
            }
        })
        .assured("the fresh test transport has no large frame handler");
    interrupt
}

/// The responding side reads its frames the same way: a handler that selects its next frame against
/// a heartbeat drops the read while the frame waits for memory.
#[nervix_primitives::test]
async fn a_handler_read_abandoned_while_its_frame_waits_for_memory_leaves_the_frame_to_the_next_read()
 {
    handler_reads_abandoned_without_memory_leave_their_frames(Vec::new(), NO_ROOM_BYTES).await;
}

/// The same with a frame of several chunks, whose first ones the reader has already kept.
#[nervix_primitives::test]
async fn a_handler_read_abandoned_partway_through_its_frame_leaves_all_of_it_to_the_next_read() {
    handler_reads_abandoned_without_memory_leave_their_frames(
        large_frame_padding(),
        ROOM_FOR_A_PART_BYTES,
    )
    .await;
}

async fn handler_reads_abandoned_without_memory_leave_their_frames(padding: Vec<u8>, free: u64) {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        executor_b,
        ..
    } = connected_transports().await;
    let interrupt = register_interrupted_handler(&transport_b);
    let (mut sender, mut receiver) = transport_a
        .open_duplex_stream(&node_b, LargeFrameStream)
        .await
        .expect("the duplex test stream should open");

    for value in 0..FRAMES_WITHOUT_MEMORY {
        let frame = LargeItem {
            value,
            padding: padding.clone(),
        };
        // The first frame uses up what the stream charged as it opened, so each later one has to
        // charge for itself.
        let held = if value > 0 {
            Some(hold_all_but(&executor_b, free).await)
        } else {
            None
        };
        let abandoned = async {
            let Some(held) = held else {
                return;
            };
            waited_for_memory(&executor_b).await;
            interrupt.due.notify_one();
            interrupt.dropped.notified().await;
            drop(held);
        };
        // A large frame crosses only as far as the handler reads it.
        let (sent, ()) = futures_util::future::join(sender.send(frame), abandoned).await;
        sent.expect("every frame should be submitted");
        let answer = timeout(Duration::from_secs(10), receiver.next())
            .await
            .unwrap_or_else(|_| {
                panic!("frame {value} went with the read that was dropped: nobody answered it")
            })
            .expect("the duplex stream should stay healthy")
            .expect("every submitted frame should be answered");
        assert_eq!(
            answer,
            CountingAnswer { value },
            "the frame an abandoned read took off the stream is the next read's"
        );
    }
    sender
        .finish()
        .expect("the initiator should half-close its direction");
    assert!(
        timeout(Duration::from_secs(10), receiver.next())
            .await
            .expect("the half-close should arrive before the test deadline")
            .expect("the duplex stream should stay healthy")
            .is_none(),
        "the responder ends its direction once the initiator half-closes"
    );
    eventually(
        &executor_b,
        "a class that holds nothing for a finished stream",
        |executor| executor.memory(MemoryClass::Commands).reserved_bytes == 0,
    )
    .await;

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

/// Padding that makes a frame larger than a cooperative unit, so its encoding and its decoding run
/// behind the data-path semaphore rather than inline.
const LARGE_FRAME_PADDING_BYTES: u64 = 80 * 1024;

const _: () = assert!(LARGE_FRAME_PADDING_BYTES > nervix_execution::INLINE_JOB_BYTES);

fn large_frame_padding() -> Vec<u8> {
    vec![
        3;
        usize::try_from(LARGE_FRAME_PADDING_BYTES)
            .assured("eighty kibibytes fit every supported pointer width")
    ]
}

/// A frame larger than a cooperative unit.
#[derive(Debug, Archive, Serialize, Deserialize)]
struct LargeItem {
    value: u64,
    padding: Vec<u8>,
}

impl LargeItem {
    fn new(value: u64) -> Self {
        Self {
            value,
            padding: large_frame_padding(),
        }
    }
}

/// An answer larger than a cooperative unit.
#[derive(Debug, Archive, Serialize, Deserialize, PartialEq, Eq)]
struct LargeAnswer {
    value: u64,
    padding: Vec<u8>,
}

impl LargeAnswer {
    fn new(value: u64) -> Self {
        Self {
            value,
            padding: large_frame_padding(),
        }
    }
}

/// A stream whose frames are larger than a cooperative unit, each answered with its value.
#[derive(Debug, Archive, Serialize, Deserialize)]
struct LargeFrameStream;

impl InterconnectDuplexRequest for LargeFrameStream {
    type Item = LargeItem;
    type Response = CountingAnswer;

    const NAME: &'static str = "test_large_frame_stream";
    const CLASS: PoolClass = PoolClass::Replication;
    const SETUP_DEADLINE: crate::DuplexSetupDeadline = crate::DuplexSetupDeadline::Liveness;
}

/// Answer each large frame with its value.
fn register_large_frame_handler(transport: &Transport) {
    transport
        .register_duplex_handler::<LargeFrameStream, _, _>(|_context, _opening, items| async move {
            let stream = futures_util::stream::unfold(items, |mut items| async move {
                let charged = match items.next().await {
                    Ok(Some(charged)) => charged,
                    Ok(None) => return None,
                    Err(error) => return Some((Err(error), items)),
                };
                let value = charged.item.value;
                Some((Ok(CountingAnswer { value }), items))
            });
            Ok(DuplexResponses::new(stream))
        })
        .assured("the fresh test transport has no large frame handler");
}

/// A stream whose handler answers each frame, with an answer larger than a cooperative unit, only
/// once the test opens its gate, so a test can hold every data-path permit between a frame's
/// decoding and its answer's encoding or arrival.
#[derive(Debug, Archive, Serialize, Deserialize)]
struct GatedStream;

impl InterconnectDuplexRequest for GatedStream {
    type Item = CountingItem;
    type Response = LargeAnswer;

    const NAME: &'static str = "test_gated_stream";
    const CLASS: PoolClass = PoolClass::Replication;
    const SETUP_DEADLINE: crate::DuplexSetupDeadline = crate::DuplexSetupDeadline::Liveness;
}

/// What a test holds of the one gated stream it opens: the value of each frame its handler
/// decoded, and the gate that lets the handler answer the next one.
struct Gate {
    decoded: mpsc::Receiver<u64>,
    answer: mpsc::Sender<()>,
}

/// Answer each frame with its own value once the test opens the gate.
fn register_gated_handler(transport: &Transport) -> Gate {
    let (decoded_sender, decoded) = mpsc::channel::<u64>(1);
    let (answer, gate) = mpsc::channel::<()>(1);
    let gate = StdArc::new(nervix_primitives::sync::blocking::Mutex::new(Some(gate)));
    transport
        .register_duplex_handler::<GatedStream, _, _>(move |_context, _opening, items| {
            let decoded = decoded_sender.clone();
            let gate = gate.lock().take();
            async move {
                let Some(gate) = gate else {
                    return Err(Report::new(StreamHandlerError::new(
                        "the test opens one gated stream".to_string(),
                    )));
                };
                let stream = futures_util::stream::unfold(
                    (items, decoded, gate),
                    |(mut items, decoded, mut gate)| async move {
                        let charged = match items.next().await {
                            Ok(Some(charged)) => charged,
                            Ok(None) => return None,
                            Err(error) => return Some((Err(error), (items, decoded, gate))),
                        };
                        let value = charged.item.value;
                        drop(charged);
                        if decoded.send(value).await.is_err() {
                            return None;
                        }
                        gate.recv().await?;
                        Some((Ok(LargeAnswer::new(value)), (items, decoded, gate)))
                    },
                );
                Ok(DuplexResponses::new(stream))
            }
        })
        .assured("the fresh test transport has no gated stream handler");
    Gate { decoded, answer }
}

/// Open a gated stream, submit one frame and wait until the responder has decoded it.
async fn decoded_gated_frame(
    transport: &Transport,
    node: &ClusterNodeName,
    gate: &mut Gate,
) -> (DuplexSender<GatedStream>, DuplexReceiver<GatedStream>) {
    let (mut sender, receiver) = transport
        .open_duplex_stream(node, GatedStream)
        .await
        .expect("the gated stream opens");
    sender
        .send(CountingItem { value: 7 })
        .await
        .expect("the frame leaves the initiator");
    let decoded = timeout(Duration::from_secs(10), gate.decoded.recv())
        .await
        .expect("the responder decodes the frame before the test deadline")
        .expect("the gated handler reports the frame it decoded");
    assert_eq!(decoded, 7);
    (sender, receiver)
}

/// An answer carries work its responder already did, so a responder whose every data-path permit is
/// held holds a large answer's encoding back, with its own charge, instead of refusing it and
/// failing the stream. The answer arrives once a permit frees.
#[nervix_primitives::test]
async fn a_large_answer_waits_for_a_data_path_permit_on_its_responder_and_arrives_once_one_frees() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        executor_b,
        ..
    } = connected_transports().await;
    let mut gate = register_gated_handler(&transport_b);
    let (_sender, mut receiver) = decoded_gated_frame(&transport_a, &node_b, &mut gate).await;

    let held = HeldPermits::hold(&executor_b, CpuSemaphore::DataPath).await;
    let reserved = executor_b.memory(MemoryClass::Commands).reserved_bytes;
    gate.answer
        .send(())
        .await
        .expect("the handler waits for its gate");
    eventually(
        &executor_b,
        "the answer's encoding waiting for a permit with its charge",
        |executor| {
            executor.snapshot().data_path.waiting == 1
                && executor.memory(MemoryClass::Commands).reserved_bytes > reserved
        },
    )
    .await;

    held.release().await;
    let answer = timeout(Duration::from_secs(10), receiver.next())
        .await
        .expect("the answer arrives before the test deadline")
        .expect("the stream stays healthy while its answer waits")
        .expect("the frame is answered");
    assert_eq!(answer, LargeAnswer::new(7));

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

/// Once the initiator resets the stream no answer can reach it, so the reset ends a large answer's
/// wait for a data-path permit on its responder: the waiting encoding is dropped with its charge,
/// and nothing is refused.
#[nervix_primitives::test]
async fn an_initiators_reset_ends_a_large_answers_wait_for_a_data_path_permit_on_its_responder() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        executor_b,
        ..
    } = connected_transports().await;
    let mut gate = register_gated_handler(&transport_b);
    let (sender, receiver) = decoded_gated_frame(&transport_a, &node_b, &mut gate).await;

    let held = HeldPermits::hold(&executor_b, CpuSemaphore::DataPath).await;
    let reserved = executor_b.memory(MemoryClass::Commands).reserved_bytes;
    gate.answer
        .send(())
        .await
        .expect("the handler waits for its gate");
    eventually(
        &executor_b,
        "the answer's encoding waiting for a permit with its charge",
        |executor| {
            executor.snapshot().data_path.waiting == 1
                && executor.memory(MemoryClass::Commands).reserved_bytes > reserved
        },
    )
    .await;

    drop(sender);
    drop(receiver);
    // The responder's frame reader handed its frames over with their bytes, so the reset returns
    // the class to what it held before the answer, and no job waits for a permit any more.
    eventually(
        &executor_b,
        "the reset ending the answer's wait and returning its charge",
        |executor| {
            executor.memory(MemoryClass::Commands).reserved_bytes <= reserved
                && executor.snapshot().data_path.waiting == 0
        },
    )
    .await;

    held.release().await;
    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

/// Once the initiator resets the stream nothing it sent needs taking in, so the reset ends a large
/// frame's wait for a data-path permit on its responder: the waiting decoding is dropped with its
/// charge, and nothing is refused.
#[nervix_primitives::test]
async fn an_initiators_reset_ends_a_large_frames_wait_for_a_data_path_permit_on_its_responder() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        executor_b,
        ..
    } = connected_transports().await;
    register_large_frame_handler(&transport_b);
    let (mut sender, receiver) = transport_a
        .open_duplex_stream(&node_b, LargeFrameStream)
        .await
        .expect("the large frame stream opens");

    let held = HeldPermits::hold(&executor_b, CpuSemaphore::DataPath).await;
    let reserved = executor_b.memory(MemoryClass::Commands).reserved_bytes;
    sender
        .send(LargeItem::new(5))
        .await
        .expect("the frame leaves the initiator");
    eventually(
        &executor_b,
        "the frame's decoding waiting for a permit with its charge",
        |executor| {
            executor.snapshot().data_path.waiting == 1
                && executor.memory(MemoryClass::Commands).reserved_bytes > reserved
        },
    )
    .await;

    drop(sender);
    drop(receiver);
    eventually(
        &executor_b,
        "the reset ending the frame's wait and returning its charge",
        |executor| {
            executor.memory(MemoryClass::Commands).reserved_bytes <= reserved
                && executor.snapshot().data_path.waiting == 0
        },
    )
    .await;

    held.release().await;
    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

/// A large answer that reaches an initiator whose every data-path permit is held waits for a permit
/// to be decoded, holding its charge, instead of failing the stream, and is received once a permit
/// frees. Dropping the receiver instead ends that wait and returns the charge.
#[nervix_primitives::test]
async fn a_large_answer_waits_for_a_data_path_permit_on_its_initiator() {
    for abandon in [false, true] {
        let ConnectedTransports {
            transport_a,
            transport_b,
            node_b,
            ..
        } = connected_transports().await;
        let executor_a = transport_a.inner.executor().clone();
        let mut gate = register_gated_handler(&transport_b);
        let (sender, mut receiver) = decoded_gated_frame(&transport_a, &node_b, &mut gate).await;
        let held = HeldPermits::hold(&executor_a, CpuSemaphore::DataPath).await;
        let reserved = executor_a.memory(MemoryClass::Commands).reserved_bytes;
        let receiving = nervix_primitives::task::spawn(async move {
            let answer = receiver.next().await;
            (answer, receiver)
        });
        gate.answer
            .send(())
            .await
            .expect("the handler waits for its gate");
        // The frame reader hands the answer over with its bytes, so the decoding waits for a permit
        // holding only its own charge.
        eventually(
            &executor_a,
            "the answer's decoding waiting for a permit",
            |executor| executor.snapshot().data_path.waiting > 0,
        )
        .await;
        if abandon {
            receiving.abort();
            drop(sender);
            eventually(
                &executor_a,
                "the dropped receiver returning its decoding's charge",
                |executor| {
                    executor.memory(MemoryClass::Commands).reserved_bytes <= reserved
                        && executor.snapshot().data_path.waiting == 0
                },
            )
            .await;
            held.release().await;
        } else {
            held.release().await;
            let (answer, _receiver) = timeout(Duration::from_secs(10), receiving)
                .await
                .expect("the answer is received before the test deadline")
                .expect("the receiving task is joined");
            let answer = answer
                .expect("the stream stays healthy while its answer waits")
                .expect("the frame is answered");
            assert_eq!(answer, LargeAnswer::new(7));
            drop(sender);
        }
        transport_a.shutdown(crate::test_teardown_ceiling()).await;
        transport_b.shutdown(crate::test_teardown_ceiling()).await;
    }
}

/// A large frame a stream's initiator submits waits for a data-path permit on its responder instead
/// of being refused and failing the stream, as an append stream's batches do, and it is answered
/// once a permit frees.
#[nervix_primitives::test]
async fn a_large_submitted_frame_waits_for_a_data_path_permit_on_its_responder() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        executor_b,
        ..
    } = connected_transports().await;
    register_large_frame_handler(&transport_b);
    let (mut sender, mut receiver) = transport_a
        .open_duplex_stream(&node_b, LargeFrameStream)
        .await
        .expect("the large frame stream opens");

    let held = HeldPermits::hold(&executor_b, CpuSemaphore::DataPath).await;
    let reserved = executor_b.memory(MemoryClass::Commands).reserved_bytes;
    sender
        .send(LargeItem::new(5))
        .await
        .expect("the frame leaves the initiator");
    eventually(
        &executor_b,
        "the frame's decoding waiting with its charge",
        |executor| executor.memory(MemoryClass::Commands).reserved_bytes > reserved,
    )
    .await;

    held.release().await;
    let answer = timeout(Duration::from_secs(10), receiver.next())
        .await
        .expect("the answer arrives before the test deadline")
        .expect("the stream stays healthy while its frame waits")
        .expect("the frame is answered");
    assert_eq!(answer, CountingAnswer { value: 5 });

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

/// An initiator whose every data-path permit is held holds a large frame's encoding back instead
/// of failing the send, and the frame leaves and is answered once a permit frees.
#[nervix_primitives::test]
async fn a_large_submitted_frame_waits_for_a_data_path_permit_on_its_initiator() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        ..
    } = connected_transports().await;
    let executor_a = transport_a.inner.executor().clone();
    register_large_frame_handler(&transport_b);
    let (mut sender, mut receiver) = transport_a
        .open_duplex_stream(&node_b, LargeFrameStream)
        .await
        .expect("the large frame stream opens");

    let held = HeldPermits::hold(&executor_a, CpuSemaphore::DataPath).await;
    let reserved = executor_a.memory(MemoryClass::Commands).reserved_bytes;
    let sending = nervix_primitives::task::spawn(async move {
        let sent = sender.send(LargeItem::new(6)).await;
        (sent, sender)
    });
    eventually(
        &executor_a,
        "the frame's encoding waiting for a permit with its charge",
        |executor| {
            executor.snapshot().data_path.waiting == 1
                && executor.memory(MemoryClass::Commands).reserved_bytes > reserved
        },
    )
    .await;

    held.release().await;
    let (sent, _sender) = timeout(Duration::from_secs(10), sending)
        .await
        .expect("the frame leaves before the test deadline")
        .expect("the sending task is joined");
    sent.expect("the frame is encoded once a permit frees");
    let answer = timeout(Duration::from_secs(10), receiver.next())
        .await
        .expect("the answer arrives before the test deadline")
        .expect("the stream stays healthy while its frame waits")
        .expect("the frame is answered");
    assert_eq!(answer, CountingAnswer { value: 6 });

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}
