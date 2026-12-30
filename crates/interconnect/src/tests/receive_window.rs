//! The receive window a bulk stream grants the node that answers it.
//!
//! Layer: test harness.
//!
//! - **Owns.** Assertions that a bulk response puts one whole bulk receive window in flight before
//!   its reader takes a chunk. The stream backs that window from the node's total before its
//!   request leaves, and a reader can pass through the received bytes under the window's charge.
//! - **Depends on.** The authenticated interconnect test fixture and the executor snapshot.
//! - **Must not know.** What a bulk response carries.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_primitives::sync::atomic::AtomicU64;
use ubyte::ByteUnit;

use super::*;

#[derive(Debug, Archive, Serialize, Deserialize)]
struct WindowedBulkStream;

impl InterconnectStreamRequest for WindowedBulkStream {
    const NAME: &'static str = "test_windowed_bulk_stream";
}

#[nervix_primitives::test]
async fn a_bulk_response_respects_a_smaller_receiver_chunk_before_membership_publication() {
    let receive = PeerReceiveSettings::resolve(
        None,
        None,
        Some(ByteUnit::Kibibyte(8)),
        None,
        &nervix_execution::OperationLimits::default(),
    )
    .assured("positive chunk bound");
    let pair = connected_transports_with_options(TransportOptions {
        peer_receive: Some(receive),
        ..TransportOptions::default()
    })
    .await;
    let executor = pair.executor_b.clone();
    pair.transport_b
        .register_stream_handler::<WindowedBulkStream, _, _>(move |_, _| {
            let executor = executor.clone();
            async move {
                let chunks = futures_util::stream::once(async move {
                    executor
                        .charge_owned(MemoryClass::Commands, vec![9; 64 * 1024])
                        .await
                        .map_err(StreamHandlerError::with_cause)
                });
                Ok(StreamingResponse::new(64 * 1024, chunks))
            }
        })
        .assured("bulk handler registers once");
    let mut response = pair
        .transport_a
        .request_stream(&pair.node_b, WindowedBulkStream)
        .await
        .assured("bootstrap stream opens without a committed claim");
    let mut total = 0_usize;
    while let Some(chunk) = response.next_chunk().await.assured("bounded chunks arrive") {
        assert!(chunk.len() <= 8 * 1024);
        assert!(chunk.as_ref().iter().all(|byte| *byte == 9));
        total = total
            .checked_add(chunk.len())
            .assured("bounded response length");
    }
    assert_eq!(total, 64 * 1024);
    drop(response);
    assert_eq!(pair.executor_a.data_memory().total_bytes, 0);
    pair.transport_a
        .shutdown(crate::test_teardown_ceiling())
        .await;
    pair.transport_b
        .shutdown(crate::test_teardown_ceiling())
        .await;
}

#[derive(Debug, Archive, Serialize, Deserialize)]
struct ExactReadStream;

impl InterconnectStreamRequest for ExactReadStream {
    const NAME: &'static str = "test_exact_read_stream";
}

/// A reader that admitted the memory a bulk response's bytes take reads them in exact lengths
/// straight into that memory. A length that ends inside a chunk leaves the rest of it for the next
/// read, a check for the end that finds more bytes leaves them unread, and the stream takes no bulk
/// memory of its own: the reader never waits for memory while it holds what it admitted.
#[nervix_primitives::test]
async fn a_bulk_response_reads_in_exact_lengths_into_memory_its_reader_admitted() {
    let receive = PeerReceiveSettings::resolve(
        None,
        None,
        Some(ByteUnit::Kibibyte(8)),
        None,
        &nervix_execution::OperationLimits::default(),
    )
    .assured("positive chunk bound");
    let pair = connected_transports_with_options(TransportOptions {
        peer_receive: Some(receive),
        ..TransportOptions::default()
    })
    .await;
    let sent = (0..40 * 1024)
        .map(|index| u8::try_from(index % 251).assured("a remainder of 251 fits a byte"))
        .collect::<Vec<_>>();
    let executor = pair.executor_b.clone();
    let body = sent.clone();
    pair.transport_b
        .register_stream_handler::<ExactReadStream, _, _>(move |_, _| {
            let executor = executor.clone();
            let body = body.clone();
            async move {
                let length = u64::try_from(body.len()).assured("a fixture body fits u64");
                let chunks = futures_util::stream::once(async move {
                    executor
                        .charge_owned(MemoryClass::Commands, body)
                        .await
                        .map_err(StreamHandlerError::with_cause)
                });
                Ok(StreamingResponse::new(length, chunks))
            }
        })
        .assured("bulk handler registers once");
    let mut response = pair
        .transport_a
        .request_stream(&pair.node_b, ExactReadStream)
        .await
        .assured("bootstrap stream opens without a committed claim");
    let reader = pair.transport_a.inner.executor().clone();
    let reserved = || reader.snapshot().commands_memory.reserved_bytes;
    let before = reserved();
    // Lengths that end inside a chunk, at a chunk's end and across several chunks.
    let lengths = [
        3_usize,
        8 * 1024 - 3,
        10 * 1024 + 7,
        40 * 1024 - 18 * 1024 - 7,
    ];
    let mut buffers = Vec::new();
    let mut admitted = 0_u64;
    for (index, length) in lengths.into_iter().enumerate() {
        let bytes = u64::try_from(length).assured("a fixture length fits u64");
        let charge = reader
            .try_reserve(MemoryClass::Commands, bytes)
            .assured("the reader's idle pool admits each read");
        admitted += bytes;
        let mut buffer = nervix_execution::BudgetedBuffer::with_limit(charge, bytes);
        if index == 2 {
            assert!(
                !response.ends().await.assured("the stream answers"),
                "a stream with bytes left does not end where its reader is"
            );
        }
        response
            .read_into(&mut buffer, length)
            .await
            .assured("each exact read is served from the stream");
        assert_eq!(
            reserved(),
            before + admitted,
            "the stream takes no bulk memory of its own beside what its reader admitted"
        );
        buffers.push(nervix_execution::ChargedBytes::from_buffer(buffer));
    }
    assert!(
        response.ends().await.assured("the stream answers"),
        "the stream ends where its reader is"
    );
    let mut read = Vec::new();
    for buffer in &buffers {
        read.extend_from_slice(buffer);
    }
    assert_eq!(read, sent, "the reads return every byte once, in order");
    drop(buffers);
    drop(response);
    pair.transport_a
        .shutdown(crate::test_teardown_ceiling())
        .await;
    pair.transport_b
        .shutdown(crate::test_teardown_ceiling())
        .await;
}

#[derive(Debug, Archive, Serialize, Deserialize)]
struct HandedOutStream;

impl InterconnectStreamRequest for HandedOutStream {
    const NAME: &'static str = "test_handed_out_stream";
    const SUBQUOTA: RequestSubquota = RequestSubquota::Snapshot;
}

/// A reader that passes a bulk response on, as to a file, takes each chunk as it lies in the
/// stream's receive window. It reads a response twice as long as the window while nothing of its
/// Transfer budget is free, so it needs no extra memory for the chunks. The stream gives the part of the
/// window a chunk took back once its reader drops it and asks for the next one.
#[nervix_primitives::test]
async fn a_bulk_response_is_read_from_its_window_while_transfer_is_full() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        executor_b,
        ..
    } = connected_transports().await;
    let window = PeerReceiveSettings::default()
        .bulk_window_bytes
        .value()
        .as_u64();
    let length = window
        .checked_mul(2)
        .assured("two fixture windows fit in u64");
    let sent = (0..length)
        .map(|index| u8::try_from(index % 251).assured("a remainder of 251 fits a byte"))
        .collect::<Vec<_>>();
    let body = sent.clone();
    transport_b
        .register_stream_handler::<HandedOutStream, _, _>(move |_context, _request| {
            let executor = executor_b.clone();
            let body = body.clone();
            async move {
                let chunks = futures_util::stream::once(async move {
                    executor
                        .charge_owned(MemoryClass::Commands, body)
                        .await
                        .map_err(StreamHandlerError::with_cause)
                });
                Ok(StreamingResponse::new(length, chunks))
            }
        })
        .assured("the bulk stream handler registers once");
    let mut response = transport_a
        .request_stream(&node_b, HandedOutStream)
        .await
        .assured("the bulk stream opens");
    use nervix_execution::DataKind;
    let reader = transport_a.inner.executor().clone();
    let free = reader.data_memory().available_bytes(DataKind::Transfer);
    let everything = reader
        .try_reserve(DataKind::Transfer, free)
        .assured("nothing else on the idle reader takes Transfer");
    let first = response
        .next_received()
        .await
        .assured("the stream opens under pressure")
        .assured("the first frame arrives");
    assert!(
        timeout(Duration::from_millis(50), response.next_received())
            .await
            .is_err(),
        "the next read waits for the previous frame to leave the window"
    );
    let mut read = first.as_ref().to_vec();
    drop(first);
    let reading = async {
        while let Some(chunk) = response
            .next_received()
            .await
            .assured("the stream hands out its chunks")
        {
            nervix_primitives::task::consume_budget().await;
            read.extend_from_slice(chunk.as_ref());
        }
    };
    if timeout(Duration::from_secs(60), reading).await.is_err() {
        panic!(
            "the reader stopped after {} of {length} bytes while Transfer was full",
            read.len()
        );
    }
    assert_eq!(read, sent, "the chunks carry every byte once, in order");
    drop(everything);
    drop(response);
    assert_eq!(reader.reserved(DataKind::Transfer), 0);
    let mut second = transport_a
        .request_stream(&node_b, HandedOutStream)
        .await
        .assured("another response opens");
    let chunk = second
        .next_received()
        .await
        .assured("the first frame arrives")
        .assured("one frame is held by the reader");
    drop(second);
    assert_eq!(
        reader.reserved(DataKind::Transfer),
        window,
        "dropping the stream keeps the window charged while the reader owns a frame"
    );
    drop(chunk);
    assert_eq!(reader.reserved(DataKind::Transfer), 0);
    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

/// A replica fetching a guest save, or a node fetching a resource archive, reads a bulk response
/// that a loaded node otherwise moves one receive window per round trip. The sender therefore
/// has to be able to put a whole bulk receive window on the wire while the reader has taken
/// nothing yet.
#[nervix_primitives::test]
async fn a_bulk_response_puts_a_whole_bulk_receive_window_in_flight_before_its_reader_reads() {
    use nervix_execution::{DataExtra, DataKind};

    let window = PeerReceiveSettings::default()
        .bulk_window_bytes
        .value()
        .as_u64();
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        executor_a,
        executor_b,
        ..
    } = connected_transports().await;
    let chunk_bytes = executor_b.limits().bulk_chunk_bytes.as_u64();
    let length = window
        .checked_mul(2)
        .assured("two fixture windows fit in u64");
    let taken = StdArc::new(AtomicU64::new(0));
    let window_taken = StdArc::new(Notify::new());
    transport_b
        .register_stream_handler::<WindowedBulkStream, _, _>({
            let taken = StdArc::clone(&taken);
            let window_taken = StdArc::clone(&window_taken);
            move |_context, _request| {
                let executor = executor_b.clone();
                let taken = StdArc::clone(&taken);
                let window_taken = StdArc::clone(&window_taken);
                async move {
                    // Each chunk is produced only when the transport asks for the next one, which
                    // it does once the previous chunk fitted the reader's window.
                    let chunks = futures_util::stream::unfold(0_u64, move |offset| {
                        let executor = executor.clone();
                        let taken = StdArc::clone(&taken);
                        let window_taken = StdArc::clone(&window_taken);
                        async move {
                            let remaining = length.checked_sub(offset)?;
                            if remaining == 0 {
                                return None;
                            }
                            let size = chunk_bytes.min(remaining);
                            let bytes = usize::try_from(size).assured("a bulk chunk fits usize");
                            let chunk = executor
                                .charge_owned(MemoryClass::Commands, vec![7_u8; bytes])
                                .await
                                .map_err(StreamHandlerError::with_cause);
                            let previous = taken.fetch_add(size, Ordering::AcqRel);
                            let now = previous
                                .checked_add(size)
                                .assured("the fixture response length fits in u64");
                            if previous < window && now >= window {
                                window_taken.notify_one();
                            }
                            let next = offset
                                .checked_add(size)
                                .assured("the fixture response length fits in u64");
                            Some((chunk, next))
                        }
                    });
                    Ok(StreamingResponse::new(length, chunks))
                }
            }
        })
        .assured("the windowed bulk stream handler registers once");
    timeout(Duration::from_secs(5), async {
        while !transport_a.is_connected_to(&node_b) {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .assured("the connected test transports become ready");

    let data = executor_a
        .reserve(DataKind::Source, executor_a.data_limits().data.as_u64())
        .await
        .assured("the receiver can hold Data full before it opens the bulk stream");
    assert_eq!(executor_a.data_memory().extra_used(DataExtra::Transfer), 0);
    let mut body = transport_a
        .request_stream(&node_b, WindowedBulkStream)
        .await
        .assured("the bulk stream opens");
    // The reader takes nothing until the sender has taken one whole window from its producer.
    // A sender held to a smaller window stops short of it and the stream resets after its
    // progress deadline, so the notification never comes.
    if timeout(Duration::from_secs(60), window_taken.notified())
        .await
        .is_err()
    {
        panic!(
            "the sender stopped after {} bytes, short of one {window}-byte bulk receive window",
            taken.load(Ordering::Acquire)
        );
    }
    assert!(
        executor_a.data_memory().extra_used(DataExtra::Transfer) >= window,
        "the open stream backs its full window above Data"
    );
    let first = body
        .next_chunk()
        .await
        .assured("the stream is open")
        .assured("the first frame arrived");
    let mut received = u64::try_from(first.len()).assured("a chunk length fits u64");
    assert!(
        timeout(Duration::from_millis(50), body.next_chunk())
            .await
            .is_err(),
        "the next frame waits for the first frame's room"
    );
    drop(first);
    while let Some(chunk) = body
        .next_chunk()
        .await
        .assured("the reader receives the whole response")
    {
        nervix_primitives::task::consume_budget().await;
        let size = u64::try_from(chunk.len()).assured("a chunk length fits u64");
        received = received
            .checked_add(size)
            .assured("the fixture response length fits in u64");
    }
    assert_eq!(received, length);
    drop(body);
    assert_eq!(
        executor_a.data_memory().extra_used(DataExtra::Transfer),
        0,
        "the ended stream returned its window"
    );
    drop(data);

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

#[derive(Debug, Archive, Serialize, Deserialize)]
struct UnbackedBulkStream;

impl InterconnectStreamRequest for UnbackedBulkStream {
    const NAME: &'static str = "test_unbacked_bulk_stream";
}

/// A node whose windows are all held sends no further bulk request: the request waits for a
/// returned window, until a deadline its caller names, and opens as soon as one is returned.
#[nervix_primitives::test]
async fn a_bulk_stream_sends_nothing_until_its_receive_window_is_backed() {
    use nervix_execution::{DataExtra, DataKind};

    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        executor_b,
        ..
    } = connected_transports().await;
    let answered = StdArc::new(AtomicU64::new(0));
    transport_b
        .register_stream_handler::<UnbackedBulkStream, _, _>({
            let answered = StdArc::clone(&answered);
            move |_context, _request| {
                let executor = executor_b.clone();
                let answered = StdArc::clone(&answered);
                async move {
                    answered.fetch_add(1, Ordering::AcqRel);
                    let chunk = executor
                        .charge_owned(MemoryClass::Commands, b"window".to_vec())
                        .await
                        .map_err(StreamHandlerError::with_cause)?;
                    Ok(StreamingResponse::new(
                        6,
                        futures_util::stream::iter([Ok(chunk)]),
                    ))
                }
            }
        })
        .assured("the unbacked bulk stream handler registers once");
    timeout(Duration::from_secs(5), async {
        while !transport_a.is_connected_to(&node_b) {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .assured("the connected test transports become ready");

    // A first stream binds the bulk connection, so the request below finds a free stream at once
    // and waits for nothing but its receive window.
    read_unbacked_stream(&transport_a, &node_b).await;
    assert_eq!(answered.load(Ordering::Acquire), 1);
    assert_eq!(transport_a.inner.executor().data_memory().total_bytes, 0);

    let executor_a = transport_a.inner.executor().clone();
    let limits = executor_a.data_limits();
    let data = executor_a
        .try_reserve(DataKind::Source, limits.data.as_u64())
        .assured("the ended stream returned all the memory it took");
    let transfer = executor_a
        .try_reserve(DataKind::Transfer, limits.transfer_extra.as_u64())
        .assured("the test can hold all room for transfers above Data");
    let caller_deadline = crate::ExchangeDeadline::Caller(
        Instant::now()
            .checked_add(Duration::from_millis(200))
            .assured("a short caller deadline fits the monotonic clock"),
    );
    let error = match transport_a
        .request_stream_waiting_until(&node_b, caller_deadline, || UnbackedBulkStream)
        .await
    {
        Ok(_) => panic!("a bulk stream opened without a receive window"),
        Err(error) => error,
    };
    assert!(
        matches!(
            error.current_context(),
            RequestError::DeadlinePassed {
                deadline: crate::ExchangeDeadlineKind::Caller,
                ..
            }
        ),
        "the request waited for a window until its caller's deadline: {error:?}"
    );
    assert_eq!(
        answered.load(Ordering::Acquire),
        1,
        "nothing reached the peer without a backed window"
    );
    assert_eq!(executor_a.data_memory().waiting_of(DataKind::Transfer), 0);

    drop(transfer);
    read_unbacked_stream(&transport_a, &node_b).await;
    assert_eq!(answered.load(Ordering::Acquire), 2);
    assert_eq!(executor_a.data_memory().extra_used(DataExtra::Transfer), 0);
    drop(data);

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

/// Open one `UnbackedBulkStream` and read its chunk; dropping the stream returns its window.
async fn read_unbacked_stream(transport: &Transport, node: &ClusterNodeName) {
    let mut body = transport
        .request_stream(node, UnbackedBulkStream)
        .await
        .assured("a backed bulk stream opens");
    let chunk = body
        .next_chunk()
        .await
        .assured("the backed stream is readable")
        .assured("the backed stream carries its chunk");
    assert_eq!(chunk.as_ref(), b"window");
}
