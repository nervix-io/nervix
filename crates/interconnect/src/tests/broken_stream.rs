//! One-way streams whose connection is lost, requested again over real connections.
//!
//! Layer: test harness.
//!
//! - **Owns.** The retry of a stream whose connection is lost while its request is sent, while its
//!   peer opens it, and after a part of it arrived, over a cable replaced before the loss or after
//!   it, and of a stream its peer turns away because it renewed its credentials.
//! - **Depends on.** Two bound production transports and the cable between them.
//! - **Must not know.** What a stream carries, or who keeps what had arrived of it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_primitives::task::JoinHandle;

use super::{cable::Cable, *};
use crate::observation::ConnectionDirection;

/// Two transports that live on while the cable between them is cut.
struct CabledTransports {
    ends: ConnectedTransports,
    cable: Cable,
}

impl CabledTransports {
    async fn new(options: TransportOptions) -> Self {
        let ends = bound_transports_with_options(options).await;
        let cable = Cable::to(ends.transport_b.local_addr()).await;
        ends.transport_a.register_outbound_target(
            ends.node_b.clone(),
            NodeEndpoint::new("localhost", cable.port),
        );
        Self { ends, cable }
    }

    /// Cuts the cable once another one reaches the peer, so every connection between the two
    /// transports is lost and a new one can be set up at once.
    async fn replace_cable(&mut self) {
        let mended = Cable::to(self.ends.transport_b.local_addr()).await;
        self.ends.transport_a.register_outbound_target(
            self.ends.node_b.clone(),
            NodeEndpoint::new("localhost", mended.port),
        );
        self.cable.cut.cancel();
        self.cable = mended;
    }

    /// Answers every resource stream with a half and the rest, and returns the count of the requests
    /// that arrived. The first answer stays half sent.
    fn answer_in_halves(&self) -> StdArc<AtomicUsize> {
        let answers = Executor::default();
        let requests = StdArc::new(AtomicUsize::new(0));
        self.ends
            .transport_b
            .register_stream_handler::<ResourceStreamRequest, _, _>({
                let requests = StdArc::clone(&requests);
                move |_context, _request| {
                    let answers = answers.clone();
                    let is_first = requests.fetch_add(1, Ordering::SeqCst) == 0;
                    async move {
                        let head = answers
                            .charge_owned(MemoryClass::Bulk, b"half".to_vec())
                            .await
                            .map_err(StreamHandlerError::with_cause)?;
                        let tail = answers
                            .charge_owned(MemoryClass::Bulk, b"rest".to_vec())
                            .await
                            .map_err(StreamHandlerError::with_cause)?;
                        let rest = futures_util::stream::once(async move {
                            // The first answer stays half sent until the cable is cut.
                            if is_first {
                                std::future::pending::<()>().await;
                            }
                            Ok(tail)
                        });
                        Ok(StreamingResponse::new(
                            8,
                            futures_util::StreamExt::chain(
                                futures_util::stream::iter([Ok(head)]),
                                rest,
                            ),
                        ))
                    }
                }
            })
            .expect("the resource stream handler registers");
        requests
    }

    /// Reads the whole stream `request` asks the peer for, as a caller that wants all of it does,
    /// and notifies `arrived` of every chunk.
    fn read_whole<M>(
        &self,
        request: impl Fn() -> M + Send + Sync + 'static,
        arrived: StdArc<Notify>,
    ) -> JoinHandle<Result<Vec<u8>, Report<RequestError>>>
    where
        M: InterconnectStreamRequest,
    {
        let transport = self.ends.transport_a.clone();
        let node = self.ends.node_b.clone();
        nervix_primitives::task::spawn(async move {
            let attempt = || async {
                let mut stream = transport.request_stream(&node, request()).await?;
                let mut read = Vec::new();
                while let Some(chunk) = stream.next_chunk().await? {
                    nervix_primitives::task::consume_budget().await;
                    read.extend_from_slice(&chunk);
                    arrived.notify_one();
                }
                Ok(read)
            };
            transport
                .retry_stream::<M>(&node)
                .until_answered(attempt)
                .await
        })
    }

    async fn shutdown(self) {
        self.ends
            .transport_a
            .shutdown(crate::test_teardown_ceiling())
            .await;
        self.ends
            .transport_b
            .shutdown(crate::test_teardown_ceiling())
            .await;
    }
}

/// The whole stream `reader` reads, within the bound of a test whose connections were mended.
async fn whole(reader: JoinHandle<Result<Vec<u8>, Report<RequestError>>>) -> Vec<u8> {
    timeout(Duration::from_secs(30), reader)
        .await
        .expect("the retries end within the test's bound")
        .expect("the reading task joins")
        .expect("a stream its lost connection cut is requested again")
}

/// A stream whose connection is lost midway is requested again once another connection reaches its
/// peer, as [`Transport::retry_stream`] promises, and what had arrived of it is not kept.
#[nervix_primitives::test]
async fn a_stream_a_lost_connection_cuts_midway_is_requested_again() {
    let mut cabled = CabledTransports::new(TransportOptions::default()).await;
    let requests = cabled.answer_in_halves();

    let half_read = StdArc::new(Notify::new());
    let reader = cabled.read_whole(|| ResourceStreamRequest, StdArc::clone(&half_read));
    timeout(Duration::from_secs(10), half_read.notified())
        .await
        .expect("the first half arrives");
    cabled.replace_cable().await;

    assert_eq!(whole(reader).await, b"halfrest");
    assert_eq!(requests.load(Ordering::SeqCst), 2);
    cabled.shutdown().await;
}

/// A stream whose connection is lost waits while nothing reaches its peer, and is requested again
/// once the peer is reached at another address. Only the waiting retry asks for a bulk connection
/// there: the transport opens one for a request, and none is under way.
#[nervix_primitives::test]
async fn a_stream_that_waits_for_a_connection_follows_its_peer_to_another_address() {
    let mut cabled = CabledTransports::new(TransportOptions::default()).await;
    let requests = cabled.answer_in_halves();

    let half_read = StdArc::new(Notify::new());
    let reader = cabled.read_whole(|| ResourceStreamRequest, StdArc::clone(&half_read));
    timeout(Duration::from_secs(10), half_read.notified())
        .await
        .expect("the first half arrives");
    let mut link = cabled.ends.transport_a.link(&cabled.ends.node_b);
    cabled.cable.cut.cancel();
    timeout(Duration::from_secs(10), async {
        while link.current().is_usable(PoolClass::Bulk) {
            nervix_primitives::task::consume_budget().await;
            assert!(link.changed().await, "the link stays published");
        }
    })
    .await
    .expect("the cut cable takes the bulk connection with it");
    // Longer than the pause before a redial, so the retry waits for a connection by then.
    nervix_primitives::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !reader.is_finished(),
        "a stream waits for a connection to its peer"
    );
    cabled.replace_cable().await;

    assert_eq!(whole(reader).await, b"halfrest");
    assert_eq!(requests.load(Ordering::SeqCst), 2);
    cabled.shutdown().await;
}

/// A stream whose connection is lost while its peer still opens it is requested again too: its
/// requester never learns whether the peer began to answer.
#[nervix_primitives::test]
async fn a_stream_whose_connection_is_lost_while_its_peer_opens_it_is_requested_again() {
    let mut cabled = CabledTransports::new(TransportOptions::default()).await;
    let answers = Executor::default();
    let requests = StdArc::new(AtomicUsize::new(0));
    let opening = StdArc::new(Notify::new());
    cabled
        .ends
        .transport_b
        .register_stream_handler::<ResourceStreamRequest, _, _>({
            let requests = StdArc::clone(&requests);
            let opening = StdArc::clone(&opening);
            move |_context, _request| {
                let answers = answers.clone();
                let opening = StdArc::clone(&opening);
                let is_first = requests.fetch_add(1, Ordering::SeqCst) == 0;
                async move {
                    if is_first {
                        opening.notify_one();
                        std::future::pending::<()>().await;
                    }
                    let whole = answers
                        .charge_owned(MemoryClass::Bulk, b"whole".to_vec())
                        .await
                        .map_err(StreamHandlerError::with_cause)?;
                    Ok(StreamingResponse::new(
                        5,
                        futures_util::stream::iter([Ok(whole)]),
                    ))
                }
            }
        })
        .expect("the resource stream handler registers");

    let reader = cabled.read_whole(|| ResourceStreamRequest, StdArc::new(Notify::new()));
    timeout(Duration::from_secs(10), opening.notified())
        .await
        .expect("the peer starts to open the stream");
    cabled.replace_cable().await;

    assert_eq!(whole(reader).await, b"whole");
    assert_eq!(requests.load(Ordering::SeqCst), 2);
    cabled.shutdown().await;
}

/// A stream request that can be larger than the window its peer grants a stream.
#[derive(Debug, Archive, Serialize, Deserialize)]
struct PaddedStreamRequest {
    padding: Vec<u8>,
}

impl InterconnectStreamRequest for PaddedStreamRequest {
    const NAME: &'static str = "test_padded_stream";
    const SUBQUOTA: RequestSubquota = RequestSubquota::Resource;
}

/// A stream whose connection is lost before all of its request was sent is requested again. The
/// sending direction only finds its stream closed, which does not tell the loss from a peer that
/// ended the stream.
#[nervix_primitives::test]
async fn a_stream_whose_connection_is_lost_while_its_request_is_sent_is_requested_again() {
    // A window far below one bulk chunk, the most a bulk request may carry.
    let window = 1024;
    let mut cabled = CabledTransports::new(TransportOptions {
        initial_stream_window_bytes: window,
        ..TransportOptions::default()
    })
    .await;
    cabled
        .ends
        .transport_b
        .register_stream_handler::<PaddedStreamRequest, _, _>(|_context, _request| async {
            Ok(StreamingResponse::new(0, futures_util::stream::empty()))
        })
        .expect("the padded stream handler registers");
    let opened = cabled
        .ends
        .transport_a
        .request_stream(
            &cabled.ends.node_b,
            PaddedStreamRequest {
                padding: Vec::new(),
            },
        )
        .await
        .expect("a small request crosses the cable");
    drop(opened);

    // A peer without room for a request reads none of it, so a large one waits for its window.
    let capacity = cabled
        .ends
        .executor_b
        .memory(MemoryClass::Bulk)
        .capacity_bytes;
    let held = cabled
        .ends
        .executor_b
        .reserve(MemoryClass::Bulk, capacity)
        .await
        .expect("the fixture holds the whole class");
    let padding = usize::try_from(window)
        .expect("the window fits every supported pointer width")
        .checked_mul(4)
        .expect("four windows fit every supported pointer width");
    let reader = cabled.read_whole(
        move || PaddedStreamRequest {
            padding: vec![3; padding],
        },
        StdArc::new(Notify::new()),
    );
    nervix_primitives::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !reader.is_finished(),
        "a request larger than its window waits for a peer that reads nothing"
    );
    cabled.replace_cable().await;
    drop(held);

    assert_eq!(whole(reader).await, b"");
    cabled.shutdown().await;
}

/// A peer that renewed its credentials takes no new stream on the connections from before, and
/// finishes the streams they carry. A stream it turns away is requested again over the next
/// connection, beside the unfinished one.
#[nervix_primitives::test]
async fn a_stream_turned_away_by_a_peer_with_new_credentials_is_requested_again() {
    let mut cabled = CabledTransports::new(TransportOptions::default()).await;
    let _requests = cabled.answer_in_halves();
    let half_read = StdArc::new(Notify::new());
    let unfinished = cabled.read_whole(|| ResourceStreamRequest, StdArc::clone(&half_read));
    timeout(Duration::from_secs(10), half_read.notified())
        .await
        .expect("the first half arrives");

    cabled
        .ends
        .transport_b
        .replace_tls(cabled.ends.reissued_tls_b())
        .await
        .expect("the peer's own identity is reissued");

    // The peer's notice crosses the requests sent here, so the first of them may still travel on
    // the connection that carries the unfinished stream. They go on until the peer serves this node
    // on two connections. The second one is dialled only once a stream was turned away.
    timeout(Duration::from_secs(30), async {
        loop {
            nervix_primitives::task::consume_budget().await;
            let reader = cabled.read_whole(|| ResourceStreamRequest, StdArc::new(Notify::new()));
            assert_eq!(whole(reader).await, b"halfrest");
            let connections = cabled.ends.transport_b.snapshot().connections;
            if connections[ConnectionDirection::Inbound.index()][PoolClass::Bulk.index()] == 2 {
                break;
            }
        }
    })
    .await
    .expect("the peer turns a stream away once its notice arrived");
    assert!(
        !unfinished.is_finished(),
        "the first connection still carries the stream it took"
    );

    cabled.replace_cable().await;
    assert_eq!(whole(unfinished).await, b"halfrest");
    cabled.shutdown().await;
}
