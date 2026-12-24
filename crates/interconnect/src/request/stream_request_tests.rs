//! What a stream request does before its handler runs, and how its refusal reads.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests that a refused precondition keeps its mark and its transport's cause, and
//!   that a request its class has no room to decode waits for that room, no longer than its sender
//!   allows.
//! - **Depends on.** The production request errors, the typed stream handler and the executor.
//! - **Must not know.** What a stream carries or how a connection leases it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::OptionExt as _;

use super::*;

#[test]
fn stream_precondition_refusals_are_marked_and_retain_their_transport_cause() {
    let node = ClusterNodeName::parse("owner").assured("the fixture node name is valid");
    let refused = Report::new(TransportError::RemoteRejected {
        status: http::StatusCode::PRECONDITION_FAILED.as_u16(),
        message: "the producer's precondition changed".to_owned(),
    });
    let refused = StreamPreconditionRefusal::attach(refused);
    let error = RequestError::stream_with_cause(refused, node.clone(), "fetch_state_snapshot");
    assert!(error.current_context().is_stream_precondition_change());
    assert!(error.contains::<TransportError>());
    assert!(!error.current_context().is_capacity_exhaustion());

    for status in [
        http::StatusCode::BAD_REQUEST,
        http::StatusCode::SERVICE_UNAVAILABLE,
    ] {
        let refused = Report::new(TransportError::RemoteRejected {
            status: status.as_u16(),
            message: "the producer's precondition changed".to_owned(),
        });
        let refused = StreamPreconditionRefusal::attach(refused);
        let error = RequestError::stream_with_cause(refused, node.clone(), "fetch_state_snapshot");
        assert!(matches!(
            error.current_context(),
            RequestError::Stream { .. }
        ));
        assert!(!error.current_context().is_stream_precondition_change());
    }
}

#[derive(Debug, Archive, Serialize, Deserialize)]
struct BulkDecodeRequest {
    payload: Vec<u8>,
}

impl InterconnectStreamRequest for BulkDecodeRequest {
    const NAME: &'static str = "test_bulk_decode";
    const CLASS: PoolClass = PoolClass::Bulk;
    const SUBQUOTA: RequestSubquota = RequestSubquota::Snapshot;
}

/// A stream request whose class has no room to decode it now waits for room instead of being
/// refused, reaches its handler once room frees, and has given its own charge back by then.
#[nervix_primitives::test]
async fn a_stream_request_a_full_class_cannot_decode_now_waits_and_reaches_its_handler() {
    use futures_util::FutureExt as _;
    use nervix_primitives::sync::atomic::{AtomicBool, AtomicU64, Ordering};

    let executor = Executor::default();
    let payload = rkyv::to_bytes::<RkyvError>(&BulkDecodeRequest {
        payload: vec![7; 1024],
    })
    .assured("the current request serializes")
    .to_vec();
    let held = executor
        .try_reserve(
            nervix_execution::MemoryClass::Bulk,
            executor
                .memory(nervix_execution::MemoryClass::Bulk)
                .capacity_bytes,
        )
        .assured("the fixture occupies the untouched bulk class");
    let reached = Arc::new(AtomicBool::new(false));
    let reserved_in_handler = Arc::new(AtomicU64::new(u64::MAX));
    let handler = TypedStreamHandler::<BulkDecodeRequest, _> {
        handler: Arc::new({
            let reached = Arc::clone(&reached);
            let reserved_in_handler = Arc::clone(&reserved_in_handler);
            let executor = executor.clone();
            move |_context, _request| {
                reached.store(true, Ordering::Release);
                reserved_in_handler.store(
                    executor
                        .memory(nervix_execution::MemoryClass::Bulk)
                        .reserved_bytes,
                    Ordering::Release,
                );
                async {
                    Err(Report::new(StreamHandlerError::new(
                        "the test's handler ran",
                    )))
                }
            }
        }),
        request: PhantomData,
    };
    let node = ClusterNodeName::parse("node-b").assured("the fixture node name is valid");
    let mut handling = Box::pin(handler.handle(
        executor.clone(),
        RequestContext {
            peer_node_id: node,
            peer_advertised_host: "node-b".to_owned(),
            peer_process_epoch: 1,
            wait: None,
        },
        payload,
    ));
    assert!(
        handling.as_mut().now_or_never().is_none(),
        "a full class holds the request's decoding back instead of refusing it"
    );
    assert!(!reached.load(Ordering::Acquire));
    drop(held);
    let outcome = nervix_primitives::time::timeout(Duration::from_secs(30), handling)
        .await
        .assured("the request is decoded once its class has room");
    assert!(
        outcome.is_err(),
        "the test's handler answers with its own error"
    );
    assert!(
        reached.load(Ordering::Acquire),
        "the request reaches its handler once its class has room"
    );
    assert_eq!(
        reserved_in_handler.load(Ordering::Acquire),
        0,
        "the request's charge is given back before its handler runs"
    );
    assert_eq!(
        executor
            .memory(nervix_execution::MemoryClass::Bulk)
            .reserved_bytes,
        0
    );
}

/// A request whose sender names how long it may wait gives up the wait for its decoding's memory
/// then, and never reaches its handler.
#[nervix_primitives::test]
async fn a_stream_request_waits_for_its_decoding_no_longer_than_its_sender_allows() {
    let executor = Executor::default();
    let payload = rkyv::to_bytes::<RkyvError>(&BulkDecodeRequest {
        payload: vec![7; 1024],
    })
    .assured("the current request serializes")
    .to_vec();
    let class = nervix_execution::MemoryClass::Bulk;
    let _held = executor
        .try_reserve(class, executor.memory(class).capacity_bytes)
        .assured("the fixture occupies the untouched bulk class");
    let handler = TypedStreamHandler::<BulkDecodeRequest, _> {
        handler: Arc::new(|_context, _request| async {
            Err(Report::new(StreamHandlerError::new(
                "the test's handler ran",
            )))
        }),
        request: PhantomData,
    };
    let node = ClusterNodeName::parse("node-b").assured("the fixture node name is valid");
    let wait = StreamRequestWait::beginning(std::time::Duration::from_millis(50))
        .assured("a short time to wait fits the monotonic clock");
    let handling = handler.handle(
        executor.clone(),
        RequestContext {
            peer_node_id: node,
            peer_advertised_host: "node-b".to_owned(),
            peer_process_epoch: 1,
            wait: Some(wait),
        },
        payload,
    );
    let outcome = nervix_primitives::time::timeout(std::time::Duration::from_secs(30), handling)
        .await
        .assured("the request's time to wait ends the wait for memory");
    assert!(
        matches!(outcome, Err(StreamOpeningFailure::WaitOver)),
        "the request gives up because its time is over"
    );
}
