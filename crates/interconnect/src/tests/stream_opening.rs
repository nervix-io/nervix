//! Typed stream-opening refusal checks.
//!
//! Layer: test harness.
//! Owns: logical-operation outcomes across the authenticated stream-opening boundary.
//! Depends on: public transports, their bounded fixtures and typed outcomes.
//! Must not know: runtime graphs or snapshot contents.

use super::*;

/// A stream opening lasts no longer than its target: one that waits for a connection to a member
/// ends once that member leaves, whatever kind of stream it asks for.
#[nervix_primitives::test]
async fn a_stream_opening_ends_when_its_target_leaves_before_a_stream_is_free() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_a,
        node_b,
        ..
    } = bound_transports_with_options(TransportOptions::default()).await;
    let mut opening = Box::pin(transport_a.request_stream(&node_b, ResourceStreamRequest));
    assert!(
        opening.as_mut().now_or_never().is_none(),
        "the opening waits for a connection to its target"
    );

    transport_a.replace_live_nodes(&BTreeSet::from([node_a]));
    let opened = timeout(Duration::from_secs(5), opening)
        .await
        .assured("the departure of its target ends the opening");
    let Err(error) = opened else {
        panic!("a member that left opens no stream");
    };
    assert!(
        matches!(
            error.current_context(),
            RequestError::TargetLeft { node, .. } if node == &node_b
        ),
        "the opening names the member that left: {error:#}"
    );

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

/// The wait for a stream ends at the deadline its caller names for it, before the request is
/// built, so nothing of the request has reached its target.
#[nervix_primitives::test]
async fn a_request_whose_wait_for_a_stream_ends_is_never_built() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        ..
    } = bound_transports_with_options(TransportOptions::default()).await;
    let leased_by = crate::ExchangeDeadline::Caller(
        Instant::now()
            .checked_add(Duration::from_millis(200))
            .assured("a short caller deadline fits the monotonic clock"),
    );
    let mut built = false;
    let opening = transport_a.request_stream_leased_by(&node_b, leased_by, || {
        built = true;
        ResourceStreamRequest
    });
    let opened = timeout(Duration::from_secs(5), opening)
        .await
        .assured("the caller's deadline ends the wait for a stream");
    let Err(error) = opened else {
        panic!("no stream opens without a connection");
    };
    assert!(
        matches!(
            error.current_context(),
            RequestError::DeadlinePassed {
                node,
                deadline: crate::ExchangeDeadlineKind::Caller,
                ..
            } if node == &node_b
        ),
        "the refusal names the deadline that ended the wait: {error:#}"
    );
    assert!(!built, "a request that has no stream is not built");
    let link = transport_a.link(&node_b).current();
    assert!(
        !link.is_usable(PoolClass::Bulk),
        "the link tells a caller that no connection could have carried the request"
    );

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

/// The deadline of the wait for a stream does not end the opening of a request that was sent: its
/// target may still answer, however late, for as long as it lives.
#[nervix_primitives::test]
async fn a_sent_request_outlasts_the_deadline_of_its_wait_for_a_stream() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        executor_b,
        ..
    } = connected_transports().await;
    let mut link = transport_a.link(&node_b);
    let connected = timeout(Duration::from_secs(5), link.usable(PoolClass::Bulk))
        .await
        .assured("the connected test transports establish a bulk connection");
    assert!(connected, "the transport publishes its link while it runs");

    let leased_by = Instant::now()
        .checked_add(Duration::from_secs(1))
        .assured("a short caller deadline fits the monotonic clock");
    transport_b
        .register_stream_handler::<ResourceStreamRequest, _, _>(move |_context, _request| {
            let executor = executor_b.clone();
            async move {
                nervix_primitives::time::sleep_until(leased_by).await;
                let chunk = executor
                    .charge_owned(MemoryClass::Bulk, b"late".to_vec())
                    .await
                    .map_err(StreamHandlerError::with_cause)?;
                Ok(StreamingResponse::new(
                    4,
                    futures_util::stream::iter([Ok(chunk)]),
                ))
            }
        })
        .assured("the late handler registers once");
    let opening = transport_a.request_stream_leased_by(
        &node_b,
        crate::ExchangeDeadline::Caller(leased_by),
        || ResourceStreamRequest,
    );
    let mut stream = timeout(Duration::from_secs(10), opening)
        .await
        .assured("the target answers once the deadline has passed")
        .assured("a stream that was free opens, however late its target answers");
    assert!(
        Instant::now() >= leased_by,
        "the target answered only after the deadline"
    );
    let chunk = stream
        .next_chunk()
        .await
        .assured("the late stream is readable")
        .assured("the late stream carries its chunk");
    assert_eq!(chunk.as_ref(), b"late");
    drop(stream);

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

#[nervix_primitives::test]
async fn not_ready_stream_opening_keeps_the_remote_operation_outcome() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        ..
    } = connected_transports().await;
    transport_b
        .register_stream_handler::<ResourceStreamRequest, _, _>(|_context, _request| async {
            Err::<StreamingResponse, _>(StreamHandlerError::with_cause(Report::new(
                RemoteOperationFailure::not_ready(RemoteOperationSubject::domain(
                    &"stream_state".parse().expect("the domain name is valid"),
                )),
            )))
        })
        .expect("resource stream handler should register");
    timeout(Duration::from_secs(5), async {
        while !transport_a.is_connected_to(&node_b) {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .expect("the target should become ready");

    let Err(error) = transport_a
        .request_stream(&node_b, ResourceStreamRequest)
        .await
    else {
        panic!("an unready operation must refuse before returning a stream");
    };
    assert!(matches!(
        error.downcast_ref::<TransportError>(),
        Some(TransportError::RemoteRejected { status: 425, .. })
    ));
    assert_eq!(
        error.downcast_ref::<RemoteOperationFailureKind>(),
        Some(&RemoteOperationFailureKind::NotReady),
    );

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

#[nervix_primitives::test]
async fn stream_opening_distinguishes_every_operation_refusal_from_transport_failure() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        ..
    } = connected_transports().await;
    let subject = RemoteOperationSubject::domain(&"stream_state".parse().expect("valid domain"));
    let (selected, current) = watch::channel(RemoteOperationFailure::rejected(subject.clone()));
    transport_b
        .register_stream_handler::<ResourceStreamRequest, _, _>(move |_context, _request| {
            let failure = current.borrow().clone();
            async move {
                Err::<StreamingResponse, _>(StreamHandlerError::with_cause(Report::new(failure)))
            }
        })
        .expect("the operation-refusal handler registers");
    timeout(Duration::from_secs(5), async {
        while !transport_a.is_connected_to(&node_b) {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .expect("the authenticated target becomes ready");
    for failure in [
        RemoteOperationFailure::rejected(subject.clone()),
        RemoteOperationFailure::unavailable(subject.clone()),
        RemoteOperationFailure::failed(subject, "the snapshot reader failed"),
    ] {
        let kind = RemoteOperationFailureKind::from(&failure);
        let status = match kind {
            RemoteOperationFailureKind::Rejected => 409,
            RemoteOperationFailureKind::Unavailable => 404,
            RemoteOperationFailureKind::Failed => 500,
            RemoteOperationFailureKind::NotReady => unreachable!("separately covered"),
        };
        selected.send_replace(failure);
        let Err(error) = transport_a
            .request_stream(&node_b, ResourceStreamRequest)
            .await
        else {
            panic!("a refused operation cannot return a stream");
        };
        assert_eq!(
            error.downcast_ref::<RemoteOperationFailureKind>(),
            Some(&kind)
        );
        let Some(TransportError::RemoteRejected {
            status: actual,
            message,
        }) = error.downcast_ref::<TransportError>()
        else {
            panic!("the refusal retains its transport context: {error:#}");
        };
        assert_eq!(*actual, status);
        if kind == RemoteOperationFailureKind::Failed {
            assert!(message.contains("the snapshot reader failed"));
        }
    }
    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}
