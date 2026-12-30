//! Typed stream-opening refusal checks.
//!
//! Layer: test harness.
//! Owns: logical-operation outcomes across the authenticated stream-opening boundary, and when a
//! request that names how long it waits comes back from each place it can wait in.
//! Depends on: public transports, their bounded fixtures and typed outcomes.
//! Must not know: runtime graphs or snapshot contents.

use nervix_execution::Reservation;
use nervix_primitives::sync::blocking::Mutex;

use super::*;
use crate::{ExchangeDeadline, ExchangeDeadlineKind, StreamRequestWait};

/// How long a test waits for what ends at once, or at a deadline the test itself names.
const PATIENCE: Duration = Duration::from_secs(30);

/// The deadline of a caller that lets its request wait as long as `time` from now.
fn waits_for(time: Duration) -> ExchangeDeadline {
    let until = Instant::now()
        .checked_add(time)
        .assured("a short caller deadline fits the monotonic clock");
    ExchangeDeadline::Caller(until)
}

/// Takes all the bulk memory `executor` has free but `room` bytes.
fn hold_bulk_memory_but(executor: &Executor, room: u64) -> Reservation {
    let free = executor.memory(MemoryClass::Commands).available_bytes();
    let held = free
        .checked_sub(room)
        .assured("the class has more room than the test leaves");
    executor
        .try_reserve(MemoryClass::Commands, held)
        .assured("the class has the room it reported")
}

/// Returns once a charge waits for bulk memory of `executor`, of which a test has left a few bytes
/// free: a charge that waits takes each of them.
async fn until_a_charge_waits(executor: &Executor) {
    while executor.memory(MemoryClass::Commands).available_bytes() > 0 {
        nervix_primitives::task::consume_budget().await;
        nervix_primitives::task::yield_now().await;
    }
}

/// Two transports of which the first has a usable bulk connection to the second.
async fn linked_transports() -> ConnectedTransports {
    let transports = connected_transports().await;
    let mut link = transports.transport_a.link(&transports.node_b);
    let connected = timeout(PATIENCE, link.usable(PoolClass::Bulk))
        .await
        .assured("the connected test transports establish a bulk connection");
    assert!(connected, "the transport publishes its link while it runs");
    transports
}

/// Has the second of `transports` answer every resource stream with one chunk, and counts how often
/// it does.
fn answer_resource_streams(transports: &ConnectedTransports) -> StdArc<AtomicUsize> {
    let answered = StdArc::new(AtomicUsize::new(0));
    let executor = transports.executor_b.clone();
    transports
        .transport_b
        .register_stream_handler::<ResourceStreamRequest, _, _>({
            let answered = StdArc::clone(&answered);
            move |_context, _request| {
                let executor = executor.clone();
                let answered = StdArc::clone(&answered);
                async move {
                    answered.fetch_add(1, Ordering::AcqRel);
                    let chunk = executor
                        .charge_owned(MemoryClass::Commands, b"resource".to_vec())
                        .await
                        .map_err(StreamHandlerError::with_cause)?;
                    Ok(StreamingResponse::new(
                        8,
                        futures_util::stream::iter([Ok(chunk)]),
                    ))
                }
            }
        })
        .assured("the resource stream handler registers once");
    answered
}

/// Opens a resource stream from the first of `transports` to the second and reads its chunk, which
/// shows that no earlier request has left anything behind on either node.
async fn read_resource_stream(transports: &ConnectedTransports) {
    let reading = async {
        let mut stream = transports
            .transport_a
            .request_stream(&transports.node_b, ResourceStreamRequest)
            .await
            .assured("a stream opens between nodes that have room for it");
        let chunk = stream
            .next_chunk()
            .await
            .assured("the stream is readable")
            .assured("the stream carries its chunk");
        assert_eq!(chunk.as_ref(), b"resource");
    };
    timeout(PATIENCE, reading)
        .await
        .assured("a stream between nodes that have room for it is read at once");
}

/// Requires that `opened` ended because the time its caller gave the request was over.
fn assert_waited_in_vain(
    opened: Result<crate::IncomingByteStream, Report<RequestError>>,
    node_b: &ClusterNodeName,
) {
    let Err(error) = opened else {
        panic!("nothing answers a request that waits in vain");
    };
    assert!(
        matches!(
            error.current_context(),
            RequestError::DeadlinePassed {
                node,
                deadline: ExchangeDeadlineKind::Caller,
                ..
            } if node == node_b
        ),
        "the refusal names the deadline that ended the wait: {error:#}"
    );
}

fn assert_no_bulk_memory_is_held(transports: &ConnectedTransports) {
    for executor in [&transports.executor_a, &transports.executor_b] {
        let held = executor.memory(MemoryClass::Commands).reserved_bytes;
        assert_eq!(held, 0, "a request that waited in vain holds nothing");
    }
}

async fn shut_down(transports: ConnectedTransports) {
    let ConnectedTransports {
        transport_a,
        transport_b,
        ..
    } = transports;
    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

/// A target whose memory for requests is taken can neither read a request nor write an answer, and
/// by then the node that asked may have no memory to read one. The request comes back all the same
/// once the time its caller gave it is over.
#[nervix_primitives::test]
async fn a_request_its_target_has_no_memory_to_read_comes_back_in_time() {
    let transports = linked_transports().await;
    let answered = answer_resource_streams(&transports);

    let target_memory = hold_bulk_memory_but(&transports.executor_b, 1);
    let opened = timeout(PATIENCE, async {
        let mut opening = Box::pin(transports.transport_a.request_stream_waiting_until(
            &transports.node_b,
            waits_for(Duration::from_secs(1)),
            || ResourceStreamRequest,
        ));
        nervix_primitives::select! {
            opened = &mut opening => opened,
            () = until_a_charge_waits(&transports.executor_b) => {
                let _requester_memory = hold_bulk_memory_but(&transports.executor_a, 0);
                opening.await
            }
        }
    })
    .await
    .assured("a request whose time to wait is over comes back");
    assert_waited_in_vain(opened, &transports.node_b);
    assert_eq!(
        answered.load(Ordering::Acquire),
        0,
        "a request that was not read reaches no handler"
    );

    drop(target_memory);
    assert_no_bulk_memory_is_held(&transports);
    read_resource_stream(&transports).await;
    shut_down(transports).await;
}

/// A node without memory to write a request into gives the request up once its time to wait is
/// over. Nothing of it has reached the target.
#[nervix_primitives::test]
async fn a_request_its_own_node_has_no_memory_for_ends_in_time() {
    let transports = linked_transports().await;
    let answered = answer_resource_streams(&transports);

    let requester_memory = hold_bulk_memory_but(&transports.executor_a, 0);
    let opening = transports.transport_a.request_stream_waiting_until(
        &transports.node_b,
        waits_for(Duration::from_millis(200)),
        || ResourceStreamRequest,
    );
    let opened = timeout(PATIENCE, opening)
        .await
        .assured("a request whose time to wait is over comes back");
    assert_waited_in_vain(opened, &transports.node_b);
    assert_eq!(answered.load(Ordering::Acquire), 0);

    drop(requester_memory);
    assert_no_bulk_memory_is_held(&transports);
    read_resource_stream(&transports).await;
    assert_eq!(answered.load(Ordering::Acquire), 1);
    shut_down(transports).await;
}

/// A handler learns how long the sender of its request lets it wait. That time runs from when the
/// request arrives. A request that names none waits for as long as its sender lives.
#[nervix_primitives::test]
async fn a_handler_learns_how_long_its_request_may_wait() {
    const ALLOWED: Duration = Duration::from_secs(20);
    let transports = linked_transports().await;
    let learned = StdArc::new(Mutex::new(Vec::<Option<StreamRequestWait>>::new()));
    transports
        .transport_b
        .register_stream_handler::<ResourceStreamRequest, _, _>({
            let learned = StdArc::clone(&learned);
            move |context, _request| {
                learned.lock().push(context.wait());
                async { Ok(StreamingResponse::new(0, futures_util::stream::empty())) }
            }
        })
        .assured("the resource stream handler registers once");

    let asked_at = Instant::now();
    let deadline = waits_for(ALLOWED);
    let named =
        transports
            .transport_a
            .request_stream_waiting_until(&transports.node_b, deadline, || ResourceStreamRequest);
    let unnamed = transports
        .transport_a
        .request_stream(&transports.node_b, ResourceStreamRequest);
    timeout(PATIENCE, async {
        drop(named.await.assured("an empty stream opens at once"));
        drop(unnamed.await.assured("an empty stream opens at once"));
    })
    .await
    .assured("the target answers both requests at once");

    let learned = learned.lock().clone();
    let [Some(wait), None] = learned.as_slice() else {
        panic!("only the first request names a time: {learned:?}");
    };
    assert!(wait.arrived_at() >= asked_at);
    assert!(
        wait.ends_at() >= deadline.at(),
        "the way to the target takes nothing of the time"
    );
    assert!(
        wait.ends_at().duration_since(wait.arrived_at()) <= ALLOWED,
        "the target allows no more than what the sender does"
    );
    shut_down(transports).await;
}

/// A handler that has nothing to answer with once its request's time to wait is over says so. That
/// takes no memory, which neither node may have.
#[nervix_primitives::test]
async fn a_handler_without_an_answer_in_time_says_so_without_memory() {
    let transports = linked_transports().await;
    let waiting = StdArc::new(Notify::new());
    transports
        .transport_b
        .register_stream_handler::<ResourceStreamRequest, _, _>({
            let waiting = StdArc::clone(&waiting);
            move |context, _request| {
                let waiting = StdArc::clone(&waiting);
                async move {
                    let wait = context.wait().assured("the request names its time to wait");
                    waiting.notify_one();
                    nervix_primitives::time::sleep_until(wait.ends_at()).await;
                    Err::<StreamingResponse, _>(Report::new(StreamHandlerError::WaitOver))
                }
            }
        })
        .assured("the resource stream handler registers once");

    let opened = timeout(PATIENCE, async {
        let mut opening = Box::pin(transports.transport_a.request_stream_waiting_until(
            &transports.node_b,
            waits_for(Duration::from_secs(1)),
            || ResourceStreamRequest,
        ));
        nervix_primitives::select! {
            opened = &mut opening => opened,
            () = waiting.notified() => {
                let _target_memory = hold_bulk_memory_but(&transports.executor_b, 0);
                let _requester_memory = hold_bulk_memory_but(&transports.executor_a, 0);
                opening.await
            }
        }
    })
    .await
    .assured("a request whose time to wait is over comes back");
    assert_waited_in_vain(opened, &transports.node_b);
    assert_no_bulk_memory_is_held(&transports);
    shut_down(transports).await;
}

/// A refusal tells what its target decided. It stands when the node that asked has no memory for
/// the text that came with it.
#[nervix_primitives::test]
async fn a_refusal_stands_without_memory_for_its_text() {
    let transports = linked_transports().await;
    let asked = StdArc::new(Notify::new());
    let answers = StdArc::new(Notify::new());
    transports
        .transport_b
        .register_stream_handler::<ResourceStreamRequest, _, _>({
            let asked = StdArc::clone(&asked);
            let answers = StdArc::clone(&answers);
            move |_context, _request| {
                let asked = StdArc::clone(&asked);
                let answers = StdArc::clone(&answers);
                async move {
                    asked.notify_one();
                    answers.notified().await;
                    let subject = RemoteOperationSubject::domain(
                        &"stream_state".parse().assured("the domain name is valid"),
                    );
                    let refusal = RemoteOperationFailure::not_ready(subject);
                    Err::<StreamingResponse, _>(StreamHandlerError::with_cause(Report::new(
                        refusal,
                    )))
                }
            }
        })
        .assured("the resource stream handler registers once");

    let opened = timeout(PATIENCE, async {
        let mut opening = Box::pin(transports.transport_a.request_stream_waiting_until(
            &transports.node_b,
            waits_for(Duration::from_secs(1)),
            || ResourceStreamRequest,
        ));
        nervix_primitives::select! {
            opened = &mut opening => opened,
            () = asked.notified() => {
                let _requester_memory = hold_bulk_memory_but(&transports.executor_a, 0);
                answers.notify_one();
                opening.await
            }
        }
    })
    .await
    .assured("a refusal waits for its text no longer than its request may wait");
    let Err(error) = opened else {
        panic!("a refused request opens no stream");
    };
    assert!(
        matches!(
            error.downcast_ref::<TransportError>(),
            Some(TransportError::RemoteRejected { status: 425, .. })
        ),
        "the refusal is the target's own: {error:#}"
    );
    assert_eq!(
        error.downcast_ref::<RemoteOperationFailureKind>(),
        Some(&RemoteOperationFailureKind::NotReady),
    );
    assert_no_bulk_memory_is_held(&transports);
    shut_down(transports).await;
}

/// The wait for a stream ends at the deadline its caller names, before the request is built, so
/// nothing of the request has reached its target.
#[nervix_primitives::test]
async fn a_request_whose_wait_for_a_stream_ends_is_never_built() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        ..
    } = bound_transports_with_options(TransportOptions::default()).await;
    let deadline = waits_for(Duration::from_millis(200));
    let mut built = false;
    let opening = transport_a.request_stream_waiting_until(&node_b, deadline, || {
        built = true;
        ResourceStreamRequest
    });
    let opened = timeout(Duration::from_secs(5), opening)
        .await
        .assured("the caller's deadline ends the wait for a stream");
    assert_waited_in_vain(opened, &node_b);
    assert!(!built, "a request that has no stream is not built");
    let link = transport_a.link(&node_b).current();
    assert!(
        !link.is_usable(PoolClass::Bulk),
        "the link tells a caller that no connection could have carried the request"
    );

    transport_a.shutdown(crate::test_teardown_ceiling()).await;
    transport_b.shutdown(crate::test_teardown_ceiling()).await;
}

/// The end of its time to wait does not end a request its target is at work on: the target may
/// still answer, however late, for as long as it lives.
#[nervix_primitives::test]
async fn a_request_its_target_works_on_outlasts_its_time_to_wait() {
    let ConnectedTransports {
        transport_a,
        transport_b,
        node_b,
        executor_b,
        ..
    } = linked_transports().await;
    let deadline = waits_for(Duration::from_secs(1));
    transport_b
        .register_stream_handler::<ResourceStreamRequest, _, _>(move |_context, _request| {
            let executor = executor_b.clone();
            async move {
                nervix_primitives::time::sleep_until(deadline.at()).await;
                let chunk = executor
                    .charge_owned(MemoryClass::Commands, b"late".to_vec())
                    .await
                    .map_err(StreamHandlerError::with_cause)?;
                Ok(StreamingResponse::new(
                    4,
                    futures_util::stream::iter([Ok(chunk)]),
                ))
            }
        })
        .assured("the late handler registers once");
    let opening =
        transport_a.request_stream_waiting_until(&node_b, deadline, || ResourceStreamRequest);
    let mut stream = timeout(Duration::from_secs(10), opening)
        .await
        .assured("the target answers once the deadline has passed")
        .assured("a stream that was free opens, however late its target answers");
    assert!(
        Instant::now() >= deadline.at(),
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
