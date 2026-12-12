//! How the Pulsar ingestor reports a frame its connection refused, through the production
//! ingestor against the settlement tests' loopback broker.
//!
//! Layer: test harness.
//! - **Owns.** Regressions for a frame above the size the broker announced: the read, the
//!   acknowledgement and the redelivery request that meet the refusal, the refusal a stopped
//!   consumer holds behind the messages it took in, and which failures count as the refusal.
//! - **Depends on.** The settlement tests' loopback broker and helpers, the production ingestor and
//!   the driver's errors.
//! - **Must not know.** Runtime graph ownership, registry Models or a real broker.

use super::*;

#[nervix_primitives::test]
async fn a_frame_above_the_announced_size_fails_the_read_as_misconfigured_and_ends_the_consumer() {
    // A broker whose announced limit was lowered after it stored a message of 64 KiB: the client
    // reads at most the 1 KiB it announces and 10 KiB of room for the frame's command and metadata.
    let broker = LoopbackBroker::start_announcing(
        vec![Delivery::standard(0), Delivery::sized(1, 64 * 1024)],
        1024,
    )
    .await;
    let host = host();
    let mut ingestor = open(&broker, &host).await;
    let request = || IngestorBatchRequest {
        max_messages: std::num::NonZeroUsize::MIN,
        batch_timeout: None,
    };

    let batch = timeout(
        DEADLINE,
        ingestor.next_batch(&host, request(), &IngestorReadCancellation::new()),
    )
    .await
    .assured("the loopback broker delivers its first message")
    .assured("a frame within the announced size is read");
    let IngestorBatch::Messages(messages) = batch else {
        panic!("an open ingestor reads messages");
    };
    assert_eq!(messages.len(), 1);

    let read = timeout(
        DEADLINE,
        ingestor.next_batch(&host, request(), &IngestorReadCancellation::new()),
    )
    .await
    .assured("the refused frame ends the read");
    let Err(error) = read else {
        panic!("a frame above the announced size is refused");
    };
    assert!(
        matches!(error.current_context(), IngestorError::Misconfigured { .. }),
        "{error:?}"
    );
    let refused = error
        .downcast_ref::<PulsarTopicIngestorError>()
        .assured("the ingestor names the refused frame");
    let PulsarTopicIngestorError::FrameTooLarge {
        size,
        max_frame_size,
    } = refused
    else {
        panic!("the refusal names both sizes: {error:?}");
    };
    assert_eq!(*max_frame_size, 1024 + 10 * 1024);
    assert!(*size > 64 * 1024, "{size}");

    let next = timeout(
        DEADLINE,
        ingestor.next_batch(&host, request(), &IngestorReadCancellation::new()),
    )
    .await
    .assured("a read after the refusal answers at once")
    .assured("the ingestor asks to resume");
    assert!(
        matches!(next, IngestorBatch::ResumeRequired),
        "a consumer that would read the same message again is not kept"
    );
}

/// An `ACK` mode acknowledges a message before it reads the next one, so the acknowledgement is
/// what finds the consumer stopped by the refused frame behind it: it reports the refusal, the
/// redelivery request after it needs none, and the next read resumes.
#[nervix_primitives::test]
async fn an_acknowledgement_after_a_refused_frame_reports_the_refusal_and_the_next_read_resumes() {
    let broker = LoopbackBroker::start_announcing(
        vec![Delivery::standard(0), Delivery::sized(1, 64 * 1024)],
        1024,
    )
    .await;
    let host = host();
    let mut ingestor = open(&broker, &host).await;
    let positions = read(&mut ingestor, &host, 1).await;

    let acknowledged = timeout(DEADLINE, ingestor.acknowledge(&positions))
        .await
        .assured("the acknowledgement ends once its connection stopped");
    let error = acknowledged.expect_err("a stopped consumer confirms no acknowledgement");
    assert!(
        matches!(error.current_context(), IngestorError::Misconfigured { .. }),
        "{error:?}"
    );
    let refused = error
        .downcast_ref::<PulsarTopicIngestorError>()
        .assured("the ingestor names the refused frame");
    assert!(
        matches!(
            refused,
            PulsarTopicIngestorError::FrameTooLarge { max_frame_size, .. }
                if *max_frame_size == 1024 + 10 * 1024
        ),
        "{error:?}"
    );

    timeout(DEADLINE, ingestor.reject(&positions))
        .await
        .assured("the redelivery request ends at once")
        .assured("the broker delivers the message again once its connection is gone");
    let next = timeout(
        DEADLINE,
        ingestor.next_batch(
            &host,
            IngestorBatchRequest {
                max_messages: std::num::NonZeroUsize::MIN,
                batch_timeout: None,
            },
            &IngestorReadCancellation::new(),
        ),
    )
    .await
    .assured("a read after the refusal answers at once")
    .assured("the ingestor asks to resume");
    assert!(matches!(next, IngestorBatch::ResumeRequired));
}

/// A request can reach the connection after it refused a frame and before the consumer's engine
/// stopped, and then names the refusal itself: the ingestor keeps it, reports it from the
/// acknowledgement, asks the broker for nothing more and resumes on its next read.
#[nervix_primitives::test]
async fn a_request_that_names_the_refused_frame_leaves_the_ingestor_to_resume() {
    let broker = LoopbackBroker::start_announcing(vec![Delivery::standard(0)], 1024).await;
    let host = host();
    let mut ingestor = open(&broker, &host).await;
    let positions = read(&mut ingestor, &host, 1).await;
    let refusal = PulsarConsumerError::Connection(PulsarConnectionError::FrameTooLarge {
        size: 65_600,
        max_frame_size: 11_264,
    });

    assert_eq!(
        ingestor.refused_frame_behind(&refusal).await,
        Some(RefusedFrame {
            size: 65_600,
            max_frame_size: 11_264,
        })
    );

    let acknowledged = timeout(DEADLINE, ingestor.acknowledge(&positions))
        .await
        .assured("an acknowledgement after the refusal answers at once");
    let error = acknowledged.expect_err("a refused consumer confirms no acknowledgement");
    assert!(
        matches!(error.current_context(), IngestorError::Misconfigured { .. }),
        "{error:?}"
    );
    assert!(
        matches!(
            error.downcast_ref::<PulsarTopicIngestorError>(),
            Some(PulsarTopicIngestorError::FrameTooLarge {
                size: 65_600,
                max_frame_size: 11_264,
            })
        ),
        "{error:?}"
    );
    timeout(DEADLINE, ingestor.reject(&positions))
        .await
        .assured("the redelivery request ends at once")
        .assured("the broker delivers the message again once its connection is gone");
    let next = timeout(
        DEADLINE,
        ingestor.next_batch(
            &host,
            IngestorBatchRequest {
                max_messages: std::num::NonZeroUsize::MIN,
                batch_timeout: None,
            },
            &IngestorReadCancellation::new(),
        ),
    )
    .await
    .assured("a read after the refusal answers at once")
    .assured("the ingestor asks to resume");
    assert!(matches!(next, IngestorBatch::ResumeRequired));
}

#[test]
fn only_a_refused_frame_makes_a_failure_the_refusal() {
    let refused = PulsarTopicIngestorError::receive_failure(PulsarError::Connection(
        PulsarConnectionError::FrameTooLarge {
            size: 65_600,
            max_frame_size: 11_264,
        },
    ));
    assert_eq!(
        refused.current_context().refused_frame(),
        Some(RefusedFrame {
            size: 65_600,
            max_frame_size: 11_264,
        })
    );

    let disconnected = PulsarTopicIngestorError::receive_failure(PulsarError::Connection(
        PulsarConnectionError::Disconnected,
    ));
    assert!(matches!(
        disconnected.current_context(),
        PulsarTopicIngestorError::Receive
    ));
    assert!(disconnected.contains::<PulsarError>());
    assert_eq!(disconnected.current_context().refused_frame(), None);

    let request = PulsarConsumerError::Connection(PulsarConnectionError::FrameTooLarge {
        size: 65_600,
        max_frame_size: 11_264,
    });
    assert_eq!(
        RefusedFrame::of_request(&request),
        Some(RefusedFrame {
            size: 65_600,
            max_frame_size: 11_264,
        })
    );
    for other in [
        PulsarConsumerError::Closed,
        PulsarConsumerError::Connection(PulsarConnectionError::Disconnected),
    ] {
        assert_eq!(RefusedFrame::of_request(&other), None);
    }
}

/// A consumer's engine can take in messages before its connection refuses a frame, and the
/// refusal then waits behind them in the consumer's queue.
#[nervix_primitives::test]
async fn the_refusal_a_stopped_consumer_holds_is_found_behind_the_messages_it_took_in() {
    let refusal = || {
        PulsarError::Connection(PulsarConnectionError::FrameTooLarge {
            size: 65_600,
            max_frame_size: 11_264,
        })
    };
    let mut held = futures_util::stream::iter(vec![Ok(0), Ok(1), Err(refusal()), Ok(2)]);
    assert_eq!(
        RefusedFrame::among(&mut held).await,
        Some(RefusedFrame {
            size: 65_600,
            max_frame_size: 11_264,
        })
    );
    assert!(
        matches!(held.next().await, Some(Ok(2))),
        "the drain ends at the refusal"
    );

    let mut stopped_otherwise = futures_util::stream::iter(vec![
        Ok(0),
        Err(PulsarError::Connection(PulsarConnectionError::Disconnected)),
    ]);
    assert_eq!(RefusedFrame::among(&mut stopped_otherwise).await, None);

    let mut waiting = futures_util::stream::pending::<Result<u8, PulsarError>>();
    assert_eq!(
        RefusedFrame::among(&mut waiting).await,
        None,
        "a queue that holds nothing yet ends the drain without waiting"
    );
}
