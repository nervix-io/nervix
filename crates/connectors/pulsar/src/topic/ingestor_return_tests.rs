//! Rate-limit return and flow-pause tests for the Pulsar topic ingestor against the loopback
//! broker.

use super::*;

#[nervix_primitives::test]
async fn returning_positions_batches_redeliveries_per_topic_and_keeps_pause_across_cancelled_read()
{
    let mut broker =
        LoopbackBroker::start_partitioned(AckAnswer::Confirm, AckAnswer::Confirm).await;
    let host = host();
    let mut ingestor = open_partitioned(&broker, &host).await;
    let positions = read_partitioned_batch(&mut ingestor, &host).await;

    ingestor
        .return_positions(&[])
        .await
        .expect("returning no positions is a no-op");
    assert!(!ingestor.paused_for_rate_limit);

    ingestor
        .return_positions(&positions)
        .await
        .expect("the consumer pauses and sends one batched redelivery per partition");
    assert!(ingestor.paused_for_rate_limit);

    assert_eq!(
        broker.next_received().await,
        Received::Redelivery {
            topic: FIRST_PARTITION.to_owned(),
            message_ids: vec![message_id(0), message_id(2)],
        }
    );
    assert_eq!(
        broker.next_received().await,
        Received::Redelivery {
            topic: SECOND_PARTITION.to_owned(),
            message_ids: vec![message_id(1)],
        }
    );

    let cancelled = IngestorReadCancellation::new();
    cancelled.cancel();
    let interrupted = ingestor
        .next_batch(
            &host,
            IngestorBatchRequest {
                max_messages: std::num::NonZeroUsize::MIN,
                batch_timeout: None,
            },
            &cancelled,
        )
        .await
        .expect("a cancelled read interrupts before resuming flow");
    assert!(matches!(interrupted, IngestorBatch::Interrupted { gathered } if gathered.is_empty()));
    assert!(
        ingestor.paused_for_rate_limit,
        "a cancelled read must leave the consumer paused"
    );

    ingestor
        .suspend()
        .await
        .expect("suspending closes the paused consumer cleanly");
    assert!(!ingestor.paused_for_rate_limit);
}

#[nervix_primitives::test]
async fn returning_positions_under_no_ack_orders_prefix_ack_before_redelivery() {
    let mut broker = LoopbackBroker::start(3, AckAnswer::Confirm).await;
    let host = host();
    let mut ingestor = PulsarTopicIngestor::prepare(
        plan(
            &broker,
            PulsarAckReceipts::Unawaited,
            PulsarSubscriptionOwnership::Ingestor {
                start_at: nervix_models::IngestStartPosition::Earliest,
            },
        ),
        &host.tls_policy(),
        host.client_receive_stop(),
        0,
        Some(DEADLINE),
    )
    .assured("the loopback address is valid");
    assert!(matches!(
        ingestor.resume(&host).await.assured("resumes consumer"),
        IngestorResume::Ready
    ));
    let positions = read(&mut ingestor, &host, 3).await;

    ingestor
        .acknowledge(&positions[..1])
        .await
        .expect("NO ACK queues the accepted prefix acknowledgement");
    ingestor
        .return_positions(&positions[1..])
        .await
        .expect("return_positions pauses and sends one batched redelivery");

    assert_eq!(
        broker.next_received().await,
        Received::Ack {
            topic: TOPIC.to_owned(),
            message_ids: vec![message_id(0)],
            carried_request_id: false,
        }
    );
    assert_eq!(
        broker.next_received().await,
        Received::Redelivery {
            topic: TOPIC.to_owned(),
            message_ids: vec![message_id(1), message_id(2)],
        }
    );
    assert!(ingestor.paused_for_rate_limit);

    ingestor.close().await.expect("closes paused consumer");
}
