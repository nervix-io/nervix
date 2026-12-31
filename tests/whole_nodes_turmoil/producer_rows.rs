//! A batch's mixed result and the loss of its forwarded answer under deterministic link faults.

use nervix_client_core::SubmissionUncertainty;
use nervix_models::{
    ClientProcessingFailure, ClientRowOutcome, ClientRowResult, ClientSubmissionRows,
};

use super::*;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ResultLink {
    Connected,
    LostReply,
    Partitioned,
}

const ROWS: &str = "
    CREATE SCHEMA input_row ( divisor I64 );
    CREATE SCHEMA output_row ( ratio I64 );
    CREATE RELAY readings SCHEMA input_row UNPARAMETRIZED;
    CREATE RELAY ratios SCHEMA output_row UNPARAMETRIZED;
    CREATE CLIENT PRODUCER INGESTOR measurements FROM SCHEMA input_row
        MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW TO readings INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
    CREATE JUNCTION divide FROM readings UNPARAMETRIZED
        TO ratios SET ratio = 100 / input.divisor FLUSH IMMEDIATE;
    CREATE CLIENT CONSUMER EMITTER output FROM ratios TO SCHEMA output_row
        MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
        INHERIT ALL BATCH MAX MESSAGES 1 MAX SIZE 1MiB FLUSH IMMEDIATE;
";

#[test]
fn whole_nodes_report_forwarded_producer_rows_through_reply_loss_and_partition() {
    for (link, plan) in [
        (
            ResultLink::Connected,
            "deliver the entire mixed result to the serving node",
        ),
        (
            ResultLink::LostReply,
            "drop packets from the owner to the serving node as the last row completes",
        ),
        (
            ResultLink::Partitioned,
            "partition the serving and owning nodes while a row awaits its acknowledgement",
        ),
    ] {
        Scenario {
            name: plan,
            fault_plan: plan,
            seeds: &[41],
        }
        .check(configuration, |run| {
            Fixture::new()
                .assured("the simulation provisions node directories and certificates")
                .run(run, Check::ForwardedProducerRows(link))
        });
    }
}

pub(super) async fn exercise(
    trace: SemanticTrace,
    sessions: [&Client; NODES.len()],
    faults: &mpsc::Sender<FaultRequest>,
    leader: &ClusterNodeName,
    link: ResultLink,
) -> io::Result<()> {
    let owner = host_name(leader)?;
    let owner_client = NODES
        .into_iter()
        .zip(sessions)
        .find(|(name, _)| *name == owner)
        .assured("the owner is one of the simulated nodes")
        .1;
    let (serving, serving_client) = NODES
        .into_iter()
        .zip(sessions)
        .find(|(name, _)| *name != owner)
        .assured("a different node serves the producer");
    command(owner_client, "CREATE UNPACED DOMAIN replay_domain;").await?;
    for client in [owner_client, serving_client] {
        client.set_domain(Some(domain())).await;
    }
    command(owner_client, "BEGIN;").await?;
    command(owner_client, ROWS).await?;
    command(owner_client, "COMMIT;").await?;
    command(owner_client, "START;").await?;
    command(
        owner_client,
        &format!(
            "RELOCATE INGESTOR measurements, RELAY readings, JUNCTION divide, RELAY ratios, \
             EMITTER output ONTO NODE {owner} IGNORE PREFERENCES;"
        ),
    )
    .await?;

    let field = |name: &str| SchemaField {
        name: name.parse().assured("the fixture field is named"),
        ty: ParseAsType::I64,
        optional: false,
        sensitive: false,
    };
    let bytes = NonZeroU64::new(1024 * 1024).assured("one mebibyte fits a fixture batch");
    let consumer = owner_client
        .subscribe_emitter(
            domain(),
            "output".parse().assured("a literal emitter name"),
            vec![field("ratio")],
            ClientConsumerLimits {
                batches: NonZeroU32::MIN,
                bytes,
            },
        )
        .await
        .map_err(|report| io::Error::other(report.into_error()))?;
    let producer = timeout(READY, async {
        loop {
            let producer = serving_client
                .open_ingestor(
                    domain(),
                    "measurements".parse().assured("a literal ingestor name"),
                    vec![field("divisor")],
                    ClientProducerLimits {
                        batches: NonZeroU32::MIN,
                        bytes,
                    },
                )
                .await;
            if let Ok(producer) = producer {
                if command(owner_client, "DESCRIBE INGESTOR measurements;")
                    .await?
                    .message
                    .contains("forwarded producers: 1")
                {
                    return Ok::<Producer, io::Error>(producer);
                }
                producer
                    .close()
                    .await
                    .discarded("a local attachment is reopened after relocation");
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| io::Error::other("the producer never attached through the other node"))??;
    let batch = RecordBatch::try_new(
        StdArc::new(producer.arrow_schema()),
        vec![StdArc::new(Int64Array::from(vec![2, 0]))],
    )
    .map_err(io::Error::other)?;
    let batch = producer
        .batch(&batch)
        .map_err(|report| io::Error::other(report.into_error()))?;
    let id = producer
        .submit(batch)
        .await
        .map_err(|report| io::Error::other(report.into_error()))?;
    let delivery = timeout(READY, consumer.next_batch())
        .await
        .map_err(|_| io::Error::other("the valid row never reached its emitter"))?
        .map_err(|report| io::Error::other(report.into_error()))?
        .ok_or_else(|| io::Error::other("the consumer ended before the valid row arrived"))?;
    let received = delivery
        .record_batch()
        .map_err(|report| io::Error::other(report.into_error()))?;
    assert_eq!(received.num_rows(), 1);
    let ratios = received
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .assured("the output schema contains an I64 ratio");
    assert_eq!(ratios.value(0), 50);
    assert_eq!(producer.pending_submissions()[0].outcome, None);
    trace.record(
        "observer",
        format!("{owner} admitted a forwarded batch from {serving}"),
    );

    match link {
        ResultLink::Connected => {}
        ResultLink::LostReply => {
            request(
                faults,
                Fault::OneWayLoss {
                    from: owner,
                    to: serving,
                },
            )
            .await?
        }
        ResultLink::Partitioned => request(faults, Fault::Sever(owner, serving)).await?,
    }
    delivery
        .ack()
        .await
        .map_err(|report| io::Error::other(report.into_error()))?;
    let outcome = timeout(READY, producer.rejoin(id))
        .await
        .map_err(|_| io::Error::other("the forwarded submission never resolved"))?
        .map_err(|report| io::Error::other(report.into_error()))?;
    if link == ResultLink::Connected {
        assert_eq!(
            outcome,
            ProducerOutcome::Rows(Box::new(ClientSubmissionRows {
                row_count: NonZeroU32::new(2).assured("the batch submitted two rows"),
                incomplete: vec![ClientRowOutcome {
                    row: 1,
                    result: ClientRowResult::failed(ClientProcessingFailure::Rejected)
                }],
            }))
        );
    } else {
        assert!(
            matches!(
                outcome,
                ProducerOutcome::OutcomeUnknown {
                    cause: SubmissionUncertainty::OwnerLost | SubmissionUncertainty::SessionLost,
                    ..
                }
            ),
            "a lost result cannot establish any of its rows: {outcome:?}"
        );
    }
    trace.record(
        "observer",
        format!("the forwarded producer received {outcome:?}"),
    );
    Ok(())
}

const PAUSED_ROWS: &str = "
    CREATE SCHEMA seq_row ( seq I64 );
    CREATE RELAY events SCHEMA seq_row UNPARAMETRIZED;
    CREATE CLIENT PRODUCER INGESTOR paced_in FROM SCHEMA seq_row
        MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
        RATE LIMIT 2 PER 2s BURST 2 PAUSE
        ON QUIESCE SUSPEND TIMESTAMP NOW TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
    CREATE CLIENT CONSUMER EMITTER paced_out FROM events TO SCHEMA seq_row
        MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
        INHERIT ALL BATCH MAX MESSAGES 64 MAX SIZE 1MiB FLUSH IMMEDIATE;
";

#[test]
fn whole_nodes_deliver_paused_rows_after_partition_between_serving_and_owning_nodes() {
    Scenario {
        name: "deliver not-taken rows after a partition between serving and owning nodes during a \
               rate-limit pause",
        fault_plan: "partition the serving and owning nodes while the producer holds rows not \
                     taken during a PAUSE window, then heal the partition",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::ForwardedProducerPausePartition)
    });
}

pub(super) async fn exercise_pause_partition(
    trace: SemanticTrace,
    sessions: [&Client; NODES.len()],
    faults: &mpsc::Sender<FaultRequest>,
    leader: &ClusterNodeName,
) -> io::Result<()> {
    let owner = host_name(leader)?;
    let owner_client = NODES
        .into_iter()
        .zip(sessions)
        .find(|(name, _)| *name == owner)
        .assured("the owner is one of the simulated nodes")
        .1;
    let (serving, serving_client) = NODES
        .into_iter()
        .zip(sessions)
        .find(|(name, _)| *name != owner)
        .assured("a different node serves the producer");
    command(owner_client, "CREATE UNPACED DOMAIN replay_domain;").await?;
    for client in [owner_client, serving_client] {
        client.set_domain(Some(domain())).await;
    }
    command(owner_client, "BEGIN;").await?;
    command(owner_client, PAUSED_ROWS).await?;
    command(owner_client, "COMMIT;").await?;
    command(owner_client, "START;").await?;
    command(
        owner_client,
        &format!(
            "RELOCATE INGESTOR paced_in, RELAY events, EMITTER paced_out ONTO NODE {owner} IGNORE \
             PREFERENCES;"
        ),
    )
    .await?;

    let field = SchemaField {
        name: "seq".parse().assured("the fixture field is named"),
        ty: ParseAsType::I64,
        optional: false,
        sensitive: false,
    };
    let bytes = NonZeroU64::new(1024 * 1024).assured("one mebibyte fits a fixture batch");
    let consumer = owner_client
        .subscribe_emitter(
            domain(),
            "paced_out".parse().assured("a literal emitter name"),
            vec![field.clone()],
            ClientConsumerLimits {
                batches: NonZeroU32::new(4).assured("four batches"),
                bytes,
            },
        )
        .await
        .map_err(|report| io::Error::other(report.into_error()))?;
    let producer = timeout(READY, async {
        loop {
            let producer = serving_client
                .open_ingestor(
                    domain(),
                    "paced_in".parse().assured("a literal ingestor name"),
                    vec![field.clone()],
                    ClientProducerLimits {
                        batches: NonZeroU32::new(4).assured("four batches"),
                        bytes,
                    },
                )
                .await;
            if let Ok(producer) = producer {
                if command(owner_client, "DESCRIBE INGESTOR paced_in;")
                    .await?
                    .message
                    .contains("forwarded producers: 1")
                {
                    return Ok::<Producer, io::Error>(producer);
                }
                producer
                    .close()
                    .await
                    .discarded("a local attachment is reopened after relocation");
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| io::Error::other("the producer never attached through the other node"))??;

    let batch = RecordBatch::try_new(
        StdArc::new(producer.arrow_schema()),
        vec![StdArc::new(Int64Array::from(vec![1, 2, 3, 4, 5, 6]))],
    )
    .map_err(io::Error::other)?;
    let batch = producer
        .batch(&batch)
        .map_err(|report| io::Error::other(report.into_error()))?;
    let id = producer
        .submit(batch)
        .await
        .map_err(|report| io::Error::other(report.into_error()))?;

    // Wait for the initial burst of 2 rows to arrive and acknowledge them so the client receives
    // NotTaken for rows 3..=6 while admission is suspended by the 2-per-2s PAUSE allowance.
    let mut received_seqs = Vec::new();
    while received_seqs.len() < 2 {
        let delivery = timeout(READY, consumer.next_batch())
            .await
            .map_err(|_| io::Error::other("initial burst rows never reached the emitter"))?
            .map_err(|report| io::Error::other(report.into_error()))?
            .ok_or_else(|| io::Error::other("the consumer ended before the burst arrived"))?;
        let batch = delivery
            .record_batch()
            .map_err(|report| io::Error::other(report.into_error()))?;
        let values = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .assured("the output schema contains an I64 seq");
        for row in 0..batch.num_rows() {
            received_seqs.push(values.value(row));
        }
        delivery
            .ack()
            .await
            .map_err(|report| io::Error::other(report.into_error()))?;
    }
    assert_eq!(received_seqs, vec![1, 2]);

    // Wait until the owning node finishes acknowledging the initial burst (and queues the
    // NotTaken Rows reply), then fence the shared ordered forwarding link and client session by
    // opening and closing a probe producer through the serving node so the NotTaken Rows reply is
    // guaranteed to have reached the client before we sever the link.
    timeout(READY, async {
        loop {
            let output = command(owner_client, "DESCRIBE INGESTOR paced_in;").await?;
            if output.message.contains("outstanding batches: 0")
                && producer.admission() == nervix_models::ClientProducerAdmission::Suspended
            {
                return Ok::<(), io::Error>(());
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| {
        io::Error::other("the initial burst never settled into suspended admission during PAUSE")
    })??;
    let probe = serving_client
        .open_ingestor(
            domain(),
            "paced_in".parse().assured("a literal ingestor name"),
            vec![field],
            ClientProducerLimits {
                batches: NonZeroU32::MIN,
                bytes,
            },
        )
        .await
        .map_err(|report| io::Error::other(report.into_error()))?;
    probe
        .close()
        .await
        .map_err(|report| io::Error::other(report.into_error()))?;
    assert_eq!(
        producer.admission(),
        nervix_models::ClientProducerAdmission::Suspended,
        "admission must still be suspended when the partition begins"
    );

    trace.record(
        "observer",
        format!("severing {owner} <-> {serving} during rate-limit PAUSE"),
    );
    request(faults, Fault::Sever(owner, serving)).await?;
    // Hold the partition across the pause interval so the forwarding link breaks while rows not
    // taken stay with the client library.
    sleep(Duration::from_secs(3)).await;
    trace.record("observer", format!("healing {owner} <-> {serving}"));
    request(faults, Fault::Repair(serving)).await?;
    request(faults, Fault::Repair(owner)).await?;

    // Drain the remaining 4 rows once the healed producer restores and resends the NotTaken suffix.
    let mut rejoin = std::pin::pin!(producer.rejoin(id));
    let mut outcome = None;
    timeout(Duration::from_secs(60), async {
        while received_seqs.len() < 6 || outcome.is_none() {
            nervix_primitives::select! {
                biased;
                resolved = &mut rejoin, if outcome.is_none() => {
                    let resolved = resolved
                        .map_err(|report| io::Error::other(report.into_error()))?;
                    outcome = Some(resolved);
                }
                next = consumer.next_batch(), if received_seqs.len() < 6 => {
                    let delivery = next
                        .map_err(|report| io::Error::other(report.into_error()))?
                        .ok_or_else(|| io::Error::other("the consumer ended early"))?;
                    let batch = delivery
                        .record_batch()
                        .map_err(|report| io::Error::other(report.into_error()))?;
                    let values = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .assured("the output schema contains an I64 seq");
                    for row in 0..batch.num_rows() {
                        received_seqs.push(values.value(row));
                    }
                    delivery
                        .ack()
                        .await
                        .map_err(|report| io::Error::other(report.into_error()))?;
                }
            }
        }
        Ok::<(), io::Error>(())
    })
    .await
    .map_err(|_| io::Error::other("paused rows were not delivered after the partition healed"))??;

    assert_eq!(
        outcome,
        Some(ProducerOutcome::Completed),
        "all rows not taken must complete after the partition heals"
    );
    assert_eq!(
        received_seqs,
        vec![1, 2, 3, 4, 5, 6],
        "every row must be delivered exactly once and in order"
    );
    trace.record(
        "observer",
        "all 6 rows delivered in order after healing pause partition",
    );
    Ok(())
}
