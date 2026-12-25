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
             EMITTER output +         ONTO NODE {owner} IGNORE PREFERENCES;"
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
