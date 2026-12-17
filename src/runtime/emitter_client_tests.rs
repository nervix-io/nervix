//! Owner tests of what a client emitter's deliveries hold on the emitter's node.
//!
//! Test harness outside the product layer order.
//! - **Owns.** The assertion that a delivery its application has not settled counts once in the
//!   node's `emitters` line and its total, through the payload the emitter retains, while its charge
//!   in the `bulk` pool counts in neither, and that both leave once the application settles the
//!   delivery and the emitter takes the answer.
//! - **Depends on.** The emitter's retained client payloads, the client delivery owner and the
//!   executor's pools and held memory.
//! - **Must not know.** Sessions, the interconnect, or how a consumer reaches the endpoint.

use std::num::NonZeroU64;

use nervix_connector::EmitterRecordPosition;
use nervix_execution::{HeldMemory, MemoryClass};
use nervix_models::{AckWindow, FieldName, HeldMemoryHolder, ParseAsType, SchemaField};

use super::*;
use crate::runtime::{
    client_emitter::{ClientEmitterAnswer, ClientEmitterDescription, ClientEmitterResult},
    emitter_record_writes::PreparedPayloads,
    internal_batch_payloads::PreparedPayload,
};

fn fields() -> Vec<SchemaField> {
    vec![SchemaField {
        name: FieldName::parse("id").assured("a literal field name"),
        ty: ParseAsType::String,
        optional: false,
        sensitive: false,
    }]
}

fn endpoint(executor: Executor) -> ClientEmitterEndpoint {
    ClientEmitterEndpoint::new(
        ClientEmitterDescription {
            fields: fields(),
            maximum_payload_bytes: 1024,
            maximum_payload_rows: 64,
            window: AckWindow::Sequential,
            ack_timeout: Duration::from_secs(60),
            retry_backoff: Duration::from_millis(1),
            retry_max_backoff: Duration::from_millis(8),
            give_up_after: None,
        },
        executor,
        crate::metrics::RuntimeMetrics::default().client_emitter_series(
            &DomainName::parse("test").assured("a literal domain name"),
            &EmitterName::parse("output").assured("a literal emitter name"),
        ),
    )
}

/// What the node's `emitters` line holds now.
fn emitters(memory: &HeldMemory) -> u64 {
    memory
        .report()
        .bytes_of(HeldMemoryHolder::Emitters)
        .assured("a report lists every kind of holder")
}

/// A delivery its application has not settled counts once in the emitter's node: the payload the
/// emitter retains counts its body in the `emitters` line and the total, and the delivery's charge,
/// which holds the same body's room in the `bulk` pool while the application has it, counts in
/// neither. Both leave once the application settles the delivery and the emitter takes the answer.
#[nervix_primitives::test]
async fn an_unsettled_delivery_counts_once_in_the_emitters_line_until_its_application_settles_it() {
    let executor = Executor::default();
    let memory = executor.held_memory().clone();
    let endpoint = Arc::new(endpoint(executor.clone()));
    let body = Bytes::from_static(b"an arrow ipc delivery body");
    let bytes: u64 = body.len().arch_into();
    let mut payloads = PreparedPayloads::<ClientPayload>::default()
        .held_in(&memory.line(HeldMemoryHolder::Emitters));
    payloads
        .retain_with(
            PreparedPayload {
                members: vec![EmitterRecordPosition {
                    batch_index: 0,
                    row_index: 0,
                }],
                occurred_at: Timestamp::from_unix_nanos(1),
                content: ClientPayload {
                    payload: ClientEmitterPayload {
                        identity: uuid_v7(),
                        source: RelayName::parse("orders").assured("a literal relay name"),
                        branch: None,
                        body,
                        members: 1,
                        execution_now: Timestamp::from_unix_nanos(1),
                    },
                },
            },
            |_| Ok::<(), Report<EmitterRuntimeError>>(()),
        )
        .assured("the test marks no member");
    assert_eq!(
        emitters(&memory),
        bytes,
        "the retained payload counts its body"
    );
    assert_eq!(memory.report().total_bytes, bytes);

    let write = payloads.next_write();
    let [delivery] = <[ClientEmitterPayload; 1]>::try_from(write.records.clone())
        .assured("one retained payload writes one record");
    let publishing = nervix_primitives::task::spawn({
        let endpoint = endpoint.clone();
        async move { endpoint.publish(delivery).await }
    });
    let mut consumer = endpoint
        .open(
            &fields(),
            1,
            NonZeroU64::new(1024).assured("a literal window"),
            false,
        )
        .await
        .assured("a consumer of the exact fields opens");
    let attempt = consumer
        .attempts
        .next()
        .await
        .assured("the delivery reaches the consumer that opened");
    assert_eq!(
        executor.memory(MemoryClass::Bulk).reserved_bytes,
        bytes,
        "the delivery holds its body's room in the bulk pool while its application has it"
    );
    assert_eq!(
        emitters(&memory),
        bytes,
        "an unsettled delivery counts once in the emitters line"
    );
    assert_eq!(
        memory.report().total_bytes,
        bytes,
        "an unsettled delivery counts once in the total"
    );

    consumer
        .answer(attempt.reference, ClientEmitterAnswer::Ack)
        .await
        .assured("the application's acknowledgement is accepted");
    assert_eq!(
        publishing.await.assured("the publishing task completes"),
        Ok(ClientEmitterResult::Acknowledged)
    );
    assert_eq!(executor.memory(MemoryClass::Bulk).reserved_bytes, 0);
    payloads.take_answered(&write.payloads, 0);
    assert_eq!(
        emitters(&memory),
        0,
        "a settled delivery leaves the emitters line once the emitter takes the answer"
    );
    assert_eq!(memory.report().total_bytes, 0);
}
