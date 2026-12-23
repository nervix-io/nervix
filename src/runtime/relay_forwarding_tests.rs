//! Relay forwarding tests.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused tests of what the deliveries of one batch to several nodes carry.
//! - **Depends on.** The encoded body those deliveries share and the runtime test fixtures.
//! - **Must not know.** Which nodes read a batch, placement policy or external connectors.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use arrow_array::Array;
use nervix_models::{CreateSchema, ParseAsType, SchemaField, SchemaName, Timestamp};

use super::{super::relay_slicing::SharedRelayBody, *};
use crate::{
    runtime_ack::AckSet,
    runtime_schema::{RuntimeValue, compile_schema, test_runtime_row},
};

/// Every node a batch goes to gets the same allocation, not a copy of the same bytes, and it decodes
/// back to exactly the fields and nulls the batch had.
#[nervix_primitives::test]
async fn every_delivery_of_a_batch_carries_one_encoded_body() {
    let runtime = Runtime::default();
    attach_loopback_cluster(&runtime, &named("node-1")).await;
    let dispatcher = runtime
        .inner
        .remote_dispatcher
        .load_full()
        .assured("the loopback cluster installs its dispatcher");
    let executor = dispatcher.executor();
    let schema = Arc::new(compile_schema(&CreateSchema {
        labels: Default::default(),
        name: named::<SchemaName>("orders"),
        fields: vec![
            SchemaField {
                name: named("user_id"),
                ty: ParseAsType::U32,
                optional: false,
                sensitive: false,
            },
            SchemaField {
                name: named("note"),
                ty: ParseAsType::String,
                optional: true,
                sensitive: true,
            },
        ],
    }));
    // The optional field is left out, so it is a typed null that the body has to preserve.
    let batch = RelayRecordBatch::single(
        schema.clone(),
        u32_branch_key("user_id", 7),
        test_runtime_row([("user_id".to_string(), RuntimeValue::U32(7))])
            .with_ingested_at_watermarks(Timestamp::from_unix_nanos(11)),
        AckSet::empty(),
    )
    .expect("the test batch builds");

    let granted_before = executor.snapshot().relay_memory.granted;
    let shared = SharedRelayBody::default();
    let first = OutboundRelayBody::new(&batch.batch, &shared)
        .encoded(&dispatcher)
        .await
        .expect("the batch encodes");
    for _ in 0..2 {
        let again = OutboundRelayBody::new(&batch.batch, &shared)
            .encoded(&dispatcher)
            .await
            .expect("the batch is encoded already");
        assert!(
            again.batch_ipc.shares_allocation_with(&first.batch_ipc),
            "every delivery carries the one allocation the batch was encoded into"
        );
    }
    assert_eq!(
        executor
            .snapshot()
            .relay_memory
            .granted
            .checked_sub(granted_before)
            .expect("the granted count only grows"),
        1,
        "one batch is one encode, however many nodes it goes to"
    );

    assert_eq!(
        first.decoded_bytes,
        crate::runtime_schema::batch_payload_bytes(batch.batch.batch())
    );
    let decoded = schema
        .decode_arrow_body(
            executor,
            &mut crate::runtime_schema::granted_relay_body(executor, first.batch_ipc.to_vec()),
            executor.limits().relay_decoded_bytes.as_u64(),
        )
        .await
        .expect("the body decodes");
    assert_eq!(decoded.batch(), batch.batch.batch());
    assert!(
        decoded.batch().column(1).is_null(0),
        "the optional field stays a typed null"
    );
}
