//! Retained delivery races under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The release of each retained delivery, and of the bulk charge it holds, exactly once
//!   while consumers acknowledge, detach and publishers cancel.
//! - **Depends on.** The production delivery owner, the executor's bulk pool and the server's
//!   Shuttle runner.
//! - **Must not know.** Session frames, scheduling decisions, or an emitter's Arrow contents.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{num::NonZeroU64, time::Duration};

use bytes::Bytes;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::{Executor, MemoryClass};
use nervix_model_harness::shuttle::check_interleavings;
use nervix_models::{
    AckWindow, DomainName, EmitterName, FieldName, ParseAsType, RelayName, SchemaField, Timestamp,
};
use nervix_primitives::sync::Arc;
use uuid::Uuid;

use super::{
    super::test_domain_clock, ClientEmitterAnswer, ClientEmitterDescription, ClientEmitterEndpoint,
    ClientEmitterPayload, ClientEmitterRefusal, ClientEmitterResult,
};
use crate::metrics::RuntimeMetrics;

fn description(fields: Vec<SchemaField>) -> ClientEmitterDescription {
    ClientEmitterDescription {
        fields,
        maximum_payload_bytes: 1024,
        maximum_payload_rows: 1,
        window: AckWindow::Sequential,
        ack_timeout: Duration::from_secs(30),
        retry_backoff: Duration::ZERO,
        retry_max_backoff: Duration::ZERO,
        give_up_after: None,
    }
}

#[test]
fn shuttle_consumer_loss_and_ack_race_release_one_retained_delivery() {
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let fields = vec![SchemaField {
                name: FieldName::parse("id").expect("literal field name"),
                ty: ParseAsType::String,
                optional: false,
                sensitive: false,
            }];
            let series = RuntimeMetrics::default().client_emitter_series(
                &DomainName::parse("test").expect("literal domain"),
                &EmitterName::parse("output").expect("literal emitter"),
            );
            let mut next_reference = 1_u128;
            let endpoint = Arc::new(ClientEmitterEndpoint::new_with_references(
                description(fields.clone()),
                Executor::default(),
                series.clone(),
                move || {
                    next_reference += 1;
                    Uuid::from_u128(next_reference)
                },
                false,
                tracing::Span::none(),
                test_domain_clock(&DomainName::parse("test").expect("literal domain")),
            ));
            let credit = NonZeroU64::new(1024).assured("literal credit");
            let first = endpoint
                .open(&fields, 1, credit, false)
                .await
                .expect("first opens");
            let mut second = endpoint
                .open(&fields, 1, credit, false)
                .await
                .expect("second opens");
            let answerer = first.responder.clone();
            let closer = first.responder.clone();
            let mut first_deliveries = first.deliveries;
            let publishing = endpoint.clone();
            let publisher = nervix_primitives::task::spawn(async move {
                publishing
                    .publish(ClientEmitterPayload {
                        identity: Uuid::from_u128(1),
                        source: RelayName::parse("orders").expect("literal relay"),
                        branch: None,
                        body: Bytes::from_static(b"arrow ipc test bytes"),
                        members: 1,
                        execution_now: Timestamp::from_unix_nanos(1),
                    })
                    .await
            });
            let attempt = first_deliveries
                .recv()
                .await
                .expect("first worker receives attempt");
            let reference = attempt.reference;
            let ack = nervix_primitives::task::spawn(async move {
                answerer.answer(reference, ClientEmitterAnswer::Ack).await
            });
            let close = nervix_primitives::task::spawn(async move {
                closer.close();
            });
            let ack_result = ack.await.expect("ACK task completes");
            close.await.expect("close task completes");
            if ack_result != Ok(()) {
                assert_eq!(ack_result, Err(ClientEmitterRefusal::StaleReference));
                let retry = second
                    .deliveries
                    .recv()
                    .await
                    .expect("second worker gets retry");
                assert_eq!(retry.payload.identity, attempt.payload.identity);
                assert_eq!(retry.payload.body, attempt.payload.body);
                assert_ne!(retry.reference, reference);
                second
                    .answer(retry.reference, ClientEmitterAnswer::Ack)
                    .await
                    .expect("current retry ACK accepted");
            }
            assert_eq!(
                publisher.await.expect("publisher completes"),
                Ok(ClientEmitterResult::Acknowledged)
            );
            assert_eq!(
                series
                    .describe_lines()
                    .iter()
                    .find(|line| line.starts_with("retained batches:"))
                    .expect("retention metric exists"),
                "retained batches: 0"
            );
            second.responder.close();
            endpoint.end();
        });
    });
}

#[test]
fn shuttle_publish_cancellation_and_ack_race_release_one_reservation() {
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let fields = vec![SchemaField {
                name: FieldName::parse("id").expect("literal field name"),
                ty: ParseAsType::String,
                optional: false,
                sensitive: false,
            }];
            let series = RuntimeMetrics::default().client_emitter_series(
                &DomainName::parse("test").expect("literal domain"),
                &EmitterName::parse("output").expect("literal emitter"),
            );
            let executor = Executor::default();
            let mut next_reference = 1_u128;
            let endpoint = Arc::new(ClientEmitterEndpoint::new_with_references(
                description(fields.clone()),
                executor.clone(),
                series.clone(),
                move || {
                    next_reference += 1;
                    Uuid::from_u128(next_reference)
                },
                false,
                tracing::Span::none(),
                test_domain_clock(&DomainName::parse("test").expect("literal domain")),
            ));
            let credit = NonZeroU64::new(1024).assured("literal credit");
            let mut consumer = endpoint
                .open(&fields, 1, credit, false)
                .await
                .expect("consumer opens");
            let responder = consumer.responder.clone();
            let publishing = endpoint.clone();
            let publisher = nervix_primitives::task::spawn(async move {
                publishing
                    .publish(ClientEmitterPayload {
                        identity: Uuid::from_u128(1),
                        source: RelayName::parse("orders").expect("literal relay"),
                        branch: None,
                        body: Bytes::from_static(b"arrow ipc test bytes"),
                        members: 1,
                        execution_now: Timestamp::from_unix_nanos(1),
                    })
                    .await
            });
            let attempt = consumer
                .deliveries
                .recv()
                .await
                .expect("consumer receives attempt");
            let ack = nervix_primitives::task::spawn(async move {
                responder
                    .answer(attempt.reference, ClientEmitterAnswer::Ack)
                    .await
            });
            publisher.abort();
            let published = publisher.await;
            let settled = ack.await.expect("ACK task completes");
            assert!(
                matches!(settled, Ok(()) | Err(ClientEmitterRefusal::StaleReference)),
                "ACK either wins or is revoked: {settled:?}"
            );
            if let Ok(result) = published {
                assert_eq!(result, Ok(ClientEmitterResult::Acknowledged));
            }
            let barrier = endpoint
                .open(&fields, 1, credit, false)
                .await
                .expect("owner processes cancellation before the next attach");
            drop(barrier);
            assert_eq!(
                executor.memory(MemoryClass::Bulk).reserved_bytes,
                0,
                "cancellation releases the retained delivery's bulk charge"
            );
            assert_eq!(
                series
                    .describe_lines()
                    .iter()
                    .find(|line| line.starts_with("retained batches:"))
                    .expect("retention metric exists"),
                "retained batches: 0"
            );
            endpoint.end();
        });
    });
}
