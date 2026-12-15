//! Retained delivery races under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The release of each retained delivery, and of the bulk charge it holds, exactly once
//!   while consumers acknowledge, detach and publishers cancel, and the end of a consumer at its
//!   ACK TIMEOUT racing its reader's request for the next attempt.
//! - **Depends on.** The production delivery owner, the executor's bulk pool and the server's
//!   Shuttle runner.
//! - **Must not know.** Session frames, scheduling decisions, or an emitter's Arrow contents.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{num::NonZeroU64, time::Duration};

use bytes::Bytes;
use meticulous::OptionExt as _;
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
            let mut first_attempts = first.attempts;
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
            let attempt = first_attempts
                .next()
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
                    .attempts
                    .next()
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
                .attempts
                .next()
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

/// A consumer whose attempt passes its ACK TIMEOUT ends while its reader asks for the next attempt:
/// whichever the owner handles first, the reader takes at most the one attempt handed to it before
/// the end and then reads the end, and that attempt was taken back. The delivery stays retained for
/// the next consumer, neither lost nor finished, until its publisher cancels it, which releases its
/// bulk charge once and leaves its bytes in no line or reader.
///
/// `ACK TIMEOUT 0s` puts the deadline of every attempt at its assignment, so the owner ends the
/// consumer at the first command it handles after the assignment, which the reader's own request
/// supplies: Shuttle does not model elapsed time, and the owner arms no deadline wake here.
#[test]
fn shuttle_a_consumer_ended_at_its_ack_timeout_hands_its_reader_nothing_after_the_end() {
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
                ClientEmitterDescription {
                    ack_timeout: Duration::ZERO,
                    ..description(fields.clone())
                },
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
            let consumer = endpoint
                .open(&fields, 1, credit, false)
                .await
                .expect("consumer opens");
            let (responder, mut attempts) = consumer.split();
            let ended = attempts.ended();
            let body = Bytes::from(b"arrow ipc test bytes".to_vec());
            let publishing = endpoint.clone();
            let published = body.clone();
            let publisher = nervix_primitives::task::spawn(async move {
                publishing
                    .publish(ClientEmitterPayload {
                        identity: Uuid::from_u128(1),
                        source: RelayName::parse("orders").expect("literal relay"),
                        branch: None,
                        body: published,
                        members: 1,
                        execution_now: Timestamp::from_unix_nanos(1),
                    })
                    .await
            });
            let reader = nervix_primitives::task::spawn(async move {
                let mut taken = Vec::new();
                while let Some(attempt) = attempts.next().await {
                    taken.push(attempt);
                }
                taken
            });

            let taken = reader.await.expect("reader completes");

            assert!(
                ended.is_cancelled(),
                "the reader reads the end only once its consumer ended"
            );
            assert!(
                taken.len() <= 1,
                "a consumer that ends at its first ACK TIMEOUT is handed at most one attempt"
            );
            for attempt in &taken {
                assert_eq!(
                    responder
                        .answer(attempt.reference, ClientEmitterAnswer::Ack)
                        .await,
                    Err(ClientEmitterRefusal::StaleReference),
                    "the attempt of the ended consumer was taken back"
                );
            }
            drop(taken);
            assert_eq!(
                series
                    .describe_lines()
                    .iter()
                    .find(|line| line.starts_with("retained batches:"))
                    .expect("retention metric exists"),
                "retained batches: 1",
                "the delivery waits for the next consumer"
            );
            publisher.abort();
            assert!(
                publisher.await.is_err(),
                "no consumer acknowledged the delivery, so only its cancellation ends the publish"
            );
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
            assert!(
                body.is_unique(),
                "no line, reader or owner keeps the bytes of the cancelled delivery"
            );
            responder.close();
            endpoint.end();
        });
    });
}
