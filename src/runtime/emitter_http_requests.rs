//! Publishing an HTTP emitter's rows as the requests its HTTP emitter sends.
//!
//! Layer: data plane.
//! - **Owns.** Preparing every row a flush released as one request — the fields the row was
//!   admitted with and its body, the exact bytes the codec produced or none — rejecting a row whose
//!   body cannot be encoded, retaining every prepared request until the emitter answers for it, and
//!   handing the retained requests to the emitter in the order they were prepared.
//! - **Depends on.** The emitter's buffered batches and the request fields each row carries, the
//!   codec's per-row encoding, the retained payloads and the answers they apply, and the connector
//!   contract's HTTP request emitter.
//! - **Must not know.** How the request fields were evaluated, which endpoint the emitter sends to, or
//!   when the emitter retries.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use async_trait::async_trait;
use nervix_connector::{EmitterLifecycle, EmitterRecordPosition, HttpRequestEmitter};

use super::{
    emitter_encoding::{PendingRowPayload, encode_pending_broker_payloads},
    internal_batch_payloads::PreparedContent as _,
    *,
};

/// The body every request of an HTTP emitter carries.
pub(super) enum HttpRequestBody {
    /// Exactly the bytes the codec produces for the record.
    Encoded(Arc<CompiledCodec>),
    /// No content, for an emitter declared `WITHOUT BODY`.
    Absent,
}

/// An HTTP emitter and the body the host prepares each of its requests with.
pub(super) struct PreparedRequestEmitter {
    connector: Box<dyn HttpRequestEmitter>,
    body: HttpRequestBody,
}

impl PreparedRequestEmitter {
    pub(super) fn new(connector: Box<dyn HttpRequestEmitter>, body: HttpRequestBody) -> Self {
        Self { connector, body }
    }
}

impl HttpRequestBody {
    /// One request for every row the batches still hold that no retained request carries yet, in
    /// row order. A row whose body cannot be encoded is rejected here and prepares no request.
    async fn prepare_pending(
        &self,
        context: &EmitterConnectorContext,
        batches: &mut [EmitterPublishBatch],
    ) -> EmitterRuntimeResult<Vec<PreparedPayload<PreparedHttpRequest>>> {
        let mut prepared = Vec::new();
        let mut rejected = Vec::new();
        for (batch_index, batch) in batches.iter().enumerate() {
            nervix_primitives::task::consume_budget().await;
            let pending_rows = batch.pending_record_rows();
            if pending_rows.is_empty() {
                continue;
            }
            let bodies = self.bodies(context, batch, pending_rows).await?;
            for PendingRowBody { row_index, body } in bodies {
                let position = EmitterRecordPosition {
                    batch_index,
                    row_index,
                };
                let body = match body {
                    Ok(body) => body,
                    Err(error) => {
                        rejected.push(RejectedEmitterRecord::message(
                            position,
                            RejectedErrorClass::Codec,
                            format!(
                                "emitter '{}' failed to encode record: {error:#}",
                                context.emitter.as_str()
                            ),
                        ));
                        continue;
                    }
                };
                prepared.push(PreparedPayload {
                    members: vec![position],
                    occurred_at: batch.execution_now(),
                    content: PreparedHttpRequest {
                        fields: batch.http_request(row_index)?.clone(),
                        body,
                    },
                });
            }
        }
        finish_rejected_records(context, batches, rejected, MessageErrorOperation::Encode).await?;
        Ok(prepared)
    }

    /// The body of each of `pending_rows` of `batch`: the codec's bytes, or no content.
    async fn bodies(
        &self,
        context: &EmitterConnectorContext,
        batch: &EmitterPublishBatch,
        pending_rows: Vec<usize>,
    ) -> EmitterRuntimeResult<Vec<PendingRowBody>> {
        let codec = match self {
            Self::Encoded(codec) => codec,
            Self::Absent => {
                let mut bodies = Vec::with_capacity(pending_rows.len());
                for row_index in pending_rows {
                    bodies.push(PendingRowBody {
                        row_index,
                        body: Ok(None),
                    });
                }
                return Ok(bodies);
            }
        };
        let acks = batch.merged_acks();
        let payloads = context
            .remote_ack_timing
            .keep_alive_while(
                &acks,
                encode_pending_broker_payloads(codec.clone(), context, batch, pending_rows),
            )
            .await?;
        let mut bodies = Vec::with_capacity(payloads.len());
        for PendingRowPayload { row_index, payload } in payloads {
            let body = match payload {
                Ok(payload) => Ok(Some(payload)),
                Err(error) => Err(error),
            };
            bodies.push(PendingRowBody { row_index, body });
        }
        Ok(bodies)
    }
}

/// The body one pending row's request carries, or why the codec could not encode it.
struct PendingRowBody {
    row_index: usize,
    body: Result<Option<Vec<u8>>, Report<CodecError>>,
}

#[async_trait]
impl EmitterConnector for PreparedRequestEmitter {
    fn lifecycle(&self) -> &dyn EmitterLifecycle {
        &*self.connector
    }

    fn lifecycle_mut(&mut self) -> &mut dyn EmitterLifecycle {
        &mut *self.connector
    }

    /// Prepares a request for every row no retained request carries yet, and sends every retained
    /// request: the ones earlier attempts prepared and the emitter left unanswered, exactly as they
    /// were first sent, followed by the ones prepared now.
    ///
    /// Each request is a write of its own, whose response resolves its row before the next request
    /// is sent: a delivered row is no longer held by a publish that is cut later, and a rejected one
    /// has followed the emitter's error arms. The first request whose outcome is unknown ends the
    /// publication, with every request behind it.
    async fn publish_batches(
        &mut self,
        context: &EmitterConnectorContext,
        publication: EmitterPublication<'_>,
    ) -> EmitterRuntimeResult<()> {
        let EmitterPublication {
            batches, requests, ..
        } = publication;
        let prepared = self.body.prepare_pending(context, batches).await?;
        for request in prepared {
            let messages = request.members.len().arch_into();
            let bytes = request.content.prepared_bytes().arch_into();
            requests.retain(request, batches)?;
            context.interactions.record_payload(messages, bytes, bytes);
        }
        while let Some(PreparedWrite { records, payloads }) = requests.next_payload_write() {
            nervix_primitives::task::consume_budget().await;
            let request_count = records.len();
            let outcome = self.connector.publish(records).await;
            let outcome =
                context.received_outcome(self.connector.kind().connector(), request_count, outcome);
            requests
                .answers(batches, payloads, outcome, context.lost_in_flight)?
                .apply(context, batches, DeliveredAcknowledgements::Host)
                .await?;
        }
        Ok(())
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use futures_util::FutureExt as _;
    use nervix_connector::{
        EmitterFinish, EmitterFinishResult, EmitterHttpRequest, EmitterRecordId, PerRecordOutcome,
        RejectedEmitterMember,
    };
    use nervix_connector_fake::{
        FakeEmitter, HttpContent as SentRequest, HttpRequests, PublishAnswer as Answer,
    };
    use nervix_models::{
        CodecWireFormat, CreateCodec, CreateWireSchema, HttpApplicationHeaders, HttpBodyMode,
        HttpHeaderName, HttpHeaderValue, HttpMethod, HttpOrigin, JsonType, ResolvedCodecWireFormat,
        WireSchemaField,
    };

    use super::*;
    use crate::{
        runtime::{
            emitter_retry::EmitterGiveUp,
            test_fixtures::{emitter_context, input_schema, named},
        },
        runtime_schema::compile_codec,
    };

    fn json_codec() -> Arc<CompiledCodec> {
        let wire = CreateWireSchema {
            labels: Default::default(),
            name: named("input_wire"),
            strictness: Default::default(),
            fields: vec![WireSchemaField {
                name: named("value"),
                ty: JsonType::Integer,
                optional: false,
            }],
        };
        let model = CreateCodec {
            labels: Default::default(),
            name: named("input_codec"),
            wire_format: CodecWireFormat::Json {
                wire_schema: wire.name.clone(),
            },
            schema: named("emitter_input"),
            encoding_rules: Vec::new(),
        };
        compile_codec(
            &model,
            input_schema(),
            ResolvedCodecWireFormat::Json((&wire).into()),
        )
        .expect("the test codec and Arrow schema both define one required integer field")
    }

    fn request_fields(method: &str, path: &str, key: &str) -> HttpRequestFields {
        let origin = HttpOrigin::parse("https://api.example.com")
            .expect("the test origin has an HTTPS scheme and a host");
        let mut headers = HttpApplicationHeaders::default();
        headers
            .insert(
                HttpHeaderName::parse("Idempotency-Key").expect("a valid field name"),
                HttpHeaderValue::parse(key).expect("a valid field value"),
            )
            .expect("one short header is within the envelope");
        HttpRequestFields {
            method: HttpMethod::parse(method, HttpBodyMode::WithoutBody)
                .expect("the test method is a valid token"),
            target: origin
                .target(path)
                .expect("the test target is origin-relative"),
            headers,
        }
    }

    /// One buffered batch whose rows carry `values`, each with an acknowledgement root and the
    /// request fields `/events/<value>` with an idempotency key of its own.
    fn batch(values: &[i64]) -> (EmitterPublishBatch, Vec<AckCompletion>) {
        batch_admitted(values, |requests, _| {
            AdmittedHttpRequests::published(requests)
        })
    }

    /// The same batch, admitted with the requests `admit` builds from its request fields and its
    /// published rows.
    fn batch_admitted(
        values: &[i64],
        admit: impl FnOnce(Vec<HttpRequestFields>, &RelayRecordBatch) -> AdmittedHttpRequests,
    ) -> (EmitterPublishBatch, Vec<AckCompletion>) {
        let mut messages = Vec::with_capacity(values.len());
        let mut completions = Vec::with_capacity(values.len());
        let mut requests = Vec::with_capacity(values.len());
        for value in values {
            let (acks, completion) = AckSet::root();
            messages.push(RelayMessage {
                key: None,
                record: test_runtime_row([("value".to_string(), RuntimeValue::I64(*value))]),
                acks,
            });
            completions.push(completion);
            requests.push(request_fields(
                "POST",
                &format!("/events/{value}"),
                &format!("key-{value}"),
            ));
        }
        let batch = RelayRecordBatch::from_messages(input_schema(), messages)
            .expect("the test rows match the emitter input schema");
        let admitted = admit(requests, &batch);
        let batch = EmitterPublishBatch::from_batch(batch, Timestamp::from_unix_nanos(100))
            .with_http_requests(admitted)
            .expect("one request for each row");
        (batch, completions)
    }

    fn publication<'a>(
        batches: &'a mut [EmitterPublishBatch],
        requests: &'a mut PreparedPayloads<PreparedHttpRequest>,
        payloads: &'a mut PreparedPayloads<EncodedPayload>,
        row_requests: &'a mut PreparedPayloads<RowRequestBody>,
        client_payloads: &'a mut PreparedPayloads<super::emitter_client::ClientPayload>,
    ) -> EmitterPublication<'a> {
        EmitterPublication {
            batches,
            payloads,
            client_payloads,
            requests,
            row_requests,
        }
    }

    #[nervix_primitives::test]
    async fn a_retry_resends_the_prepared_requests_unchanged_before_preparing_new_rows() {
        let context = emitter_context();
        let publisher = FakeEmitter::<HttpRequests>::new([
            Answer::Fail,
            Answer::ConfirmAll,
            Answer::ConfirmAll,
            Answer::ConfirmAll,
        ]);
        let writes = publisher.observations();
        let mut connector = PreparedRequestEmitter::new(
            Box::new(publisher),
            HttpRequestBody::Encoded(json_codec()),
        );
        let (first, first_completions) = batch(&[1, 2]);
        let mut batches = vec![first];
        let mut requests = PreparedPayloads::default();
        let mut payloads = PreparedPayloads::default();

        let lost = connector
            .publish_batches(
                &context,
                publication(
                    &mut batches,
                    &mut requests,
                    &mut payloads,
                    &mut PreparedPayloads::default(),
                    &mut PreparedPayloads::default(),
                ),
            )
            .await
            .expect_err("a lost response leaves its requests unresolved");
        assert!(emitter_publish_error_is_retryable(&lost));
        assert!(batches[0].pending_record_rows().is_empty());

        // A batch buffered after the lost write is prepared after the requests it retained.
        let (second, second_completions) = batch(&[3]);
        batches.push(second);
        connector
            .publish_batches(
                &context,
                publication(
                    &mut batches,
                    &mut requests,
                    &mut payloads,
                    &mut PreparedPayloads::default(),
                    &mut PreparedPayloads::default(),
                ),
            )
            .await
            .expect("the retry is delivered");

        let sent = |value: i64| SentRequest {
            method: "POST".to_string(),
            target: format!("/events/{value}"),
            headers: vec![("idempotency-key".to_string(), format!("key-{value}"))],
            body: Some(format!(r#"{{"value":{value}}}"#).into_bytes()),
        };
        assert_eq!(
            writes.lock().contents(),
            vec![vec![sent(1)], vec![sent(1)], vec![sent(2)], vec![sent(3)]],
            "each request is sent alone, and the one that failed before everything behind it"
        );
        assert!(requests.is_empty());
        assert!(
            payloads.is_empty(),
            "an HTTP emitter retains no batch payload"
        );
        for completion in first_completions.into_iter().chain(second_completions) {
            assert_eq!(completion.wait().await, AckOutcome::Ack);
        }
    }

    #[nervix_primitives::test]
    async fn a_bodyless_request_carries_no_content_and_a_rejection_resolves_only_its_row() {
        let context = emitter_context();
        let publisher = FakeEmitter::<HttpRequests>::new([Answer::RejectFirst, Answer::ConfirmAll]);
        let writes = publisher.observations();
        let mut connector =
            PreparedRequestEmitter::new(Box::new(publisher), HttpRequestBody::Absent);
        let (only, completions) = batch(&[7, 8]);
        let mut batches = vec![only];
        let mut requests = PreparedPayloads::default();
        let mut payloads = PreparedPayloads::default();

        connector
            .publish_batches(
                &context,
                publication(
                    &mut batches,
                    &mut requests,
                    &mut payloads,
                    &mut PreparedPayloads::default(),
                    &mut PreparedPayloads::default(),
                ),
            )
            .await
            .expect("a rejection resolves its row and the other row is delivered");

        let written = writes.lock().contents();
        let [refused, accepted] = written.as_slice() else {
            panic!("each request is sent alone");
        };
        for write in [refused, accepted] {
            let [request] = write.as_slice() else {
                panic!("each request is sent alone");
            };
            assert!(request.body.is_none());
        }
        assert_eq!(batches[0].resolved_rows(), vec![true, true]);
        assert!(requests.is_empty());
        let [rejected, delivered] = completions.try_into().expect("the batch has two rows");
        assert_eq!(delivered.wait().await, AckOutcome::Ack);
        // The rejected row's message error is logged, which does not acknowledge its source.
        assert!(matches!(rejected.wait().await, AckOutcome::NoAck(_)));
    }

    /// Publishes `batches` through `connector`, with the requests earlier attempts retained.
    async fn publish(
        connector: &mut PreparedRequestEmitter,
        context: &EmitterConnectorContext,
        batches: &mut [EmitterPublishBatch],
        requests: &mut PreparedPayloads<PreparedHttpRequest>,
    ) -> EmitterRuntimeResult<()> {
        connector
            .publish_batches(
                context,
                publication(
                    batches,
                    requests,
                    &mut PreparedPayloads::default(),
                    &mut PreparedPayloads::default(),
                    &mut PreparedPayloads::default(),
                ),
            )
            .await
    }

    /// A connector that answers its requests as `answer` says, which is told how many it was sent
    /// before each one. It never answers a request `answer` has no answer for.
    struct AnsweringConnector<F> {
        sent: usize,
        answer: F,
    }

    #[async_trait]
    impl<F> EmitterLifecycle for AnsweringConnector<F>
    where
        F: FnMut(usize, EmitterRecordId) -> Option<PerRecordOutcome<EmitterRecordId>> + Send,
    {
        fn kind(&self) -> nervix_models::EmitterEntityKind {
            nervix_models::EmitterEntityKind::Http(nervix_models::HttpEmitterEntity::Request)
        }

        async fn finish(&mut self, _deadline: Instant) -> EmitterFinishResult {
            Ok(EmitterFinish::NothingHeld)
        }
    }

    #[async_trait]
    impl<F> HttpRequestEmitter for AnsweringConnector<F>
    where
        F: FnMut(usize, EmitterRecordId) -> Option<PerRecordOutcome<EmitterRecordId>> + Send,
    {
        async fn publish(
            &mut self,
            requests: Vec<EmitterHttpRequest>,
        ) -> PerRecordOutcome<EmitterRecordId> {
            let [request] = requests.as_slice() else {
                panic!("the host hands over one request at a time");
            };
            let answer = (self.answer)(self.sent, request.id);
            self.sent += 1;
            match answer {
                Some(outcome) => outcome,
                None => std::future::pending().await,
            }
        }
    }

    fn answering<F>(answer: F) -> PreparedRequestEmitter
    where
        F: FnMut(usize, EmitterRecordId) -> Option<PerRecordOutcome<EmitterRecordId>>
            + Send
            + 'static,
    {
        PreparedRequestEmitter::new(
            Box::new(AnsweringConnector { sent: 0, answer }),
            HttpRequestBody::Absent,
        )
    }

    fn delivered(id: EmitterRecordId) -> PerRecordOutcome<EmitterRecordId> {
        let mut outcome = PerRecordOutcome::with_capacity(1);
        outcome.deliver(id);
        outcome
    }

    /// The response that confirms a request delivers its row while the next request waits for its
    /// own: the source hears it at once, and a publish cut later holds that row no longer.
    #[nervix_primitives::test]
    async fn a_response_delivers_its_row_before_the_next_request_is_answered() {
        let context = emitter_context();
        let mut connector = answering(|sent, id| match sent {
            0 => Some(delivered(id)),
            _ => None,
        });
        let held_messages = Arc::new(EmitterHeldMessages::default());
        let mut buffer = EmitterBatchBuffer::new(
            &context,
            &FlushPolicy::Immediate,
            Arc::new(EmitterBufferedMessages::new(held_messages.clone())),
        );
        let (held, completions) = batch(&[1, 2, 3]);
        buffer
            .retain_without_cadence(held)
            .expect("the fixture buffer has an initialized immediate flush policy");
        let [first, mut second, third] =
            <[AckCompletion; 3]>::try_from(completions).expect("the batch has three rows");

        {
            let mut publication =
                Box::pin(connector.publish_batches(&context, buffer.publication_mut()));
            let outcome = nervix_primitives::select! {
                biased;
                _ = &mut publication => panic!("the second request is never answered"),
                outcome = first.wait() => outcome,
            };
            assert_eq!(outcome, AckOutcome::Ack);
            assert_eq!(held_messages.undelivered(), 2, "what a stop now reports");
            assert_eq!(held_messages.held(), 3, "the batch is not finished");
            assert!(
                second.wait_for_progress().now_or_never().is_none(),
                "the second request is not answered"
            );
        }

        assert_eq!(
            buffer.pending()[0].resolved_rows(),
            vec![true, false, false],
            "the cut publish left the requests without an answer"
        );
        assert_eq!(held_messages.undelivered(), 2);
        assert_eq!(buffer.release_as_done(), 2, "a drop counts the same rows");
        assert_eq!(held_messages.undelivered(), 0);
        assert_eq!(second.wait().await, AckOutcome::Ack);
        assert_eq!(third.wait().await, AckOutcome::Ack);
    }

    /// A request whose outcome is unknown ends the publication with every request behind it, and
    /// the rows answered before it stay resolved: the delivered one is never sent again, and the
    /// message error of the rejected one is handled.
    #[nervix_primitives::test]
    async fn an_unknown_outcome_ends_the_publication_and_keeps_what_was_answered_before_it() {
        let context = emitter_context();
        let publisher = FakeEmitter::<HttpRequests>::new([
            Answer::ConfirmAll,
            Answer::RejectFirst,
            Answer::Fail,
            Answer::ConfirmAll,
            Answer::ConfirmAll,
        ]);
        let writes = publisher.observations();
        let mut connector =
            PreparedRequestEmitter::new(Box::new(publisher), HttpRequestBody::Absent);
        let (only, completions) = batch(&[1, 2, 3, 4]);
        let mut batches = vec![only];
        let mut requests = PreparedPayloads::default();

        let lost = publish(&mut connector, &context, &mut batches, &mut requests)
            .await
            .expect_err("the third request's outcome is unknown");
        assert!(emitter_publish_error_is_retryable(&lost));
        assert_eq!(
            batches[0].resolved_rows(),
            vec![true, true, false, false],
            "the rows answered before it are resolved"
        );

        publish(&mut connector, &context, &mut batches, &mut requests)
            .await
            .expect("the retry is delivered");
        assert!(requests.is_empty());
        let mut sent = Vec::new();
        for write in writes.lock().contents() {
            for request in write {
                sent.push(request.target);
            }
        }
        assert_eq!(
            sent,
            [
                "/events/1",
                "/events/2",
                "/events/3",
                "/events/3",
                "/events/4"
            ]
        );
        let [first, second, third, fourth] =
            <[AckCompletion; 4]>::try_from(completions).expect("the batch has four rows");
        assert_eq!(first.wait().await, AckOutcome::Ack);
        assert!(matches!(second.wait().await, AckOutcome::NoAck(_)));
        assert_eq!(third.wait().await, AckOutcome::Ack);
        assert_eq!(fourth.wait().await, AckOutcome::Ack);
    }

    /// An answer that breaks the contract fails the attempt without a retry, and leaves the rows
    /// answered before it as they were answered.
    #[nervix_primitives::test]
    async fn an_answer_for_another_request_fails_the_attempt_and_undoes_no_earlier_answer() {
        let context = emitter_context();
        let mut connector = answering(|sent, id| match sent {
            0 => {
                let mut outcome = PerRecordOutcome::empty();
                outcome.reject(RejectedEmitterMember::external(
                    id,
                    Timestamp::from_unix_nanos(100),
                    "refused".to_string(),
                    None,
                ));
                Some(outcome)
            }
            1 => Some(delivered(id)),
            _ => Some(delivered(EmitterRecordId::new(7))),
        });
        let (only, _completions) = batch(&[1, 2, 3]);
        let mut batches = vec![only];
        let mut requests = PreparedPayloads::default();

        let violation = publish(&mut connector, &context, &mut batches, &mut requests)
            .await
            .expect_err("the third answer names a request the write did not carry");

        assert_eq!(
            *violation.current_context(),
            EmitterRuntimeError::UnknownEmitterRecord {
                record: 7,
                records: 1,
            }
        );
        assert!(!emitter_publish_error_is_retryable(&violation));
        assert_eq!(batches[0].resolved_rows(), vec![true, true, false]);
    }

    /// What a flush of `batch`, whose first request the endpoint refuses and whose second it
    /// delivers, reports as sent through an HTTP emitter whose requests carry `body`.
    async fn sent_by_a_flush_refusing_the_first(
        body: HttpRequestBody,
        batch: EmitterPublishBatch,
    ) -> Option<PublishReport> {
        let context = emitter_context();
        let fault_injection = ConfiguredFaultInjection::default();
        let mut backoff = RuntimeReconnectBackoff::default();
        let (_shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let (_stop_tx, mut stop_rx) = watch::channel(None);
        let mut give_up = EmitterGiveUp::new(None);
        let mut control = EmitterPublishControl {
            fault_injection: &fault_injection,
            shutdown_rx: &mut shutdown_rx,
            stop_rx: &mut stop_rx,
            backoff: &mut backoff,
            give_up: &mut give_up,
        };
        let mut connector = EmitterConnectorState::opened(Box::new(PreparedRequestEmitter::new(
            Box::new(FakeEmitter::<HttpRequests>::new([
                Answer::RejectFirst,
                Answer::ConfirmAll,
            ])),
            body,
        )));
        let mut buffer = EmitterBatchBuffer::default();
        buffer.set_flush_policy(RuntimeFlushPolicy::Immediate {
            minimum: nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
        });
        buffer
            .push(&context, batch)
            .expect("the configured buffer takes the batch");
        connector
            .flush_all(
                "HTTP",
                &context,
                &mut control,
                &mut buffer,
                crate::runtime::emitter_publishing::EmitterPublishAttemptKind::Initial,
            )
            .await
            .expect("the flush resolves both requests")
    }

    #[nervix_primitives::test]
    async fn a_flush_sends_its_delivered_request_once_and_counts_only_a_codec_body_as_payload() {
        let (bodyless, _completions) = batch(&[7, 8]);
        let sent = sent_by_a_flush_refusing_the_first(HttpRequestBody::Absent, bodyless)
            .await
            .expect("the second request was delivered");
        assert_eq!(sent.messages, 1, "the refused request is not sent");
        assert_eq!(sent.bytes, 0, "a request without a body carries no payload");

        let (encoded, _completions) = batch_admitted(&[7, 8], |requests, _| {
            AdmittedHttpRequests::encoded(requests)
        });
        let sent =
            sent_by_a_flush_refusing_the_first(HttpRequestBody::Encoded(json_codec()), encoded)
                .await
                .expect("the second request was delivered");
        assert_eq!(sent.messages, 1, "the refused request is not sent");
        let (delivered_alone, _completions) = batch(&[8]);
        assert_eq!(
            sent.bytes,
            delivered_alone.relay_batch().estimated_bytes(),
            "only the delivered record counts, without its method, target or headers"
        );
    }

    #[test]
    fn a_row_without_request_fields_cannot_be_published() {
        let (with_fields, _completions) = batch(&[1]);
        assert!(with_fields.http_request(0).is_ok());
        let error = with_fields
            .http_request(1)
            .expect_err("row 1 is outside the batch");
        assert_eq!(
            *error.current_context(),
            EmitterRuntimeError::MissingHttpRequest { row: 1 }
        );

        let without_fields = EmitterPublishBatch::from_batch(
            crate::runtime::test_fixtures::input_batch(),
            Timestamp::from_unix_nanos(100),
        );
        let error = without_fields
            .http_request(0)
            .expect_err("a batch of another emitter carries no request fields");
        assert_eq!(
            *error.current_context(),
            EmitterRuntimeError::MissingHttpRequest { row: 0 }
        );
        let Err(error) =
            without_fields.with_http_requests(AdmittedHttpRequests::published(Vec::new()))
        else {
            panic!("every row needs its request fields");
        };
        assert_eq!(
            *error.current_context(),
            EmitterRuntimeError::HttpRequestCountMismatch {
                request_count: 0,
                row_count: 1,
            }
        );
    }
}
