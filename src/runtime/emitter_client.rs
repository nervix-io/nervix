//! Arrow output preparation for native client emitters.
//!
//! Layer: data plane.
//! - **Owns.** Packing one source relay and branch at a time into exact-schema Arrow IPC,
//!   retaining prepared bytes and source members, and applying application ACKs or rejections.
//! - **Depends on.** The emitter host's prepared-payload contract and client delivery owner.
//! - **Must not know.** Session transport, cluster routing, Plexus text, or an external connector.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "emitter client setup resolves the configured driver and retained pool"
    )
)]

use arrow_array::{RecordBatch, UInt64Array};
use arrow_ipc::writer::StreamWriter;
use async_trait::async_trait;
use bytes::Bytes;
use error_stack::Report;
use futures_util::{future::Either, stream::FuturesUnordered};
use nervix_connector::{
    EmitterFinish, EmitterFinishResult, EmitterLifecycle, EmitterRecordId, EmitterRecordPosition,
    EmitterWriteError, RejectedEmitterMember,
};
use nervix_models::{EmitterBatchPolicy, MessageErrorOperation, Timestamp};
use nervix_primitives::{stream, time::uuid_v7};

use super::{
    internal_batch_payloads::{PreparedContent, PreparedPayload, RetainedContent},
    *,
};

/// What one native delivery retains across infrastructure retries.
#[derive(Debug)]
pub(super) struct ClientPayload {
    pub(super) payload: ClientEmitterPayload,
}

impl RetainedContent for ClientPayload {
    fn prepared_bytes(&self) -> usize {
        self.payload.body.len()
    }

    fn copied_bytes(&self) -> usize {
        // The consumer reads the retained body itself.
        0
    }
}

impl PreparedContent for ClientPayload {
    type Written = ClientEmitterPayload;

    fn written(&self, _index: usize, _occurred_at: Timestamp) -> Self::Written {
        self.payload.clone()
    }
}

pub(super) struct ClientConsumerConnector {
    endpoint: Arc<ClientEmitterEndpoint>,
    runtime: Runtime,
    key: DomainNodeRef,
    output_schema: Arc<CompiledSchema>,
    batch: EmitterBatchPolicy,
}

impl nervix_connector::ConnectorDeclarations for ClientConsumerConnector {
    const DEFINED_NAMES: nervix_connector::ConnectorDefinedNames =
        nervix_models::defined_names(nervix_models::ConnectorKind::Client);
}

impl ClientConsumerConnector {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "installation publishes one concrete client-emitter endpoint lifetime"
        )
    )]
    pub(super) fn new(
        context: &EmitterConnectorContext,
        plan: &ClientConsumerEmitterPlan,
        output_schema: Arc<CompiledSchema>,
        retry: nervix_connector::ParsedRetryPolicy,
        give_up_after: Option<Duration>,
    ) -> Self {
        let key = DomainNodeRef::node_in(
            context.domain.clone(),
            ModelKind::Emitter,
            context.emitter.clone(),
        );
        let fields = output_schema.declared_fields();
        let max_bytes = plan.batch.max_size.bytes().get();
        let max_rows = plan.batch.max_messages.get().get();
        let endpoint = Arc::new(ClientEmitterEndpoint::of_emitter(
            &context.domain,
            &context.emitter,
            ClientEmitterDescription {
                fields,
                maximum_payload_bytes: max_bytes,
                maximum_payload_rows: max_rows,
                window: plan.window,
                ack_timeout: plan.ack_timeout,
                retry_backoff: retry.backoff,
                retry_max_backoff: retry.max_backoff,
                give_up_after,
            },
            context
                .runtime
                .inner
                .metrics
                .client_emitter_series(&context.domain, &context.emitter),
            context.clock.clone(),
        ));
        let replaced = context
            .runtime
            .inner
            .client_emitters
            .insert(key.clone(), endpoint.clone());
        info!(
            domain = context.domain.as_str(),
            emitter = context.emitter.as_str(),
            replaced = replaced.is_some(),
            "started client emitter endpoint"
        );
        if let Some(previous) = replaced {
            previous.replace();
        }
        // A consumer opened from now on reaches the endpoint inserted above.
        context
            .runtime
            .inner
            .client_endpoint_starts
            .send_replace(());
        Self {
            endpoint,
            runtime: context.runtime.clone(),
            key,
            output_schema,
            batch: plan.batch,
        }
    }

    /// Writes `rows` of `source` as the one canonical Arrow IPC stream a delivery carries: the
    /// schema message of `output_schema`, one record batch of those rows in the order given, and
    /// the end-of-stream marker. It reads nothing but its arguments, so the stream a consumer
    /// decodes is a function of the emitter's output schema and the rows alone.
    fn encode_rows(
        output_schema: &CompiledSchema,
        source: &RecordBatch,
        rows: &[usize],
    ) -> EmitterRuntimeResult<Bytes> {
        let indices = UInt64Array::from(
            rows.iter()
                .map(|row| u64::try_from(*row).assured("an in-memory row index fits in u64"))
                .collect::<Vec<_>>(),
        );
        let columns = source
            .columns()
            .iter()
            .map(|column| take_arrow_array(column.as_ref(), &indices, None))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| emitter_report(EmitterRuntimeError::EncodeBatch, error))?;
        let selected = RecordBatch::try_new(output_schema.arrow_schema(), columns)
            .map_err(|error| emitter_report(EmitterRuntimeError::EncodeBatch, error))?;
        let mut body = Vec::new();
        {
            let mut writer = StreamWriter::try_new(&mut body, &output_schema.arrow_schema())
                .map_err(|error| emitter_report(EmitterRuntimeError::EncodeBatch, error))?;
            StreamWriter::write(&mut writer, &selected)
                .map_err(|error| emitter_report(EmitterRuntimeError::EncodeBatch, error))?;
            writer
                .finish()
                .map_err(|error| emitter_report(EmitterRuntimeError::EncodeBatch, error))?;
        }
        Ok(Bytes::from(body))
    }

    /// Packs each carrier without crossing its source relay or branch boundary. A candidate that
    /// exceeds the IPC byte bound is halved; one oversized row follows the error arms.
    fn prepare(
        &self,
        context: &EmitterConnectorContext,
        batches: &[EmitterPublishBatch],
    ) -> EmitterRuntimeResult<(
        Vec<PreparedPayload<ClientPayload>>,
        Vec<RejectedEmitterRecord>,
    )> {
        let mut prepared = Vec::new();
        let mut rejected = Vec::new();
        let max_rows = usize::try_from(self.batch.max_messages.get().get())
            .assured("client batch maximum is at most 65536");
        let max_bytes = self.batch.max_size.bytes().get();
        for (batch_index, batch) in batches.iter().enumerate() {
            let pending = batch.pending_record_rows();
            let mut next = 0;
            while next < pending.len() {
                let first_row = pending[next];
                let branch = batch.relay_batch().keys.get(first_row).ok_or_else(|| {
                    emitter_report(
                        EmitterRuntimeError::EncodeBatch,
                        "client emitter row has no branch identity",
                    )
                })?;
                let mut end = next + 1;
                while end - next < max_rows
                    && end < pending.len()
                    && batch.relay_batch().keys.get(pending[end]) == Some(branch)
                {
                    end += 1;
                }
                let (rows, body) = loop {
                    let rows = &pending[next..end];
                    let source = batch.relay_batch().batch.batch();
                    let body = Self::encode_rows(&self.output_schema, source, rows)?;
                    if u64::try_from(body.len())
                        .assured("an in-memory IPC payload length fits in u64")
                        <= max_bytes
                    {
                        break (rows, body);
                    }
                    if rows.len() == 1 {
                        let position = EmitterRecordPosition {
                            batch_index,
                            row_index: first_row,
                        };
                        rejected.push(RejectedEmitterRecord::structured(
                            position,
                            RejectedEmitterMember::oversize(
                                position,
                                batch.execution_now(),
                                format!("client output row exceeds {} IPC bytes", max_bytes),
                            )
                            .error,
                        ));
                        next += 1;
                        break (&pending[0..0], Bytes::new());
                    }
                    context.interactions.record_splits(1);
                    end = next + rows.len().div_ceil(2);
                };
                if rows.is_empty() {
                    continue;
                }
                let payload = ClientEmitterPayload {
                    identity: uuid_v7(),
                    source: batch.source_relay().clone(),
                    branch: branch.clone(),
                    body,
                    members: rows.len(),
                    execution_now: batch.execution_now(),
                };
                prepared.push(PreparedPayload {
                    members: rows
                        .iter()
                        .map(|row_index| EmitterRecordPosition {
                            batch_index,
                            row_index: *row_index,
                        })
                        .collect(),
                    occurred_at: batch.execution_now(),
                    content: ClientPayload { payload },
                });
                next = end;
            }
        }
        Ok((prepared, rejected))
    }
}

impl Drop for ClientConsumerConnector {
    fn drop(&mut self) {
        if self
            .runtime
            .inner
            .client_emitters
            .remove_if(&self.key, |_, current| Arc::ptr_eq(current, &self.endpoint))
            .is_some()
        {
            info!(
                domain = self.key.domain.as_str(),
                emitter = self.key.identifier().as_str(),
                "ended client emitter endpoint"
            );
            self.endpoint.end();
        }
    }
}

#[async_trait]
impl EmitterLifecycle for ClientConsumerConnector {
    fn kind(&self) -> nervix_models::EmitterEntityKind {
        nervix_models::EmitterEntityKind::Client(nervix_models::ClientEmitterEntity::Consumer)
    }

    /// A batch is delivered only on its consumer's application ACK, and the batches still waiting
    /// for one are the host's retained payloads, not a client's, so nothing is left to send.
    async fn finish(&mut self, _deadline: Instant) -> EmitterFinishResult {
        Ok(EmitterFinish::NothingHeld)
    }
}

#[async_trait]
impl EmitterConnector for ClientConsumerConnector {
    fn lifecycle(&self) -> &dyn EmitterLifecycle {
        self
    }
    fn lifecycle_mut(&mut self) -> &mut dyn EmitterLifecycle {
        self
    }

    async fn publish_batches(
        &mut self,
        context: &EmitterConnectorContext,
        publication: EmitterPublication<'_>,
    ) -> EmitterRuntimeResult<()> {
        let EmitterPublication {
            batches,
            client_payloads,
            ..
        } = publication;
        let (prepared, rejected) = self.prepare(context, batches)?;
        for payload in prepared {
            let messages = payload.members.len().arch_into();
            let bytes = payload.content.prepared_bytes().arch_into();
            client_payloads.retain(payload, batches)?;
            context.interactions.record_payload(messages, bytes, bytes);
        }
        finish_rejected_records(context, batches, rejected, MessageErrorOperation::Encode).await?;
        if client_payloads.is_empty() {
            return Ok(());
        }
        let write = client_payloads.next_write();
        let one_payload = write.records.len() == 1;
        let deliveries = write
            .records
            .into_iter()
            .enumerate()
            .map(|(index, payload)| {
                let endpoint = self.endpoint.clone();
                async move {
                    (
                        EmitterRecordId::new(index),
                        payload.execution_now,
                        endpoint.publish(payload).await,
                    )
                }
            });
        // An answer belongs to one delivery. Apply it before waiting for other consumers or
        // deliveries, so an enforced stop cannot hide an acknowledgement already in hand.
        let mut results = std::pin::pin!(if one_payload {
            Either::Left(stream::iter(deliveries).then(std::convert::identity))
        } else {
            Either::Right(deliveries.collect::<FuturesUnordered<_>>())
        });
        // A failed delivery names this emitter's connector, as the vocabulary displays it.
        let connector = self.kind().connector().keyword();
        let mut last_failure = None;
        while let Some((id, occurred_at, result)) = results.next().await {
            let failure = match result {
                Ok(ClientEmitterResult::Acknowledged) => {
                    client_payloads.confirm_written(batches, &write.payloads, id)?;
                    continue;
                }
                Ok(ClientEmitterResult::Rejected(reason)) => {
                    // A consumer refuses a delivery with a reason of its own text and no code.
                    let answer = RejectedEmitterMember::external(id, occurred_at, reason, None);
                    let mut rejected = Vec::new();
                    client_payloads.reject_written(
                        batches,
                        &write.payloads,
                        answer,
                        &mut rejected,
                    )?;
                    finish_rejected_records(
                        context,
                        batches,
                        rejected,
                        MessageErrorOperation::Publish,
                    )
                    .await?;
                    continue;
                }
                // The delivery owner retries a delivery by itself and measured the emitter's
                // GIVE UP AFTER from its first failed attempt, so the emitter gives the payload's
                // batches up rather than retrying it once more.
                Ok(ClientEmitterResult::GivenUp(latest)) => {
                    client_payloads.give_up_written(batches, &write.payloads, id)?;
                    Report::new(EmitterWriteError::Publish { connector })
                        .attach_printable(latest.to_string())
                }
                Ok(ClientEmitterResult::Unconsumed) => {
                    Report::new(EmitterWriteError::Publish { connector }).attach_printable(
                        "no consumer was attached to take the delivery while its domain stopped",
                    )
                }
                Err(refusal) => Report::new(EmitterWriteError::Publish { connector })
                    .attach_printable(format!("client delivery unavailable: {refusal:?}")),
            };
            // Preserve the last failure in write order even when deliveries answer out of order.
            if last_failure
                .as_ref()
                .is_none_or(|(index, _)| *index < id.index())
            {
                last_failure = Some((id.index(), failure));
            }
        }
        match last_failure {
            Some((_, error)) => Err(emitter_publish_failure(error)),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
#[path = "emitter_client_properties.rs"]
mod properties;

#[cfg(test)]
#[path = "emitter_client_tests.rs"]
mod tests;
