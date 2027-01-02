//! BigQuery table emitter (`BIGQUERY TABLE`).
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The typed emitter plan, opening the BigQuery transport and the emitter's
//!   authorization, read-only `tables.get` verification under `ClientPlaces`, exact
//!   Arrow-to-proto2 encoding and `< 20 MB` batch packing, FIFO request admission under
//!   `MAX REQUESTS`, a current token for every request under the request's own place,
//!   `AppendRows` confirmation, `updated_schema` settle-then-refresh handling, structured
//!   `row_errors` isolation via `RowWriteAnswer::RowsRefused`, and leaving lost replies
//!   unanswered so the host preserves exact write membership and counts unanswered rows.
//! - **Depends on.** The connector contract (`RowWriteEmitter`), driver-free BigQuery
//!   declarations, vocabulary types, and the private [`crate::authorization`], [`crate::config`],
//!   [`crate::encode`], [`crate::errors`], [`crate::schema`], and [`crate::transport`] modules.
//! - **Must not know.** Models, Plexus syntax, registry state, graph routing, retry cadences, how
//!   a token is obtained or renewed, or another connector implementation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the BigQuery table emitter engine")
)]
#![cfg_attr(
    nervix_lint,
    nervix::input(plans, reason = "the host supplies a validated connector plan")
)]
#![cfg_attr(
    nervix_lint,
    nervix::host_services(
        dns,
        executor,
        metrics,
        pool,
        tls_policy,
        reason = "the BigQuery table emitter resolves hosts through the node DNS resolver, \
                  verifies and sends under the node outward TLS policy and client places, shows \
                  through the node executor what its requests hold, and records prepared payloads \
                  and subdivisions"
    )
)]

use std::{collections::BTreeSet, future::Future};

use arch_into::ArchInto as _;
use arrow_schema::Schema;
use error_stack::{Report, ResultExt as _};
use googleapis_tonic_google_cloud_bigquery_storage_v1::google::cloud::bigquery::storage::v1::{
    AppendRowsResponse, append_rows_response::Response as AppendResponseKind,
};
use meticulous::OptionExt as _;
use nervix_connector::{
    ClientPlaces, ConnectorDeclarations, ConnectorDefinedNames, EmitterConnector, EmitterFinish,
    EmitterFinishResult, EmitterHost, EmitterLifecycle, EmitterOpenError,
    EmitterPayloadMeasurement, EmitterRecordId, EmitterRecordPosition, EmitterRowWrite,
    EmitterRowWriteKey, EmitterStartResult, EmitterWriteError, EmitterWriteResult,
    EntityVerification, EntityVerificationError, HeldLine, MappedEmitterRows, MeasuredRequest,
    MissingExternalEntity, PooledClientLease, PreparedRowWrite, RejectedEmitterMember, RowRequest,
    RowRequestLimits, RowWriteAnswer, RowWriteEmitter, RowWriteOutcome, RowWritePreparation,
};
use nervix_connector_bigquery_declarations::BigQueryDeclarations;
use nervix_models::{
    BIGQUERY_APPEND_REQUEST, BIGQUERY_MAX_APPEND_ROWS_BYTES, BigQueryEmitterEntity,
    BigQueryTableName, ClientConfigEntry, ConnectorKind, ConnectorOutcome, EmitterBatchPolicy,
    EmitterEntityKind, ExternalErrorCode, FieldPath, Timestamp,
};
use nervix_primitives::{
    sync::{OwnedSemaphorePermit, StdArc},
    time::Instant,
};
use thiserror::Error;
use tracing::{debug, trace};

use crate::{
    authorization::Authorization,
    config::BigQuerySettings,
    encode::{EncodedBatchMemory, FirstRequestSizer, encode_row},
    errors::{GrpcFailureClassification, RestStatusError, validate_row_errors},
    schema::CompiledTableSchema,
    transport::{AppendOutcome, BigQueryTransport},
};

const BIGQUERY: ConnectorKind = ConnectorKind::BigQuery;
const MEASURED_REQUEST: &str = "BIGQUERY TABLE append";

/// Validated plan the server hands to [`BigQueryTableEmitter::open`].
pub struct BigQueryTableEmitterConfig {
    pub config: Vec<ClientConfigEntry>,
    pub table: BigQueryTableName,
    pub target_columns: Vec<String>,
    pub mapped_schema: StdArc<Schema>,
    pub batch: EmitterBatchPolicy,
}

#[derive(Debug, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "write failures keep safe classification and never quote row values or secrets"
    )
)]
enum BigQueryAppendFailure {
    #[error("{message}")]
    Classified { message: String },
    #[error("{BIGQUERY} AppendRows returned an empty or malformed rejection response")]
    MalformedRejection,
}

struct PreparedRowSizing {
    position: EmitterRecordPosition,
    occurred_at: Timestamp,
    entry_bytes: u64,
}

struct EncodedRowMeta {
    position: EmitterRecordPosition,
    occurred_at: Timestamp,
}

/// The places the client's `MAX REQUESTS` gives the requests of its emitters on this node.
struct RequestPlaces(Option<PooledClientLease<ClientPlaces>>);

impl RequestPlaces {
    /// Waits for the place of one request, which is free again once the returned permit is
    /// dropped. An emitter takes it before its external I/O starts, signing in included, so
    /// contention never consumes `connect_timeout_ms` or `timeout_ms`.
    async fn acquire(&self) -> Option<OwnedSemaphorePermit> {
        let lease = self.0.as_ref()?;
        let place = lease.checkout(lease.client().acquire()).await;
        Some(place)
    }
}

/// The BigQuery Storage Write API `_default`-stream table emitter.
pub struct BigQueryTableEmitter {
    host: EmitterHost,
    places: RequestPlaces,
    buffer_memory: Option<HeldLine>,
    authorization: Authorization,
    transport: BigQueryTransport,
    table: BigQueryTableName,
    write_stream: String,
    target_columns: Vec<String>,
    mapped_schema: StdArc<Schema>,
    limits: RowRequestLimits,
    compiled_schema: Option<CompiledTableSchema>,
    /// Keys of writes that were already sent to BigQuery without a confirmed or definitive
    /// no-effect answer. A retry failure on any such key leaves the write unanswered so the host
    /// preserves its exact membership instead of re-grouping it.
    uncertain_writes: BTreeSet<EmitterRowWriteKey>,
}

impl BigQueryTableEmitter {
    pub const KIND: EmitterEntityKind = EmitterEntityKind::BigQuery(BigQueryEmitterEntity::Table);

    /// Opens the emitter locally without performing any network I/O: parses configuration, reads
    /// the mounted confidential token file on the bounded executor or takes the client's shared
    /// sign-in, prepares REST/gRPC transports under node DNS and outward TLS policy, and resolves
    /// host recorders.
    pub async fn open(
        plan: BigQueryTableEmitterConfig,
        host: EmitterHost,
    ) -> EmitterStartResult<Self> {
        let settings = BigQuerySettings::parse(&plan.config)?;
        Self::open_with(settings, plan, host).await
    }

    /// Opens the emitter with the `settings` its plan's client configuration was parsed into.
    async fn open_with(
        settings: BigQuerySettings,
        plan: BigQueryTableEmitterConfig,
        host: EmitterHost,
    ) -> EmitterStartResult<Self> {
        let BigQueryTableEmitterConfig {
            config,
            table,
            target_columns,
            mapped_schema,
            batch,
        } = plan;
        let dns = host.dns().change_context(EmitterOpenError::Initialize {
            connector: BIGQUERY.keyword(),
        })?;
        let authorization = Authorization::open(&settings.sign_in, &host).await?;
        let transport = BigQueryTransport::new(settings, &config, dns, &host.tls_policy())?;
        let write_stream = transport.default_stream_name(table.as_str());
        let limits =
            RowRequestLimits::from(batch).with_native_bytes(BIGQUERY_MAX_APPEND_ROWS_BYTES);
        let places = RequestPlaces(host.client_places());
        let buffer_memory = host.held_buffer_line(BIGQUERY_APPEND_REQUEST);

        Ok(Self {
            host,
            places,
            buffer_memory,
            authorization,
            transport,
            table,
            write_stream,
            target_columns,
            mapped_schema,
            limits,
            compiled_schema: None,
            uncertain_writes: BTreeSet::new(),
        })
    }

    async fn verify_table_schema(&mut self) -> error_stack::Result<(), EntityVerificationError> {
        let table = self.table.as_str().to_owned();
        let place = self.places.acquire().await;
        let token = self.authorization.token(&self.host).await?;
        let answered = self
            .transport
            .get_table_metadata(token.value(), &table)
            .await;
        drop(place);
        let metadata = match answered {
            Ok(metadata) => metadata,
            Err(report) => {
                if let Some(refusal) = report.downcast_ref::<RestStatusError>()
                    && refusal.refuses_token()
                {
                    self.authorization.refuse(token.mark());
                }
                return Err(report);
            }
        };
        let compiled =
            CompiledTableSchema::compile(&metadata, &self.target_columns, &self.mapped_schema)
                .change_context_lazy(|| EntityVerificationError::Incompatible {
                    kind: "table",
                    name: table,
                })?;
        self.compiled_schema = Some(compiled);
        Ok(())
    }

    fn mapped_field(column: &str) -> FieldPath {
        FieldPath::new(format!("bigquery.{column}"))
    }

    fn write_error_from_verification(
        report: Report<EntityVerificationError>,
    ) -> Report<EmitterWriteError> {
        let write_error = match report.current_context().outcome() {
            ConnectorOutcome::Misconfiguration => EmitterWriteError::Misconfigured {
                connector: BIGQUERY.keyword(),
            },
            ConnectorOutcome::Transient | ConnectorOutcome::RecordRejection => {
                EmitterWriteError::Publish {
                    connector: BIGQUERY.keyword(),
                }
            }
        };
        let description = EntityVerificationError::description(&report)
            .unwrap_or_else(|| report.current_context().to_string());
        report
            .change_context(write_error)
            .attach_printable(description)
    }

    fn write_error_from_classification(
        &mut self,
        classification: GrpcFailureClassification,
        message: String,
    ) -> Report<EmitterWriteError> {
        if classification.invalidates_schema {
            self.compiled_schema = None;
            self.transport.close_stream();
        }
        let write_error = match classification.outcome {
            ConnectorOutcome::Misconfiguration => EmitterWriteError::Misconfigured {
                connector: BIGQUERY.keyword(),
            },
            ConnectorOutcome::Transient | ConnectorOutcome::RecordRejection => {
                EmitterWriteError::Publish {
                    connector: BIGQUERY.keyword(),
                }
            }
        };
        let mut report = if classification.missing_table {
            Report::new(BigQueryAppendFailure::Classified {
                message: message.clone(),
            })
            .change_context(MissingExternalEntity {
                kind: "table",
                name: self.table.as_str().to_owned(),
            })
            .change_context(write_error)
        } else {
            Report::new(BigQueryAppendFailure::Classified {
                message: message.clone(),
            })
            .change_context(write_error)
        };
        if let Some(code) = classification.external_code {
            report = report.attach(code);
        }
        if let Some(hint) = classification.backoff_hint {
            report = report.attach(hint);
        }
        report.attach_printable(message)
    }

    /// Marks `write_id` `NotWritten` only when it has never been sent ambiguously; otherwise
    /// leaves it unanswered so the host preserves the original uncertain write's exact membership.
    fn settle_not_written_if_fresh(
        &mut self,
        write_key: EmitterRowWriteKey,
        write_id: EmitterRecordId,
        was_uncertain: bool,
        outcome: &mut RowWriteOutcome,
    ) {
        if !was_uncertain {
            self.uncertain_writes.remove(&write_key);
            outcome.answer(write_id, RowWriteAnswer::NotWritten);
        }
    }

    /// Marks remaining unattempted writes `NotWritten` unless they were already sent ambiguously
    /// on an earlier attempt.
    fn mark_remaining_not_written(
        &self,
        remaining: std::vec::IntoIter<EmitterRowWrite<'_>>,
        outcome: &mut RowWriteOutcome,
    ) {
        for write in remaining {
            if !self.uncertain_writes.contains(&write.key) {
                outcome.answer(write.id, RowWriteAnswer::NotWritten);
            }
        }
    }

    /// Classifies a definitive `AppendRowsResponse` without an `AppendResult` (proving zero rows
    /// were accepted by BigQuery for this attempt).
    fn handle_rejected_response(
        &mut self,
        write_key: EmitterRowWriteKey,
        write_id: EmitterRecordId,
        was_uncertain: bool,
        response: AppendRowsResponse,
        items: &[EncodedRowMeta],
        outcome: &mut RowWriteOutcome,
    ) {
        if response.updated_schema.is_some() {
            self.compiled_schema = None;
            self.transport.close_stream();
        }
        if let Some(validated) = validate_row_errors(&response.row_errors, items.len()) {
            let mut rejected = Vec::with_capacity(validated.len());
            for rejection in validated {
                let item = &items[rejection.index];
                let external_code = ExternalErrorCode::new(rejection.code);
                rejected.push(RejectedEmitterMember::external(
                    item.position,
                    item.occurred_at,
                    format!("{BIGQUERY} rejected row with {}", rejection.code),
                    external_code,
                ));
            }
            self.uncertain_writes.remove(&write_key);
            outcome.answer(write_id, RowWriteAnswer::RowsRefused(rejected));
            return;
        }

        // Malformed row_errors indices or service/schema rejection: never manufacture rejected
        // rows. A structured RPC error proves zero rows were accepted on this attempt; only mark
        // NotWritten if the write was not already uncertain from an earlier lost reply.
        if let Some(AppendResponseKind::Error(rpc_err)) = response.response {
            let classification = GrpcFailureClassification::from_rpc_status(rpc_err.code);
            let message = format!(
                "{BIGQUERY} AppendRows rejected batch with {}",
                classification.code_name
            );
            self.settle_not_written_if_fresh(write_key, write_id, was_uncertain, outcome);
            let report = self.write_error_from_classification(classification, message);
            outcome.fail(report);
            return;
        }

        // Empty or unrecognized response body: treat outcome as uncertain (leave unanswered).
        self.transport.close_stream();
        let report = Report::new(BigQueryAppendFailure::MalformedRejection)
            .change_context(EmitterWriteError::Publish {
                connector: BIGQUERY.keyword(),
            })
            .attach_printable(
                "BIGQUERY AppendRows returned a response without AppendResult or valid row_errors",
            );
        outcome.fail(report);
    }
}

impl ConnectorDeclarations for BigQueryTableEmitter {
    const DEFINED_NAMES: ConnectorDefinedNames = BigQueryDeclarations::DEFINED_NAMES;
}

impl EmitterConnector for BigQueryTableEmitter {
    const KIND: EmitterEntityKind = Self::KIND;
    type Plan = BigQueryTableEmitterConfig;

    fn open(
        plan: Self::Plan,
        host: EmitterHost,
    ) -> impl Future<Output = EmitterStartResult<Self>> + Send {
        Self::open(plan, host)
    }
}

#[async_trait::async_trait]
impl EmitterLifecycle for BigQueryTableEmitter {
    fn kind(&self) -> EmitterEntityKind {
        Self::KIND
    }

    fn verify_entity(&mut self) -> Option<EntityVerification<'_>> {
        Some(Box::pin(self.verify_table_schema()))
    }

    fn has_unsettled_delivery(&self) -> bool {
        !self.uncertain_writes.is_empty()
    }

    async fn finish(&mut self, _deadline: Instant) -> EmitterFinishResult {
        self.transport.close_stream();
        Ok(EmitterFinish::NothingHeld)
    }

    fn close(&mut self) -> nervix_connector::EmitterLifecycleStep<'_, ()> {
        self.transport.close_stream();
        self.uncertain_writes.clear();
        nervix_connector::EmitterLifecycleStep::ready(Ok(()))
    }
}

#[async_trait::async_trait]
impl RowWriteEmitter for BigQueryTableEmitter {
    async fn prepare(
        &mut self,
        rows: MappedEmitterRows<'_>,
    ) -> EmitterWriteResult<RowWritePreparation> {
        let total_members = rows.member_count();
        let mut preparation = RowWritePreparation::default();
        if total_members == 0 {
            return Ok(preparation);
        }

        if self.compiled_schema.is_none() {
            self.verify_table_schema()
                .await
                .map_err(Self::write_error_from_verification)?;
        }

        let compiled = self
            .compiled_schema
            .clone()
            .assured("verified compiled_schema is present above");
        let sizer = FirstRequestSizer::new(&self.write_stream, &compiled.descriptor);

        // Validate and size every row once directly from Arrow under bounded buffer memory.
        // Encoded bytes are released immediately after measuring so only Arrow columns remain held.
        let mut valid_items: Vec<PreparedRowSizing> = Vec::with_capacity(total_members);
        for carrier in &rows.carriers {
            for &row_index in carrier.selected_rows {
                let position = EmitterRecordPosition {
                    batch_index: carrier.batch_index,
                    row_index,
                };
                let mut row_mem = EncodedBatchMemory::new(self.buffer_memory.as_ref());
                match encode_row(carrier.batch, row_index, &compiled) {
                    Ok(bytes) => {
                        row_mem.add(bytes.capacity());
                        let entry_bytes = FirstRequestSizer::row_entry_bytes(bytes.len());
                        valid_items.push(PreparedRowSizing {
                            position,
                            occurred_at: carrier.occurred_at,
                            entry_bytes,
                        });
                    }
                    Err(value_error) => {
                        let field = Self::mapped_field(&value_error.column);
                        preparation.rejected.push(RejectedEmitterMember::invalid(
                            position,
                            carrier.occurred_at,
                            value_error.to_string(),
                            [field],
                        ));
                    }
                }
            }
        }

        if valid_items.is_empty() {
            return Ok(preparation);
        }

        let mut prefix_entry_bytes = vec![0_u64];
        prefix_entry_bytes.reserve(valid_items.len());
        for item in &valid_items {
            let next = prefix_entry_bytes
                .last()
                .copied()
                .unwrap_or(0)
                .checked_add(item.entry_bytes)
                .assured("prefix row bytes fit u64");
            prefix_entry_bytes.push(next);
        }

        let divided = self.limits.divide(valid_items.len(), |range| {
            let inner_bytes = prefix_entry_bytes[range.end]
                .checked_sub(prefix_entry_bytes[range.start])
                .assured("prefix sums are monotonic");
            let size = sizer.measure_with_rows_inner_bytes(inner_bytes);
            MeasuredRequest { size, request: () }
        });
        if divided.subdivisions > 0 {
            self.host.record_payload_subdivisions(divided.subdivisions);
        }

        for part in divided.requests {
            match part {
                RowRequest::Oversize { member, oversize } => {
                    let item = &valid_items[member];
                    preparation.rejected.push(oversize.rejected(
                        item.position,
                        item.occurred_at,
                        MEASURED_REQUEST,
                    ));
                }
                RowRequest::Write { members, .. } => {
                    let positions = members
                        .into_iter()
                        .map(|index| valid_items[index].position)
                        .collect();
                    preparation
                        .writes
                        .push(PreparedRowWrite { members: positions });
                }
            }
        }

        Ok(preparation)
    }

    async fn publish(&mut self, writes: Vec<EmitterRowWrite<'_>>) -> RowWriteOutcome {
        let mut outcome = RowWriteOutcome::with_capacity(writes.len());
        // Drop any keys the host already gave up on so the tracked set stays bounded by `writes`.
        self.uncertain_writes
            .retain(|key| writes.iter().any(|write| write.key == *key));

        let mut iter = writes.into_iter();
        while let Some(write) = iter.next() {
            let was_uncertain = self.uncertain_writes.contains(&write.key);
            if self.compiled_schema.is_none()
                && let Err(report) = self.verify_table_schema().await
            {
                self.settle_not_written_if_fresh(write.key, write.id, was_uncertain, &mut outcome);
                self.mark_remaining_not_written(iter, &mut outcome);
                outcome.fail(Self::write_error_from_verification(report));
                return outcome;
            }

            let compiled = self
                .compiled_schema
                .clone()
                .assured("verified compiled_schema is present above");
            let sizer = FirstRequestSizer::new(&self.write_stream, &compiled.descriptor);

            // Re-encode the exact retained Arrow rows once under held buffer memory.
            let mut held_memory = EncodedBatchMemory::new(self.buffer_memory.as_ref());
            let member_count = write.rows.member_count();
            let mut items = Vec::with_capacity(member_count);
            let mut serialized_rows = Vec::with_capacity(member_count);
            let mut inner_bytes = 0_u64;
            let mut rejected = Vec::new();
            for carrier in &write.rows.carriers {
                for &row_index in carrier.selected_rows {
                    let position = EmitterRecordPosition {
                        batch_index: carrier.batch_index,
                        row_index,
                    };
                    match encode_row(carrier.batch, row_index, &compiled) {
                        Ok(bytes) => {
                            held_memory.add(bytes.capacity());
                            let entry_bytes = FirstRequestSizer::row_entry_bytes(bytes.len());
                            inner_bytes = inner_bytes
                                .checked_add(entry_bytes)
                                .assured("encoded row bytes fit u64");
                            items.push(EncodedRowMeta {
                                position,
                                occurred_at: carrier.occurred_at,
                            });
                            serialized_rows.push(bytes);
                        }
                        Err(value_error) => {
                            // Possible only if table schema changed on refresh (e.g. tighter
                            // maxLength or DECIMAL precision) before this write was retried.
                            let field = Self::mapped_field(&value_error.column);
                            rejected.push(RejectedEmitterMember::invalid(
                                position,
                                carrier.occurred_at,
                                value_error.to_string(),
                                [field],
                            ));
                        }
                    }
                }
            }
            if !rejected.is_empty() {
                self.uncertain_writes.remove(&write.key);
                outcome.answer(write.id, RowWriteAnswer::RowsRefused(rejected));
                continue;
            }

            let measured_first_bytes = sizer.measure_with_rows_inner_bytes(inner_bytes);
            let count: u64 = items.len().arch_into();
            self.host
                .record_prepared_payload(EmitterPayloadMeasurement::sized(
                    count,
                    measured_first_bytes,
                ));

            let place = self.places.acquire().await;
            let path = match self
                .transport
                .append_path(&self.authorization, &self.host)
                .await
            {
                Ok(path) => path,
                Err(report) => {
                    self.settle_not_written_if_fresh(
                        write.key,
                        write.id,
                        was_uncertain,
                        &mut outcome,
                    );
                    self.mark_remaining_not_written(iter, &mut outcome);
                    outcome.fail(Self::write_error_from_verification(report));
                    return outcome;
                }
            };
            let token = path.mark();

            // Record the key before the append starts so even a future cancellation after send
            // preserves this write's uncertain status on the next retry.
            self.uncertain_writes.insert(write.key);
            let append_outcome = self
                .transport
                .append_rows(
                    path,
                    &self.write_stream,
                    &compiled.descriptor,
                    serialized_rows,
                    measured_first_bytes,
                )
                .await;
            drop(place);
            drop(held_memory);
            if append_outcome.refuses_token() {
                self.authorization.refuse(token);
            }

            match append_outcome {
                AppendOutcome::Confirmed { updated_schema } => {
                    self.uncertain_writes.remove(&write.key);
                    outcome.answer(write.id, RowWriteAnswer::Delivered);
                    if updated_schema {
                        debug!(
                            table = %self.table,
                            "BigQuery confirmed append and reported updated_schema; refreshing \
                             schema before next write"
                        );
                        self.compiled_schema = None;
                        self.transport.close_stream();
                    }
                }
                AppendOutcome::RejectedResponse(response) => {
                    self.handle_rejected_response(
                        write.key,
                        write.id,
                        was_uncertain,
                        response,
                        &items,
                        &mut outcome,
                    );
                    if outcome.has_infrastructure_error() {
                        self.mark_remaining_not_written(iter, &mut outcome);
                        return outcome;
                    }
                }
                AppendOutcome::FailedBeforeSend {
                    classification,
                    message,
                } => {
                    self.settle_not_written_if_fresh(
                        write.key,
                        write.id,
                        was_uncertain,
                        &mut outcome,
                    );
                    self.mark_remaining_not_written(iter, &mut outcome);
                    let report = self.write_error_from_classification(classification, message);
                    outcome.fail(report);
                    return outcome;
                }
                AppendOutcome::StreamStatusAfterSend {
                    classification,
                    uncertain,
                    message,
                } => {
                    if !uncertain {
                        self.settle_not_written_if_fresh(
                            write.key,
                            write.id,
                            was_uncertain,
                            &mut outcome,
                        );
                    }
                    self.mark_remaining_not_written(iter, &mut outcome);
                    let report = self.write_error_from_classification(classification, message);
                    outcome.fail(report);
                    return outcome;
                }
                AppendOutcome::UncertainLostReply { message } => {
                    trace!(
                        table = %self.table,
                        "BigQuery append reply lost after send; leaving write unanswered for \
                         exact-membership retry"
                    );
                    self.mark_remaining_not_written(iter, &mut outcome);
                    let report = Report::new(BigQueryAppendFailure::Classified {
                        message: message.clone(),
                    })
                    .change_context(EmitterWriteError::Publish {
                        connector: BIGQUERY.keyword(),
                    })
                    .attach_printable(message);
                    outcome.fail(report);
                    return outcome;
                }
            }
        }

        outcome
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "tests the emitter of a client that signs in as a service account"
    )
)]
mod sign_in_tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "tests BigQuery table emitter lifecycle and RowWriteEmitter behavior"
    )
)]
mod tests {
    use arrow_array::{Float64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field};
    use googleapis_tonic_google_cloud_bigquery_storage_v1::google::cloud::bigquery::storage::v1::{
        AppendRowsRequest, AppendRowsResponse, ProtoRows, ProtoSchema, RowError,
        append_rows_request::{ProtoData, Rows},
        append_rows_response::{AppendResult, Response as AppendResponse},
        row_error::RowErrorCode,
    };
    use hyper::{Method, StatusCode};
    use nervix_connector::{EmitterRecordId, EmitterRowWriteKey, MappedEmitterCarrier};
    use nervix_connector_fake::FakeEmitterHost;
    use nervix_models::BatchMessageLimit;
    use nervix_test_environment::{
        DependencyEnvironment,
        bigquery::{
            PROJECT, TOKEN,
            peer::{ReplyTime, RestBody, RestStep, WriteReply, WriteStep},
        },
    };
    use serde_json::json;

    use super::*;

    pub(super) fn readings_schema() -> StdArc<Schema> {
        StdArc::new(Schema::new(vec![
            Field::new("device_id", DataType::Utf8, false),
            Field::new("temperature", DataType::Float64, false),
        ]))
    }

    pub(super) fn readings_table_json(table: &str) -> serde_json::Value {
        json!({
            "kind": "bigquery#table",
            "type": "TABLE",
            "tableReference": {
                "projectId": PROJECT,
                "datasetId": "lab",
                "tableId": table,
            },
            "schema": {
                "fields": [
                    {"name": "device_id", "type": "STRING", "mode": "REQUIRED"},
                    {"name": "temperature", "type": "FLOAT64", "mode": "REQUIRED"},
                ]
            }
        })
    }

    pub(super) fn config_for_peer(
        dir: &std::path::Path,
        origin: &str,
        authority: &[u8],
    ) -> Vec<ClientConfigEntry> {
        let token_path = dir.join("access-token");
        let ca_path = dir.join("ca.pem");
        std::fs::write(&token_path, TOKEN).expect("write token");
        std::fs::write(&ca_path, authority).expect("write ca");
        vec![
            ClientConfigEntry {
                key: "endpoint".into(),
                value: origin.to_owned(),
            },
            ClientConfigEntry {
                key: "project".into(),
                value: PROJECT.to_owned(),
            },
            ClientConfigEntry {
                key: "dataset".into(),
                value: "lab".to_owned(),
            },
            ClientConfigEntry {
                key: "token_file".into(),
                value: token_path.display().to_string(),
            },
            ClientConfigEntry {
                key: "tls_ca_file".into(),
                value: ca_path.display().to_string(),
            },
            ClientConfigEntry {
                key: "connect_timeout_ms".into(),
                value: "5000".into(),
            },
            ClientConfigEntry {
                key: "write_endpoint".into(),
                value: origin.to_owned(),
            },
            ClientConfigEntry {
                key: "timeout_ms".into(),
                value: "5000".into(),
            },
        ]
    }

    #[nervix_primitives::test]
    async fn emitter_verifies_prepares_publishes_and_handles_row_errors_and_lost_reply() {
        let table = "Readings";
        let schema = readings_schema();
        let meta: crate::schema::TableMetadata =
            serde_json::from_value(readings_table_json(table)).expect("meta json");
        let compiled = CompiledTableSchema::compile(
            &meta,
            &["device_id".to_owned(), "temperature".to_owned()],
            &schema,
        )
        .expect("compile schema");

        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                StdArc::new(StringArray::from(vec!["therm-1", "therm-2"])),
                StdArc::new(Float64Array::from(vec![20.0, 21.0])),
            ],
        )
        .expect("record batch");
        let row0 = encode_row(&batch, 0, &compiled).expect("encode row 0");
        let row1 = encode_row(&batch, 1, &compiled).expect("encode row 1");
        let write_stream =
            format!("projects/{PROJECT}/datasets/lab/tables/{table}/streams/_default");

        let first_req = AppendRowsRequest {
            write_stream: write_stream.clone(),
            offset: None,
            rows: Some(Rows::ProtoRows(ProtoData {
                writer_schema: Some(ProtoSchema {
                    proto_descriptor: Some(compiled.descriptor.clone()),
                }),
                rows: Some(ProtoRows {
                    serialized_rows: vec![row0.clone(), row1.clone()],
                }),
            })),
            ..AppendRowsRequest::default()
        };
        let second_req = AppendRowsRequest {
            write_stream: write_stream.clone(),
            offset: None,
            rows: Some(Rows::ProtoRows(ProtoData {
                writer_schema: None,
                rows: Some(ProtoRows {
                    serialized_rows: vec![row1.clone()],
                }),
            })),
            ..AppendRowsRequest::default()
        };
        let third_req = AppendRowsRequest {
            write_stream: write_stream.clone(),
            offset: None,
            rows: Some(Rows::ProtoRows(ProtoData {
                writer_schema: Some(ProtoSchema {
                    proto_descriptor: Some(compiled.descriptor.clone()),
                }),
                rows: Some(ProtoRows {
                    serialized_rows: vec![row1.clone()],
                }),
            })),
            ..AppendRowsRequest::default()
        };

        let bearer: &'static str = Box::leak(format!("Bearer {TOKEN}").into_boxed_str());
        let mut env = DependencyEnvironment::from_environment("bq-unit".to_owned());
        let peer = env
            .start_bigquery_peer(
                vec![RestStep {
                    method: Method::GET,
                    target: format!("/bigquery/v2/projects/{PROJECT}/datasets/lab/tables/{table}"),
                    authorization: Some(bearer),
                    request_body: None,
                    received: None,
                    timing: ReplyTime::Now,
                    status: StatusCode::OK,
                    response: RestBody::Json(readings_table_json(table)),
                }],
                vec![
                    WriteStep {
                        authorization: Some(bearer),
                        request: first_req,
                        received: None,
                        timing: ReplyTime::Now,
                        reply: WriteReply::Message(AppendRowsResponse {
                            response: None,
                            row_errors: vec![RowError {
                                index: 0,
                                code: i32::from(RowErrorCode::FieldsError),
                                message: "bad row 0".into(),
                            }],
                            ..AppendRowsResponse::default()
                        }),
                    },
                    WriteStep {
                        authorization: Some(bearer),
                        request: second_req,
                        received: None,
                        timing: ReplyTime::Now,
                        reply: WriteReply::EndWithoutReply,
                    },
                    WriteStep {
                        authorization: Some(bearer),
                        request: third_req,
                        received: None,
                        timing: ReplyTime::Now,
                        reply: WriteReply::Message(AppendRowsResponse {
                            response: Some(AppendResponse::AppendResult(AppendResult {
                                offset: None,
                            })),
                            ..AppendRowsResponse::default()
                        }),
                    },
                ],
            )
            .await
            .expect("peer should start");

        let dir = tempfile::tempdir().expect("tempdir");
        let origin = peer.origin().as_str().trim_end_matches('/').to_owned();
        let config = config_for_peer(dir.path(), &origin, peer.authority());

        let dns = nervix_dns::DnsResolver::load(
            nervix_dns::DnsConfiguration::system(),
            nervix_dns::DnsSettings::default(),
        )
        .await
        .expect("dns resolver");
        let test_host = FakeEmitterHost::default()
            .with_dns(dns)
            .with_executor(nervix_execution::Executor::default());
        let host = test_host.host();
        let plan = BigQueryTableEmitterConfig {
            config,
            table: BigQueryTableName::parse(table).expect("valid table"),
            target_columns: vec!["device_id".into(), "temperature".into()],
            mapped_schema: schema.clone(),
            batch: EmitterBatchPolicy {
                max_messages: BatchMessageLimit::try_from(10_u32).expect("valid limit"),
                max_size: "1MiB".parse().expect("valid size"),
            },
        };
        let mut emitter = BigQueryTableEmitter::open(plan, host)
            .await
            .expect("open should succeed");
        emitter
            .verify_entity()
            .expect("verify_entity exists")
            .await
            .expect("verify_entity should succeed");

        let target_cols = ["device_id".to_owned(), "temperature".to_owned()];
        let prep = emitter
            .prepare(MappedEmitterRows {
                target_columns: &target_cols,
                carriers: vec![MappedEmitterCarrier {
                    batch_index: 0,
                    batch: &batch,
                    selected_rows: &[0, 1],
                    occurred_at: Timestamp::from_unix_nanos(100),
                    acknowledgements: None,
                }],
            })
            .await
            .expect("prepare should succeed");
        assert!(prep.rejected.is_empty());
        assert_eq!(prep.writes.len(), 1);
        assert_eq!(prep.writes[0].members.len(), 2);

        // 1) Row 0 rejected via row_errors -> RowsRefused([row 0]) so host reoffers row 1.
        let out1 = emitter
            .publish(vec![EmitterRowWrite {
                id: EmitterRecordId::new(0),
                key: EmitterRowWriteKey::issue(),
                rows: MappedEmitterRows {
                    target_columns: &target_cols,
                    carriers: vec![MappedEmitterCarrier {
                        batch_index: 0,
                        batch: &batch,
                        selected_rows: &[0, 1],
                        occurred_at: Timestamp::from_unix_nanos(100),
                        acknowledgements: None,
                    }],
                },
            }])
            .await
            .into_parts();
        assert!(
            out1.infrastructure_error.is_none(),
            "unexpected out1 error: {:?}",
            out1.infrastructure_error
        );
        assert_eq!(out1.answers.len(), 1);
        match &out1.answers[0].answer {
            RowWriteAnswer::RowsRefused(rows) => {
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0].id.row_index, 0);
                assert_eq!(
                    rows[0].error.external_code.as_ref().map(|c| c.as_str()),
                    Some("FIELDS_ERROR")
                );
            }
            other => panic!("expected RowsRefused, got {other:?}"),
        }

        // 2) Row 1 reply lost -> unanswered + transient failure.
        let out2 = emitter
            .publish(vec![EmitterRowWrite {
                id: EmitterRecordId::new(0),
                key: EmitterRowWriteKey::issue(),
                rows: MappedEmitterRows {
                    target_columns: &target_cols,
                    carriers: vec![MappedEmitterCarrier {
                        batch_index: 0,
                        batch: &batch,
                        selected_rows: &[1],
                        occurred_at: Timestamp::from_unix_nanos(100),
                        acknowledgements: None,
                    }],
                },
            }])
            .await
            .into_parts();
        assert!(
            out2.answers.is_empty(),
            "lost reply must leave write unanswered"
        );
        assert!(out2.infrastructure_error.is_some());

        // 3) Retry of row 1 reconnects (resends write_stream + writer_schema) and confirms!
        let out3 = emitter
            .publish(vec![EmitterRowWrite {
                id: EmitterRecordId::new(0),
                key: EmitterRowWriteKey::issue(),
                rows: MappedEmitterRows {
                    target_columns: &target_cols,
                    carriers: vec![MappedEmitterCarrier {
                        batch_index: 0,
                        batch: &batch,
                        selected_rows: &[1],
                        occurred_at: Timestamp::from_unix_nanos(100),
                        acknowledgements: None,
                    }],
                },
            }])
            .await
            .into_parts();
        assert!(out3.infrastructure_error.is_none());
        assert_eq!(out3.answers.len(), 1);
        assert!(matches!(out3.answers[0].answer, RowWriteAnswer::Delivered));

        let finished = emitter.finish(Instant::now()).await.expect("finish");
        assert!(matches!(finished, EmitterFinish::NothingHeld));
        peer.close().await.expect("peer script exhausted cleanly");
    }

    #[nervix_primitives::test]
    async fn updated_schema_settles_confirmed_append_then_refreshes_before_next_write() {
        let table = "Drift";
        let schema = readings_schema();
        let initial_meta_json = readings_table_json(table);
        let incompatible_meta_json = json!({
            "kind": "bigquery#table",
            "type": "TABLE",
            "tableReference": {
                "projectId": PROJECT,
                "datasetId": "lab",
                "tableId": table,
            },
            "schema": {
                "fields": [
                    {"name": "device_id", "type": "STRING", "mode": "REQUIRED"},
                    {"name": "temperature", "type": "STRING", "mode": "REQUIRED"},
                ]
            }
        });
        let meta: crate::schema::TableMetadata =
            serde_json::from_value(initial_meta_json.clone()).expect("meta");
        let compiled = CompiledTableSchema::compile(
            &meta,
            &["device_id".to_owned(), "temperature".to_owned()],
            &schema,
        )
        .expect("compile");
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                StdArc::new(StringArray::from(vec!["therm-1"])),
                StdArc::new(Float64Array::from(vec![20.0])),
            ],
        )
        .expect("batch");
        let row0 = encode_row(&batch, 0, &compiled).expect("row0");
        let write_stream =
            format!("projects/{PROJECT}/datasets/lab/tables/{table}/streams/_default");
        let req = AppendRowsRequest {
            write_stream,
            offset: None,
            rows: Some(Rows::ProtoRows(ProtoData {
                writer_schema: Some(ProtoSchema {
                    proto_descriptor: Some(compiled.descriptor),
                }),
                rows: Some(ProtoRows {
                    serialized_rows: vec![row0],
                }),
            })),
            ..AppendRowsRequest::default()
        };
        let bearer: &'static str = Box::leak(format!("Bearer {TOKEN}").into_boxed_str());
        let mut env = DependencyEnvironment::from_environment("bq-drift".to_owned());
        let peer = env
            .start_bigquery_peer(
                vec![
                    RestStep {
                        method: Method::GET,
                        target: format!(
                            "/bigquery/v2/projects/{PROJECT}/datasets/lab/tables/{table}"
                        ),
                        authorization: Some(bearer),
                        request_body: None,
                        received: None,
                        timing: ReplyTime::Now,
                        status: StatusCode::OK,
                        response: RestBody::Json(initial_meta_json),
                    },
                    RestStep {
                        method: Method::GET,
                        target: format!(
                            "/bigquery/v2/projects/{PROJECT}/datasets/lab/tables/{table}"
                        ),
                        authorization: Some(bearer),
                        request_body: None,
                        received: None,
                        timing: ReplyTime::Now,
                        status: StatusCode::OK,
                        response: RestBody::Json(incompatible_meta_json),
                    },
                ],
                vec![WriteStep {
                    authorization: Some(bearer),
                    request: req,
                    received: None,
                    timing: ReplyTime::Now,
                    reply: WriteReply::Message(AppendRowsResponse {
                        response: Some(AppendResponse::AppendResult(AppendResult { offset: None })),
                        updated_schema: Some(Default::default()),
                        ..AppendRowsResponse::default()
                    }),
                }],
            )
            .await
            .expect("peer");

        let dir = tempfile::tempdir().expect("tempdir");
        let origin = peer.origin().as_str().trim_end_matches('/').to_owned();
        let config = config_for_peer(dir.path(), &origin, peer.authority());
        let dns = nervix_dns::DnsResolver::load(
            nervix_dns::DnsConfiguration::system(),
            nervix_dns::DnsSettings::default(),
        )
        .await
        .expect("dns");
        let test_host = FakeEmitterHost::default()
            .with_dns(dns)
            .with_executor(nervix_execution::Executor::default());
        let mut emitter = BigQueryTableEmitter::open(
            BigQueryTableEmitterConfig {
                config,
                table: BigQueryTableName::parse(table).expect("table"),
                target_columns: vec!["device_id".into(), "temperature".into()],
                mapped_schema: schema.clone(),
                batch: EmitterBatchPolicy {
                    max_messages: BatchMessageLimit::try_from(10_u32).expect("limit"),
                    max_size: "1MiB".parse().expect("size"),
                },
            },
            test_host.host(),
        )
        .await
        .expect("open");
        emitter.verify_entity().unwrap().await.expect("verify");

        let target_cols = ["device_id".to_owned(), "temperature".to_owned()];
        // First append succeeds AND carries updated_schema -> settled Delivered, schema cleared.
        let out = emitter
            .publish(vec![EmitterRowWrite {
                id: EmitterRecordId::new(0),
                key: EmitterRowWriteKey::issue(),
                rows: MappedEmitterRows {
                    target_columns: &target_cols,
                    carriers: vec![MappedEmitterCarrier {
                        batch_index: 0,
                        batch: &batch,
                        selected_rows: &[0],
                        occurred_at: Timestamp::from_unix_nanos(100),
                        acknowledgements: None,
                    }],
                },
            }])
            .await
            .into_parts();
        assert!(out.infrastructure_error.is_none());
        assert!(matches!(out.answers[0].answer, RowWriteAnswer::Delivered));

        // Next prepare refreshes schema via tables.get and stops incompatible writes as Misconfigured.
        let err = emitter
            .prepare(MappedEmitterRows {
                target_columns: &target_cols,
                carriers: vec![MappedEmitterCarrier {
                    batch_index: 0,
                    batch: &batch,
                    selected_rows: &[0],
                    occurred_at: Timestamp::from_unix_nanos(200),
                    acknowledgements: None,
                }],
            })
            .await
            .expect_err("incompatible refreshed schema must fail as misconfiguration");
        assert!(matches!(
            err.current_context(),
            EmitterWriteError::Misconfigured { .. }
        ));
        peer.close().await.expect("peer script exhausted");
    }

    #[nervix_primitives::test]
    async fn malformed_row_errors_never_manufacture_rejections_and_oversize_cuts_before_send() {
        let table = "Bounds";
        let schema = readings_schema();
        let meta_json = readings_table_json(table);
        let meta: crate::schema::TableMetadata =
            serde_json::from_value(meta_json.clone()).expect("meta");
        let compiled = CompiledTableSchema::compile(
            &meta,
            &["device_id".to_owned(), "temperature".to_owned()],
            &schema,
        )
        .expect("compile");
        let small_batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                StdArc::new(StringArray::from(vec!["a", "b"])),
                StdArc::new(Float64Array::from(vec![1.0, 2.0])),
            ],
        )
        .expect("small batch");
        let row_a = encode_row(&small_batch, 0, &compiled).expect("row a");
        let write_stream =
            format!("projects/{PROJECT}/datasets/lab/tables/{table}/streams/_default");
        let req_a = AppendRowsRequest {
            write_stream,
            offset: None,
            rows: Some(Rows::ProtoRows(ProtoData {
                writer_schema: Some(ProtoSchema {
                    proto_descriptor: Some(compiled.descriptor),
                }),
                rows: Some(ProtoRows {
                    serialized_rows: vec![row_a],
                }),
            })),
            ..AppendRowsRequest::default()
        };
        let bearer: &'static str = Box::leak(format!("Bearer {TOKEN}").into_boxed_str());
        let mut env = DependencyEnvironment::from_environment("bq-bounds".to_owned());
        let peer = env
            .start_bigquery_peer(
                vec![RestStep {
                    method: Method::GET,
                    target: format!("/bigquery/v2/projects/{PROJECT}/datasets/lab/tables/{table}"),
                    authorization: Some(bearer),
                    request_body: None,
                    received: None,
                    timing: ReplyTime::Now,
                    status: StatusCode::OK,
                    response: RestBody::Json(meta_json),
                }],
                vec![WriteStep {
                    authorization: Some(bearer),
                    request: req_a,
                    received: None,
                    timing: ReplyTime::Now,
                    reply: WriteReply::Message(AppendRowsResponse {
                        response: None,
                        row_errors: vec![RowError {
                            index: 99,
                            code: i32::from(RowErrorCode::FieldsError),
                            message: "out of range".into(),
                        }],
                        ..AppendRowsResponse::default()
                    }),
                }],
            )
            .await
            .expect("peer");

        let dir = tempfile::tempdir().expect("tempdir");
        let origin = peer.origin().as_str().trim_end_matches('/').to_owned();
        let config = config_for_peer(dir.path(), &origin, peer.authority());
        let dns = nervix_dns::DnsResolver::load(
            nervix_dns::DnsConfiguration::system(),
            nervix_dns::DnsSettings::default(),
        )
        .await
        .expect("dns");
        let test_host = FakeEmitterHost::default()
            .with_dns(dns)
            .with_executor(nervix_execution::Executor::default());
        let mut emitter = BigQueryTableEmitter::open(
            BigQueryTableEmitterConfig {
                config,
                table: BigQueryTableName::parse(table).expect("table"),
                target_columns: vec!["device_id".into(), "temperature".into()],
                mapped_schema: schema.clone(),
                batch: EmitterBatchPolicy {
                    max_messages: BatchMessageLimit::try_from(1_u32).expect("limit"),
                    max_size: "1KiB".parse().expect("size"),
                },
            },
            test_host.host(),
        )
        .await
        .expect("open");
        emitter.verify_entity().unwrap().await.expect("verify");

        // Oversize singleton > MAX SIZE (1 KiB) is rejected as Limit/Encode before any send.
        let big_str = "x".repeat(2048);
        let big_batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                StdArc::new(StringArray::from(vec![big_str.as_str()])),
                StdArc::new(Float64Array::from(vec![1.0])),
            ],
        )
        .expect("big batch");
        let target_cols = ["device_id".to_owned(), "temperature".to_owned()];
        let prep_big = emitter
            .prepare(MappedEmitterRows {
                target_columns: &target_cols,
                carriers: vec![MappedEmitterCarrier {
                    batch_index: 0,
                    batch: &big_batch,
                    selected_rows: &[0],
                    occurred_at: Timestamp::from_unix_nanos(100),
                    acknowledgements: None,
                }],
            })
            .await
            .expect("prepare oversize");
        assert!(prep_big.writes.is_empty());
        assert_eq!(prep_big.rejected.len(), 1);
        assert_eq!(
            prep_big.rejected[0].error.class,
            nervix_models::RejectedErrorClass::Limit
        );

        // MAX MESSAGES 1 divides 2 small rows into 2 separate writes.
        let prep_split = emitter
            .prepare(MappedEmitterRows {
                target_columns: &target_cols,
                carriers: vec![MappedEmitterCarrier {
                    batch_index: 0,
                    batch: &small_batch,
                    selected_rows: &[0, 1],
                    occurred_at: Timestamp::from_unix_nanos(100),
                    acknowledgements: None,
                }],
            })
            .await
            .expect("prepare split");
        assert_eq!(prep_split.writes.len(), 2);

        // Malformed row_errors index 99 never manufactures a row rejection!
        let out = emitter
            .publish(vec![EmitterRowWrite {
                id: EmitterRecordId::new(0),
                key: EmitterRowWriteKey::issue(),
                rows: MappedEmitterRows {
                    target_columns: &target_cols,
                    carriers: vec![MappedEmitterCarrier {
                        batch_index: 0,
                        batch: &small_batch,
                        selected_rows: &[0],
                        occurred_at: Timestamp::from_unix_nanos(100),
                        acknowledgements: None,
                    }],
                },
            }])
            .await
            .into_parts();
        assert!(
            out.answers.is_empty(),
            "malformed row_errors must never reject any row"
        );
        assert!(out.infrastructure_error.is_some());
        peer.close().await.expect("peer exhausted");
    }

    #[nervix_primitives::test]
    async fn opened_measured_buffers_match_bigquery_declaration() {
        let dir = tempfile::tempdir().expect("tempdir");
        let ca_path = dir.path().join("ca.pem");
        std::fs::write(&ca_path, "-----BEGIN CERTIFICATE-----\n").expect("write dummy ca");
        let token_path = dir.path().join("access-token");
        std::fs::write(&token_path, TOKEN).expect("write token");
        let config = vec![
            ClientConfigEntry {
                key: "endpoint".into(),
                value: "https://127.0.0.1:1".into(),
            },
            ClientConfigEntry {
                key: "write_endpoint".into(),
                value: "https://127.0.0.1:1".into(),
            },
            ClientConfigEntry {
                key: "project".into(),
                value: PROJECT.into(),
            },
            ClientConfigEntry {
                key: "dataset".into(),
                value: "lab".into(),
            },
            ClientConfigEntry {
                key: "token_file".into(),
                value: token_path.to_string_lossy().into_owned(),
            },
            ClientConfigEntry {
                key: "connect_timeout_ms".into(),
                value: "5000".into(),
            },
            ClientConfigEntry {
                key: "timeout_ms".into(),
                value: "5000".into(),
            },
        ];
        let dns = nervix_dns::DnsResolver::load(
            nervix_dns::DnsConfiguration::system(),
            nervix_dns::DnsSettings::default(),
        )
        .await
        .expect("dns");
        let test_host = FakeEmitterHost::on(nervix_execution::Executor::default()).with_dns(dns);
        let _emitter = BigQueryTableEmitter::open(
            BigQueryTableEmitterConfig {
                config,
                table: BigQueryTableName::parse("Readings").expect("table"),
                target_columns: vec!["device_id".into(), "temperature".into()],
                mapped_schema: readings_schema(),
                batch: EmitterBatchPolicy {
                    max_messages: BatchMessageLimit::try_from(10_u32).expect("limit"),
                    max_size: "64KiB".parse().expect("size"),
                },
            },
            test_host.host(),
        )
        .await
        .expect("open");
        let counted: BTreeSet<_> = test_host
            .observations()
            .counted_buffers
            .into_keys()
            .collect();
        let entity = nervix_models::EmitterEntityCapabilities::of(BigQueryTableEmitter::KIND);
        assert_eq!(counted, entity.bounds.measured_buffers());
    }

    #[nervix_primitives::test]
    async fn retry_after_lost_reply_that_fails_before_send_stays_unanswered() {
        let table = "RetryUnanswered";
        let schema = readings_schema();
        let meta_json = readings_table_json(table);
        let meta: crate::schema::TableMetadata =
            serde_json::from_value(meta_json.clone()).expect("meta");
        let compiled = CompiledTableSchema::compile(
            &meta,
            &["device_id".to_owned(), "temperature".to_owned()],
            &schema,
        )
        .expect("compile");
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                StdArc::new(StringArray::from(vec!["d1"])),
                StdArc::new(Float64Array::from(vec![20.5])),
            ],
        )
        .expect("batch");
        let row_bytes = encode_row(&batch, 0, &compiled).expect("encode row");
        let write_stream =
            format!("projects/{PROJECT}/datasets/lab/tables/{table}/streams/_default");
        let req = AppendRowsRequest {
            write_stream,
            offset: None,
            rows: Some(Rows::ProtoRows(ProtoData {
                writer_schema: Some(ProtoSchema {
                    proto_descriptor: Some(compiled.descriptor),
                }),
                rows: Some(ProtoRows {
                    serialized_rows: vec![row_bytes],
                }),
            })),
            ..AppendRowsRequest::default()
        };
        let bearer: &'static str = Box::leak(format!("Bearer {TOKEN}").into_boxed_str());
        let mut env = DependencyEnvironment::from_environment("bq-retry-uncertain".to_owned());
        let peer = env
            .start_bigquery_peer(
                vec![RestStep {
                    method: Method::GET,
                    target: format!("/bigquery/v2/projects/{PROJECT}/datasets/lab/tables/{table}"),
                    authorization: Some(bearer),
                    request_body: None,
                    received: None,
                    timing: ReplyTime::Now,
                    status: StatusCode::OK,
                    response: RestBody::Json(meta_json),
                }],
                vec![WriteStep {
                    authorization: Some(bearer),
                    request: req,
                    received: None,
                    timing: ReplyTime::Now,
                    reply: WriteReply::EndWithoutReply,
                }],
            )
            .await
            .expect("peer");

        let dir = tempfile::tempdir().expect("tempdir");
        let origin = peer.origin().as_str().trim_end_matches('/').to_owned();
        let config = config_for_peer(dir.path(), &origin, peer.authority());
        let dns = nervix_dns::DnsResolver::load(
            nervix_dns::DnsConfiguration::system(),
            nervix_dns::DnsSettings::default(),
        )
        .await
        .expect("dns");
        let test_host = FakeEmitterHost::on(nervix_execution::Executor::default()).with_dns(dns);
        let mut emitter = BigQueryTableEmitter::open(
            BigQueryTableEmitterConfig {
                config,
                table: BigQueryTableName::parse(table).expect("table"),
                target_columns: vec!["device_id".into(), "temperature".into()],
                mapped_schema: schema.clone(),
                batch: EmitterBatchPolicy {
                    max_messages: BatchMessageLimit::try_from(10_u32).expect("limit"),
                    max_size: "64KiB".parse().expect("size"),
                },
            },
            test_host.host(),
        )
        .await
        .expect("open");
        emitter.verify_entity().unwrap().await.expect("verify");

        let target_cols = ["device_id".to_owned(), "temperature".to_owned()];
        let key = EmitterRowWriteKey::issue();

        // Attempt 1: server drops reply after receiving the append -> unanswered.
        let out1 = emitter
            .publish(vec![EmitterRowWrite {
                id: EmitterRecordId::new(0),
                key,
                rows: MappedEmitterRows {
                    target_columns: &target_cols,
                    carriers: vec![MappedEmitterCarrier {
                        batch_index: 0,
                        batch: &batch,
                        selected_rows: &[0],
                        occurred_at: Timestamp::from_unix_nanos(100),
                        acknowledgements: None,
                    }],
                },
            }])
            .await
            .into_parts();
        assert!(out1.answers.is_empty());
        assert!(out1.infrastructure_error.is_some());

        // Shut down the peer so attempt 2 fails before send (connection refused).
        peer.close().await.expect("peer exhausted");

        // Attempt 2 with the same uncertain key + a fresh second write: the uncertain write MUST
        // stay unanswered (preserving its exact membership), while the fresh write is NotWritten.
        let fresh_key = EmitterRowWriteKey::issue();
        let out2 = emitter
            .publish(vec![
                EmitterRowWrite {
                    id: EmitterRecordId::new(0),
                    key,
                    rows: MappedEmitterRows {
                        target_columns: &target_cols,
                        carriers: vec![MappedEmitterCarrier {
                            batch_index: 0,
                            batch: &batch,
                            selected_rows: &[0],
                            occurred_at: Timestamp::from_unix_nanos(100),
                            acknowledgements: None,
                        }],
                    },
                },
                EmitterRowWrite {
                    id: EmitterRecordId::new(1),
                    key: fresh_key,
                    rows: MappedEmitterRows {
                        target_columns: &target_cols,
                        carriers: vec![MappedEmitterCarrier {
                            batch_index: 0,
                            batch: &batch,
                            selected_rows: &[0],
                            occurred_at: Timestamp::from_unix_nanos(200),
                            acknowledgements: None,
                        }],
                    },
                },
            ])
            .await
            .into_parts();
        assert!(out2.infrastructure_error.is_some());
        assert_eq!(out2.answers.len(), 1);
        assert_eq!(out2.answers[0].id, EmitterRecordId::new(1));
        assert!(matches!(out2.answers[0].answer, RowWriteAnswer::NotWritten));
    }
}
