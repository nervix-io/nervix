//! Nervix emitters that append documents to provisioned Elasticsearch indices and data streams.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Read-only verification, preparation and one external attempt at a time, and the
//!   verified outcome of each create.
//! - **Depends on.** The typed emitter plan, host connector services and Elasticsearch transport.
//! - **Must not know.** Relay routing, acknowledgement release, retry policy or graph placement.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "runs Elasticsearch bulk writes")
)]
#![cfg_attr(
    nervix_lint,
    nervix::connector(
        implementation,
        reason = "implements the declared Elasticsearch entities"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::input(plans, reason = "opens the validated Elasticsearch emitter plans")
)]
#![cfg_attr(
    nervix_lint,
    nervix::host_services(
        executor,
        metrics,
        reason = "charges prepared documents and replies and records payloads and shard shortfalls"
    )
)]

mod client;
mod data_stream;
mod document;
mod mapping;
mod response;
mod upload;

use std::{collections::VecDeque, io, num::NonZeroUsize, ops::Range};

use arch_into::ArchInto as _;
use arrow_schema::{DataType, SchemaRef, TimeUnit};
use bytes::Bytes;
pub use client::validate_client_configuration;
use error_stack::{Report, ResultExt as _};
use http::{Method, StatusCode, header};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::{
    BackoffHint, ConnectorDeclarations, ConnectorDefinedNames, ConnectorEventCounter,
    EmitterConnector, EmitterFinish, EmitterFinishResult, EmitterHost, EmitterLifecycle,
    EmitterLifecycleStep, EmitterOpenError, EmitterPayloadMeasurement, EmitterRecordPosition,
    EmitterStartResult, EmitterWriteError, EntityVerification, EntityVerificationError,
    MappedEmitterMember, MappedEmitterRows, MeasuredRequest, MissingExternalEntity,
    PerRecordOutcome, RejectedEmitterMember, ResolvedClientConfig, RowEmitter, RowRequest,
    RowRequestLimits,
};
use nervix_connector_elasticsearch_declarations::{
    BULK_REPLY_ENVELOPE_BYTES, BULK_REPLY_ITEM_BYTES, DATA_STREAM_TIMESTAMP, DATA_STREAM_WRITER,
    ElasticsearchDeclarations, INDEX_WRITER, MAX_BULK_REPLY_BYTES, MAX_INDEX_METADATA_BYTES,
};
use nervix_execution::{BudgetedBuffer, ChargedBytes, DataKind};
use nervix_models::{
    ConnectorEvent, ElasticsearchDataStreamName, ElasticsearchIndexName, EmitterBatchPolicy,
    EmitterEntityKind, ExternalErrorCode,
};
use nervix_primitives::time::Instant;
use thiserror::Error;

use self::{
    client::{Client, ExchangeError, Reply},
    data_stream::{StreamError, StreamSnapshot},
    document::{Document, DocumentError},
    mapping::FieldEncoding,
    response::{BulkReply, FailureKind, ItemOutcome, ReplyShape, ServiceFailure},
    upload::UploadProgress,
};

const CONNECTOR: &str = "ELASTICSEARCH";
const NDJSON: &str = "application/x-ndjson";
/// Keep only the service facts used to settle a create. In particular, do not request error
/// details that may quote document contents or add unbounded shard failure objects.
const BULK_RESULT_FIELDS: &str = concat!(
    "errors,status,error.type,items.*._index,items.*._id,items.*.status,items.*.result,",
    "items.*._shards.total,items.*._shards.successful,items.*._shards.failed,items.*.error.type",
);
const BULK_PARAMETERS: &[(&str, &str)] = &[
    ("filter_path", BULK_RESULT_FIELDS),
    ("include_source_on_error", "false"),
];
const STREAM_BULK_PARAMETERS: &[(&str, &str)] = &[
    BULK_PARAMETERS[0],
    BULK_PARAMETERS[1],
    ("require_data_stream", "true"),
];
const STREAM_METADATA_PARAMETERS: &[(&str, &str)] = &[(
    "filter_path",
    concat!(
        "data_streams.name,data_streams.timestamp_field.name,data_streams.index_mode,",
        "data_streams.indices.index_name,data_streams.indices.index_mode",
    ),
)];
const INDEX_SETTINGS_PARAMETERS: &[(&str, &str)] =
    &[("flat_settings", "true"), ("include_defaults", "true")];

/// The decided client, index, projection, identity and batch limits for one emitter instance.
pub struct ElasticsearchIndexEmitterConfig {
    pub client: ResolvedClientConfig,
    pub index: ElasticsearchIndexName,
    pub projection: SchemaRef,
    pub document_id: bool,
    pub batch: EmitterBatchPolicy,
}

/// The decided client, stream, projection, identity and batch limits for one stream emitter.
pub struct ElasticsearchDataStreamEmitterConfig {
    pub client: ResolvedClientConfig,
    pub stream: ElasticsearchDataStreamName,
    pub projection: SchemaRef,
    pub document_id: bool,
    pub batch: EmitterBatchPolicy,
}

enum Target {
    Index(ElasticsearchIndexName),
    DataStream(ElasticsearchDataStreamName),
}

impl Target {
    fn name(&self) -> &str {
        match self {
            Self::Index(index) => index.as_str(),
            Self::DataStream(stream) => stream.as_str(),
        }
    }

    fn description(&self) -> &'static str {
        match self {
            Self::Index(_) => "Elasticsearch index",
            Self::DataStream(_) => "Elasticsearch data stream",
        }
    }

    fn bulk_parameters(&self) -> &'static [(&'static str, &'static str)] {
        match self {
            Self::Index(_) => BULK_PARAMETERS,
            Self::DataStream(_) => STREAM_BULK_PARAMETERS,
        }
    }
}

struct VerifiedWrite {
    encodings: Vec<FieldEncoding>,
    stream_index: Option<String>,
}

struct BulkWriter {
    client: Client,
    target: Target,
    host: EmitterHost,
    fields: Vec<String>,
    projection: SchemaRef,
    id_column: Option<usize>,
    timestamp_column: Option<usize>,
    verified: Option<VerifiedWrite>,
    limits: RowRequestLimits,
    shard_shortfall: ConnectorEventCounter,
}

macro_rules! bulk_emitter {
    ($emitter:ident, $plan:ident, $kind:ident, $locator:ident, $target:ident) => {
        pub struct $emitter(BulkWriter);

        impl ConnectorDeclarations for $emitter {
            const DEFINED_NAMES: ConnectorDefinedNames = ElasticsearchDeclarations::DEFINED_NAMES;
        }

        impl EmitterConnector for $emitter {
            const KIND: EmitterEntityKind = $kind;
            type Plan = $plan;

            async fn open(plan: Self::Plan, host: EmitterHost) -> EmitterStartResult<Self> {
                let target = Target::$target(plan.$locator);
                let writer = BulkWriter::open(
                    target,
                    plan.client,
                    plan.projection,
                    plan.document_id,
                    plan.batch,
                    host,
                )
                .await?;
                Ok(Self(writer))
            }
        }

        #[async_trait::async_trait]
        impl EmitterLifecycle for $emitter {
            fn kind(&self) -> EmitterEntityKind {
                Self::KIND
            }

            fn needs_resume(&mut self) -> bool {
                self.0.verified.is_none()
            }

            fn suspend(&mut self) -> EmitterLifecycleStep<'_, ()> {
                self.0.verified = None;
                EmitterLifecycleStep::ready(Ok(()))
            }

            fn verify_entity(&mut self) -> Option<EntityVerification<'_>> {
                self.0.verify_entity()
            }

            async fn finish(&mut self, _deadline: Instant) -> EmitterFinishResult {
                Ok(EmitterFinish::NothingHeld)
            }
        }

        #[async_trait::async_trait]
        impl RowEmitter for $emitter {
            async fn publish(&mut self, rows: MappedEmitterRows<'_>) -> Outcome {
                self.0.publish(rows).await
            }
        }
    };
}

bulk_emitter!(
    ElasticsearchIndexEmitter,
    ElasticsearchIndexEmitterConfig,
    INDEX_WRITER,
    index,
    Index
);
bulk_emitter!(
    ElasticsearchDataStreamEmitter,
    ElasticsearchDataStreamEmitterConfig,
    DATA_STREAM_WRITER,
    stream,
    DataStream
);

impl BulkWriter {
    async fn open(
        target: Target,
        config: ResolvedClientConfig,
        projection: SchemaRef,
        document_id: bool,
        batch: EmitterBatchPolicy,
        host: EmitterHost,
    ) -> EmitterStartResult<Self> {
        let count = projection.fields().len();
        let id_column = document_id.then(|| {
            count
                .checked_sub(1)
                .assured("the last projected field holds DOCUMENT ID")
        });
        let fields = projection
            .fields()
            .iter()
            .take(id_column.unwrap_or(count))
            .map(|field| field.name().to_owned())
            .collect();
        let timestamp_column = if matches!(target, Target::DataStream(_)) {
            match projection.column_with_name(DATA_STREAM_TIMESTAMP.key) {
                Some((position, field))
                    if Some(position) != id_column
                        && matches!(
                            field.data_type(),
                            DataType::Timestamp(TimeUnit::Nanosecond, _)
                        ) =>
                {
                    Some(position)
                }
                _ => {
                    return Err(Report::new(DocumentError::Timestamp).change_context(
                        EmitterOpenError::InvalidConfiguration {
                            connector: CONNECTOR,
                        },
                    ));
                }
            }
        } else {
            None
        };
        let client = Client::open(config, &host).await?;
        let shard_shortfall = host
            .event_counter(ConnectorEvent::ElasticsearchCreateWithShardShortfall)
            .change_context(EmitterOpenError::Initialize {
                connector: CONNECTOR,
            })?;
        let item_bytes: u64 = BULK_REPLY_ITEM_BYTES.arch_into();
        let max_items = (MAX_BULK_REPLY_BYTES - BULK_REPLY_ENVELOPE_BYTES) / item_bytes;
        let max_items = usize::try_from(max_items)
            .ok()
            .and_then(NonZeroUsize::new)
            .assured("the bulk reply limit holds a positive number of items");
        let limits = RowRequestLimits::from(batch).with_native_rows(max_items);
        Ok(Self {
            client,
            target,
            host,
            fields,
            projection,
            id_column,
            timestamp_column,
            verified: None,
            limits,
            shard_shortfall,
        })
    }
    fn verify_entity(&mut self) -> Option<EntityVerification<'_>> {
        if self.verified.is_some() {
            return None;
        }
        Some(Box::pin(async move {
            self.verified = Some(self.verify_target().await?);
            Ok(())
        }))
    }

    async fn verify_target(&self) -> error_stack::Result<VerifiedWrite, EntityVerificationError> {
        let stream_index = match &self.target {
            Target::Index(index) => {
                let resolved = self
                    .metadata(&["_resolve", "index", index.as_str()], &[])
                    .await?;
                mapping::verify_target(index.as_str(), resolved.as_slice())
                    .change_context_lazy(|| self.incompatible())?;
                None
            }
            Target::DataStream(stream) => {
                let metadata = self
                    .metadata(
                        &["_data_stream", stream.as_str()],
                        STREAM_METADATA_PARAMETERS,
                    )
                    .await?;
                let snapshot = StreamSnapshot::decode(stream.as_str(), metadata.as_slice())
                    .change_context_lazy(|| self.incompatible())?;
                Some(snapshot.into_write_index())
            }
        };
        let index = stream_index
            .as_deref()
            .unwrap_or_else(|| self.target.name());
        let metadata = self.metadata(&[index], INDEX_SETTINGS_PARAMETERS).await?;
        let encodings = self.verify_mappings(index, metadata.as_slice())?;
        Ok(VerifiedWrite {
            encodings,
            stream_index,
        })
    }

    fn verify_mappings(
        &self,
        index: &str,
        metadata: &[u8],
    ) -> error_stack::Result<Vec<FieldEncoding>, EntityVerificationError> {
        let fields = self
            .fields
            .iter()
            .zip(self.projection.fields())
            .map(|(name, field)| (name.as_str(), field.data_type()));
        mapping::verify_mappings(index, fields, metadata)
            .change_context_lazy(|| self.incompatible())
    }

    async fn metadata(
        &self,
        segments: &[&str],
        params: &[(&str, &str)],
    ) -> error_stack::Result<BudgetedBuffer, EntityVerificationError> {
        let reservation = self
            .host
            .executor()
            .reserve(DataKind::Completion, MAX_INDEX_METADATA_BYTES)
            .await
            .change_context_lazy(|| self.unavailable())?;
        let mut buffer = BudgetedBuffer::with_limit(reservation, MAX_INDEX_METADATA_BYTES);
        self.get_metadata(segments, params, &mut buffer).await?;
        Ok(buffer)
    }

    async fn get_metadata(
        &self,
        segments: &[&str],
        params: &[(&str, &str)],
        buffer: &mut BudgetedBuffer,
    ) -> error_stack::Result<(), EntityVerificationError> {
        let lookup = self.client.request(Method::GET, segments, params);
        let reply = self
            .client
            .exchange(lookup, buffer, &UploadProgress::default())
            .await
            .result
            .change_context_lazy(|| self.unavailable())?;
        if reply.status == StatusCode::NOT_FOUND {
            return Err(Report::new(EntityVerificationError::Missing(
                MissingExternalEntity {
                    kind: self.target.description(),
                    name: self.target.name().to_owned(),
                },
            )));
        }
        if let Some(error) = reply.interrupted {
            return Err(error.change_context(self.unavailable()));
        }
        if reply.status == StatusCode::OK {
            return Ok(());
        }
        let context = match reply.status {
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => EntityVerificationError::Refused {
                kind: self.target.description(),
                name: self.target.name().to_owned(),
            },
            StatusCode::BAD_REQUEST => self.incompatible(),
            _ => self.unavailable(),
        };
        Err(Report::new(ExchangeError::Status {
            status: reply.status,
        })
        .change_context(context))
    }

    fn incompatible(&self) -> EntityVerificationError {
        EntityVerificationError::Incompatible {
            kind: self.target.description(),
            name: self.target.name().to_owned(),
        }
    }

    fn unavailable(&self) -> EntityVerificationError {
        EntityVerificationError::Unavailable {
            kind: self.target.description(),
            name: self.target.name().to_owned(),
        }
    }

    fn document<'a>(
        &'a self,
        rows: &MappedEmitterRows<'a>,
        member: MappedEmitterMember,
    ) -> Document<'a> {
        Document {
            batch: rows.carriers[member.carrier].batch,
            row: member.row,
            fields: &self.fields,
            encodings: &self
                .verified
                .as_ref()
                .assured("a publish follows successful verification")
                .encodings,
            id_column: self.id_column,
            timestamp_column: self.timestamp_column,
        }
    }
}

#[derive(Debug, Error)]
enum BulkError {
    #[error("the bulk create size exceeds the addressable byte count")]
    Size,
    #[error("the bulk create could not be admitted")]
    Admission,
    #[error("Elasticsearch refused the request or an item with HTTP {status} ({code})")]
    Refusal { status: u16, code: String },
    #[error("Elasticsearch returned an incomplete or invalid set of create results")]
    InvalidReply,
}

impl BulkError {
    fn refused(error: &ServiceFailure) -> Self {
        Self::Refusal {
            status: error.status,
            code: error.code().to_owned(),
        }
    }
}

fn external_refusal(
    failure: &ServiceFailure,
    context: EmitterWriteError,
) -> Report<EmitterWriteError> {
    let report = Report::new(BulkError::refused(failure)).change_context(context);
    match ExternalErrorCode::new(failure.code()) {
        Some(code) => report.attach(code),
        None => report,
    }
}

fn publish_error() -> EmitterWriteError {
    EmitterWriteError::Publish {
        connector: CONNECTOR,
    }
}

fn configuration_error() -> EmitterWriteError {
    EmitterWriteError::Misconfigured {
        connector: CONNECTOR,
    }
}

type Outcome = PerRecordOutcome<EmitterRecordPosition>;

struct Member<'a> {
    row: MappedEmitterMember,
    id: Option<&'a str>,
    bytes: u64,
}

#[derive(Default)]
struct CountBytes(u64);

impl io::Write for CountBytes {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 = self.0.checked_add(bytes.len().arch_into()).ok_or_else(|| {
            io::Error::other("the create size exceeds the addressable byte count")
        })?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

enum RequestEnd {
    Settled,
    Subdivide(Option<ServiceFailure>),
    Interrupted { repair_index: bool },
}

struct StreamPublication<'a> {
    write_index: &'a mut String,
    metadata: BudgetedBuffer,
}

struct ReplyBuffers<'a> {
    bulk: BudgetedBuffer,
    stream: Option<StreamPublication<'a>>,
}

struct CheckedReply {
    bulk: BulkReply,
    verification_error: Option<Report<EntityVerificationError>>,
}

impl BulkWriter {
    async fn publish(&mut self, rows: MappedEmitterRows<'_>) -> Outcome {
        let mut outcome = Outcome::empty();
        if !rows.carriers.is_empty() && self.verified.is_none() {
            outcome.fail(Report::new(EmitterWriteError::NotInitialized {
                connector: CONNECTOR,
            }));
            return outcome;
        }
        let mut stream_index = self
            .verified
            .as_ref()
            .and_then(|verified| verified.stream_index.clone());
        if self
            .publish_verified(&rows, &mut outcome, &mut stream_index)
            .await
        {
            self.verified = None;
        } else if let Some(verified) = &mut self.verified {
            verified.stream_index = stream_index;
        }
        outcome
    }
}

impl BulkWriter {
    /// True when the next publish must verify the index again.
    async fn publish_verified(
        &self,
        rows: &MappedEmitterRows<'_>,
        outcome: &mut Outcome,
        stream_index: &mut Option<String>,
    ) -> bool {
        if rows.member_count() == 0 {
            return false;
        }
        // The projection remains in the host's original Arrow carriers. One bounded set of row
        // positions and borrowed IDs accompanies the encoded bytes and the reply.
        let per_member: u64 = (std::mem::size_of::<Member<'_>>()
            + std::mem::size_of::<MappedEmitterMember>()
            + std::mem::size_of::<Range<usize>>()
            + std::mem::size_of::<Option<&str>>()
            + std::mem::size_of::<ItemOutcome>()
            + std::mem::size_of::<EmitterRecordPosition>()
            + std::mem::size_of::<RejectedEmitterMember<EmitterRecordPosition>>()
            + std::mem::size_of::<RowRequest<()>>())
        .arch_into();
        let count: u64 = rows.member_count().arch_into();
        let reply_items: u64 = rows
            .member_count()
            .min(self.limits.max_rows().get())
            .arch_into();
        let reply_bytes = reply_items
            .checked_mul(BULK_REPLY_ITEM_BYTES.arch_into())
            .and_then(|bytes| bytes.checked_add(BULK_REPLY_ENVELOPE_BYTES))
            .assured("the row divider bounds the maximum admitted reply");
        let metadata_bytes = match stream_index {
            Some(_) => MAX_INDEX_METADATA_BYTES,
            None => 0,
        };
        let reply_workspace = reply_bytes
            .checked_add(metadata_bytes)
            .assured("the bounded replies together fit in the completion byte count");
        let Some(bytes) = count
            .checked_mul(per_member)
            .and_then(|bytes| bytes.checked_add(reply_workspace))
        else {
            outcome.fail(Report::new(BulkError::Size).change_context(publish_error()));
            return false;
        };
        let executor = self.host.executor();
        let mut workspace = match executor.reserve(DataKind::Completion, bytes).await {
            Ok(reservation) => reservation,
            Err(error) => {
                outcome.fail(
                    error
                        .change_context(BulkError::Admission)
                        .change_context(publish_error()),
                );
                return false;
            }
        };
        let reply_reservation = workspace
            .split_off(reply_bytes)
            .assured("completion admission covers the reply and the other retained shapes");
        let stream = match stream_index {
            Some(write_index) => {
                // Admit the metadata with the bulk reply so a rollover check can never wait for
                // completion memory held by the reply it is checking.
                let reservation = workspace
                    .split_off(metadata_bytes)
                    .assured("completion admission includes the stream metadata reply");
                Some(StreamPublication {
                    write_index,
                    metadata: BudgetedBuffer::with_limit(reservation, metadata_bytes),
                })
            }
            None => None,
        };
        let mut replies = ReplyBuffers {
            bulk: BudgetedBuffer::with_limit(reply_reservation, reply_bytes),
            stream,
        };
        let members = self.measure_documents(rows, outcome).await;
        let requests = self.limits.try_divide(members.len(), |range| {
            let size = Self::measure(&members[range])?;
            Ok::<_, Report<BulkError>>(MeasuredRequest { size, request: () })
        });
        let requests = match requests {
            Ok(requests) => requests,
            Err(error) => {
                outcome.fail(error.change_context(publish_error()));
                return false;
            }
        };
        self.host.record_payload_subdivisions(requests.subdivisions);
        let mut work = VecDeque::from(requests.requests);
        while let Some(request) = work.pop_front() {
            nervix_primitives::task::consume_budget().await;
            match request {
                RowRequest::Oversize { member, oversize } => {
                    let row = members[member].row;
                    outcome.reject(oversize.rejected(
                        rows.position(row),
                        rows.occurred_at(row),
                        "Elasticsearch bulk create",
                    ));
                }
                RowRequest::Write {
                    members: range,
                    size,
                    ..
                } => {
                    match self
                        .write_request(rows, &members[range.clone()], size, &mut replies, outcome)
                        .await
                    {
                        RequestEnd::Settled => {}
                        RequestEnd::Subdivide(error) if range.len() == 1 => {
                            let row = members[range.start].row;
                            outcome.reject(RejectedEmitterMember::over_destination_limit(
                                rows.position(row),
                                rows.occurred_at(row),
                                "Elasticsearch refused this document because its request was too \
                                 large"
                                    .to_owned(),
                                error
                                    .as_ref()
                                    .and_then(|error| ExternalErrorCode::new(error.code())),
                            ));
                        }
                        RequestEnd::Subdivide(_) => {
                            self.host.record_payload_subdivisions(1);
                            let middle = range
                                .start
                                .checked_add(range.len().div_ceil(2))
                                .assured("half a request ends inside it");
                            for part in [middle..range.end, range.start..middle] {
                                let size = Self::measure(&members[part.clone()])
                                    .assured("a part is no larger than the measured whole request");
                                work.push_front(RowRequest::Write {
                                    members: part,
                                    size,
                                    request: (),
                                });
                            }
                        }
                        RequestEnd::Interrupted { repair_index } => return repair_index,
                    }
                }
            }
        }
        false
    }

    async fn measure_documents<'a>(
        &'a self,
        rows: &MappedEmitterRows<'a>,
        outcome: &mut Outcome,
    ) -> Vec<Member<'a>> {
        let mut members = Vec::with_capacity(rows.member_count());
        for row in rows.members() {
            nervix_primitives::task::consume_budget().await;
            let document = self.document(rows, row);
            let mut size = CountBytes::default();
            let measured = match document.id() {
                Ok(id) => document.write(id, &mut size).map(|()| Member {
                    row,
                    id,
                    bytes: size.0,
                }),
                Err(error) => Err(error),
            };
            match measured {
                Ok(member) => members.push(member),
                Err(error) => outcome.reject(RejectedEmitterMember::unrepresentable(
                    rows.position(row),
                    rows.occurred_at(row),
                    error.current_context().to_string(),
                )),
            }
        }
        members
    }

    fn measure(members: &[Member<'_>]) -> error_stack::Result<u64, BulkError> {
        members.iter().try_fold(0_u64, |total, member| {
            total
                .checked_add(member.bytes)
                .ok_or_else(|| Report::new(BulkError::Size))
        })
    }

    async fn write_request(
        &self,
        rows: &MappedEmitterRows<'_>,
        members: &[Member<'_>],
        size: u64,
        buffers: &mut ReplyBuffers<'_>,
        outcome: &mut Outcome,
    ) -> RequestEnd {
        let encoded = self.encode_request(rows, members, size).await;
        let (bytes, positions) = match encoded {
            Ok(encoded) => encoded,
            Err(error) => {
                outcome.fail(error);
                return RequestEnd::Interrupted {
                    repair_index: false,
                };
            }
        };
        self.host
            .record_prepared_payload(EmitterPayloadMeasurement::sized(
                members.len().arch_into(),
                size,
            ));
        let progress = UploadProgress::default();
        let request = self
            .client
            .request(
                Method::POST,
                &[self.target.name(), "_bulk"],
                self.target.bulk_parameters(),
            )
            .header(header::CONTENT_TYPE, NDJSON)
            .header(header::CONTENT_LENGTH, size)
            .body(progress.body(bytes, positions));
        let exchange = self
            .client
            .exchange(request, &mut buffers.bulk, &progress)
            .await;
        let offered = &members[..exchange.offered];
        match exchange.result {
            Ok(reply) if reply.status == StatusCode::OK => {
                let ids: Vec<_> = members.iter().map(|member| member.id).collect();
                let body = buffers.bulk.as_slice();
                let checked = match &mut buffers.stream {
                    Some(stream) => self.check_stream_reply(&ids, body, stream).await,
                    None => CheckedReply {
                        bulk: BulkReply::decode(self.target.name(), &ids, body),
                        verification_error: None,
                    },
                };
                self.settle_items(rows, members, offered, reply, checked, outcome)
            }
            Ok(reply) => {
                Self::settle_request_failure(rows, offered, reply, buffers.bulk.as_slice(), outcome)
            }
            Err(error) => {
                outcome.fail_in_flight(
                    error.change_context(publish_error()),
                    offered.iter().map(|member| rows.position(member.row)),
                );
                RequestEnd::Interrupted {
                    repair_index: false,
                }
            }
        }
    }

    async fn check_stream_reply(
        &self,
        ids: &[Option<&str>],
        body: &[u8],
        stream: &mut StreamPublication<'_>,
    ) -> CheckedReply {
        let mut bulk = BulkReply::decode_stream(stream.write_index, None, ids, body);
        if bulk.shape != ReplyShape::UnverifiedBackingIndex {
            return CheckedReply {
                bulk,
                verification_error: None,
            };
        }
        let snapshot = self.stream_snapshot(&mut stream.metadata).await;
        let snapshot = match snapshot {
            Ok(snapshot) => snapshot,
            Err(error) => {
                return CheckedReply {
                    bulk,
                    verification_error: Some(error),
                };
            }
        };
        // Keep the index verified before sending, even if retention removed it from the metadata.
        bulk = BulkReply::decode_stream(stream.write_index, Some(&snapshot), ids, body);
        let current = snapshot.into_write_index();
        let verification_error = self.adopt_stream_index(stream, current).await.err();
        CheckedReply {
            bulk,
            verification_error,
        }
    }

    async fn stream_snapshot(
        &self,
        metadata: &mut BudgetedBuffer,
    ) -> error_stack::Result<StreamSnapshot, EntityVerificationError> {
        let name = self.target.name();
        self.get_metadata(
            &["_data_stream", name],
            STREAM_METADATA_PARAMETERS,
            metadata,
        )
        .await?;
        StreamSnapshot::decode(name, metadata.as_slice())
            .change_context_lazy(|| self.incompatible())
    }

    async fn adopt_stream_index(
        &self,
        stream: &mut StreamPublication<'_>,
        current: String,
    ) -> error_stack::Result<(), EntityVerificationError> {
        if current == *stream.write_index {
            return Ok(());
        }
        self.get_metadata(&[&current], INDEX_SETTINGS_PARAMETERS, &mut stream.metadata)
            .await?;
        let encodings = self.verify_mappings(&current, stream.metadata.as_slice())?;
        let verified = self
            .verified
            .as_ref()
            .assured("a publish follows successful verification");
        if encodings != verified.encodings {
            return Err(
                Report::new(StreamError::ChangedMapping).change_context(self.incompatible())
            );
        }
        *stream.write_index = current;
        Ok(())
    }

    async fn encode_request(
        &self,
        rows: &MappedEmitterRows<'_>,
        members: &[Member<'_>],
        size: u64,
    ) -> error_stack::Result<(Bytes, Vec<Range<usize>>), EmitterWriteError> {
        let reservation = self
            .host
            .executor()
            .reserve(DataKind::Emitting, size)
            .await
            .change_context(BulkError::Admission)
            .change_context_lazy(publish_error)?;
        let mut body = BudgetedBuffer::with_limit(reservation, size);
        let mut positions = Vec::with_capacity(members.len());
        for member in members {
            nervix_primitives::task::consume_budget().await;
            let start = body.len();
            self.document(rows, member.row)
                .write(member.id, &mut body)
                .change_context_lazy(publish_error)?;
            positions.push(start..body.len());
        }
        let (bytes, charge) = body.into_parts();
        Ok((
            Bytes::from_owner(ChargedBytes::from_owned(bytes, charge)),
            positions,
        ))
    }

    fn settle_request_failure(
        rows: &MappedEmitterRows<'_>,
        offered: &[Member<'_>],
        reply: Reply,
        body: &[u8],
        outcome: &mut Outcome,
    ) -> RequestEnd {
        if reply.interrupted.is_none()
            && let Some(error) = ServiceFailure::decode_request_error(reply.status.as_u16(), body)
        {
            match error.kind() {
                FailureKind::DestinationLimit => return RequestEnd::Subdivide(Some(error)),
                FailureKind::Misconfigured => {
                    outcome.fail(external_refusal(&error, configuration_error()));
                    return RequestEnd::Interrupted { repair_index: true };
                }
                FailureKind::Retry => {
                    outcome.fail(with_backoff(
                        external_refusal(&error, publish_error()),
                        reply.backoff,
                    ));
                    return RequestEnd::Interrupted {
                        repair_index: false,
                    };
                }
                _ => {}
            }
        }
        if reply.status == StatusCode::PAYLOAD_TOO_LARGE && offered.is_empty() {
            return RequestEnd::Subdivide(None);
        }
        // A bare status proves nothing about a document that the HTTP client already took.
        if offered.is_empty()
            && matches!(
                reply.status,
                StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN
            )
        {
            outcome.fail(
                Report::new(ExchangeError::Status {
                    status: reply.status,
                })
                .change_context(configuration_error()),
            );
            return RequestEnd::Interrupted { repair_index: true };
        }
        let error = reply.interrupted.unwrap_or_else(|| {
            Report::new(ExchangeError::Status {
                status: reply.status,
            })
        });
        outcome.fail_in_flight(
            error.change_context(publish_error()),
            offered.iter().map(|member| rows.position(member.row)),
        );
        RequestEnd::Interrupted {
            repair_index: false,
        }
    }

    fn settle_items(
        &self,
        rows: &MappedEmitterRows<'_>,
        members: &[Member<'_>],
        offered: &[Member<'_>],
        reply: Reply,
        checked: CheckedReply,
        outcome: &mut Outcome,
    ) -> RequestEnd {
        let CheckedReply {
            bulk: decoded,
            verification_error,
        } = checked;
        let mut undecided = Vec::new();
        let mut retry = None;
        let mut misconfigured = None;
        let verified = decoded.items.len().min(offered.len());
        for (item, member) in decoded.items.into_iter().zip(offered) {
            let position = rows.position(member.row);
            match item {
                ItemOutcome::Created { shard_shortfall } => {
                    if shard_shortfall {
                        self.shard_shortfall.increment();
                    }
                    outcome.deliver(position);
                }
                ItemOutcome::Refused(error) => match error.kind() {
                    FailureKind::Rejected => outcome.reject(RejectedEmitterMember::external(
                        position,
                        rows.occurred_at(member.row),
                        BulkError::refused(&error).to_string(),
                        ExternalErrorCode::new(error.code()),
                    )),
                    FailureKind::DestinationLimit => {
                        outcome.reject(RejectedEmitterMember::over_destination_limit(
                            position,
                            rows.occurred_at(member.row),
                            BulkError::refused(&error).to_string(),
                            ExternalErrorCode::new(error.code()),
                        ))
                    }
                    FailureKind::Retry => {
                        retry.get_or_insert(error);
                    }
                    FailureKind::Misconfigured => {
                        misconfigured.get_or_insert(error);
                    }
                    FailureKind::Uncertain => undecided.push(position),
                },
            }
        }
        undecided.extend(
            offered[verified..]
                .iter()
                .map(|member| rows.position(member.row)),
        );
        let repair_index = misconfigured.is_some() || verification_error.is_some();
        let retry_hint = retry.as_ref().and(reply.backoff);
        let write_error = if let Some(error) = misconfigured {
            Some(external_refusal(&error, configuration_error()))
        } else if let Some(error) = verification_error {
            let context = if matches!(
                error.current_context(),
                EntityVerificationError::Unavailable { .. }
            ) {
                publish_error()
            } else {
                configuration_error()
            };
            Some(error.change_context(context))
        } else if let Some(error) = retry {
            Some(external_refusal(&error, publish_error()))
        } else if let Some(error) = reply.interrupted {
            Some(error.change_context(publish_error()))
        } else if decoded.shape != ReplyShape::Complete
            || offered.len() != members.len()
            || !undecided.is_empty()
        {
            Some(Report::new(BulkError::InvalidReply).change_context(publish_error()))
        } else {
            None
        };
        if let Some(error) = write_error {
            outcome.fail_in_flight(with_backoff(error, retry_hint), undecided);
            return RequestEnd::Interrupted { repair_index };
        }
        RequestEnd::Settled
    }
}

fn with_backoff(
    error: Report<EmitterWriteError>,
    hint: Option<BackoffHint>,
) -> Report<EmitterWriteError> {
    match hint {
        Some(hint) => error.attach(hint),
        None => error,
    }
}
