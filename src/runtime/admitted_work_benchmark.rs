//! Opaque drivers for measuring data-plane work the node admits through its bounded executor:
//! preparing a parametrized entrypoint input, encoding an emitter's rows through a codec
//! transformation, and flushing those rows through the production emitter host. The schemaful
//! JSON comparison measures its decoder directly.
//!
//! Layer: test harness.
//! - **Owns.** Opaque benchmark drivers and their initialized runtime contexts.
//! - **Depends on.** Runtime execution and its typed codec inputs.
//! - **Must not know.** Live graph placement or control-plane transaction ownership.
//!
//! This module only exists with the `benchmarks` feature. Its public surface exposes benchmark
//! operations and what they produced, never Nervix runtime carriers.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::num::NonZeroU64;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector_fake::{EmitterFamily, FakeEmitter, PublishAnswer, PublishScript};
use nervix_models::{
    BatchMessageLimit, ByteSizeUnit, CodecJaqFormat, CodecJaqTransformations, CodecWireFormat,
    CreateCodec, CreateJsonWireSchema, DecimalType, DomainClockAuthority, DomainConfig, DomainName,
    DomainNodeRef, DomainPace, DomainStartPoint, DomainState, DomainStatus, EmitterBatchPolicy,
    EmitterEntityKind, EmitterName, EmitterValueMapping, FieldName, JsonType, ModelKind,
    ParseAsType, PayloadSizeLimit, ResolvedCodecWireFormat, SchemaDefinition, SchemaName,
    Timestamp, WireSchemaField, WireSchemaStrictness,
};

use super::{
    BranchAckBoundary, BranchKey, CompiledCodec, DomainClockLifecycle, DomainRoutingSnapshot,
    EmitterConnector, EmitterConnectorContext, EmitterPublishBatch, Executor,
    IngestorAckRootTrackers, MappedRowEmitter, MappedRowWriteEmitter, MappedValuesProjection,
    MappedValuesProjectionInit, RelayMessage, RelayRecordBatch, Runtime, SharedRemoteAckTiming,
    emitter_encoding::{EncodedRecordEmitter, encode_pending_broker_payloads},
    prepare_parametrized_entrypoint_input,
};
use crate::{
    emitter_start_plan::{EmitterPlanLabel, MappedValuesPlan},
    runtime_ack::{AckOutcome, AckSet},
    runtime_schema::{
        CompiledSchema, JsonDecoder, RuntimeRecordBatch, RuntimeRecordMetadata, RuntimeRow,
        RuntimeValue, compile_codec, compile_schema, decode_with_codec,
    },
};

/// The runtime a driver blocks on. The executor's jobs run on its blocking pool, as on a node.
fn benchmark_runtime() -> nervix_primitives::runtime::Runtime {
    nervix_primitives::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .build()
        .assured("a two-worker runtime builds on every supported host")
}

/// The acknowledgement work for a producer batch whose rows all resolve successfully.
pub struct ClientProducerAcknowledgementBenchmark {
    runtime: nervix_primitives::runtime::Runtime,
    trackers: IngestorAckRootTrackers,
}

impl Default for ClientProducerAcknowledgementBenchmark {
    fn default() -> Self {
        Self {
            runtime: benchmark_runtime(),
            trackers: IngestorAckRootTrackers::detached(),
        }
    }
}

impl ClientProducerAcknowledgementBenchmark {
    /// Admit an acknowledgement, give each row its share and observe the batch's success.
    pub fn complete(&self, rows: usize) {
        let (root, completion) = self.trackers.tracked_root();
        let count = u32::try_from(rows).assured("the benchmark submits a bounded batch");
        let count = std::num::NonZeroU32::new(count).assured("the benchmark submits rows");
        let batch = root.attach_client_batch(count);
        let row_acks = batch.row_sets();
        root.ack_success();
        for row in row_acks {
            row.ack_success();
        }
        assert_eq!(self.runtime.block_on(completion.wait()), AckOutcome::Ack);
        assert_eq!(
            batch.completed(),
            nervix_models::ClientSubmissionOutcome::Completed
        );
    }
}

fn identifier<T>(raw: &str) -> T
where
    T: for<'a> TryFrom<&'a str>,
{
    match T::try_from(raw) {
        Ok(identifier) => identifier,
        Err(_) => panic!("benchmark identifier '{raw}' does not satisfy the identifier grammar"),
    }
}

/// A `tenant` string and an I64 `value`, the shape both drivers carry.
fn benchmark_schema() -> nervix_primitives::sync::Arc<CompiledSchema> {
    let field = |name: &str, ty: ParseAsType| nervix_models::SchemaField {
        name: identifier::<FieldName>(name),
        ty,
        optional: false,
        sensitive: false,
    };
    nervix_primitives::sync::Arc::new(compile_schema(
        SchemaDefinition {
            name: identifier::<SchemaName>("admitted_work_benchmark"),
            fields: vec![
                field("tenant", ParseAsType::String),
                field("value", ParseAsType::I64),
            ],
        }
        .as_ref(),
    ))
}

/// Decodes the same JSON record through the runtime's float and exact decimal paths.
pub struct JsonNumberDecodingBenchmark {
    codec: nervix_primitives::sync::Arc<CompiledCodec>,
    reader: JsonDecoder,
}

impl JsonNumberDecodingBenchmark {
    pub fn new(decimal: bool) -> Self {
        let name = identifier::<SchemaName>("number_benchmark");
        let field = identifier::<FieldName>("price");
        let ty = if decimal {
            ParseAsType::Decimal(DecimalType::new(20, 2).assured("the price has valid digits"))
        } else {
            ParseAsType::F64
        };
        let schema = SchemaDefinition {
            name: name.clone(),
            fields: vec![nervix_models::SchemaField {
                name: field.clone(),
                ty,
                optional: false,
                sensitive: false,
            }],
        };
        let wire = CreateJsonWireSchema {
            labels: Default::default(),
            name: identifier("number_json"),
            strictness: WireSchemaStrictness::Strict,
            fields: vec![WireSchemaField {
                name: field,
                ty: JsonType::Number,
                optional: false,
            }],
        };
        let codec = compile_codec(
            &CreateCodec {
                labels: Default::default(),
                name: identifier("number_codec"),
                wire_format: CodecWireFormat::Json {
                    wire_schema: wire.name.clone(),
                },
                schema: name,
                encoding_rules: Vec::new(),
            },
            nervix_primitives::sync::Arc::new(compile_schema(schema.as_ref())),
            ResolvedCodecWireFormat::Json((&wire).into()),
        )
        .assured("a JSON number binds both benchmark schema types");
        Self {
            codec,
            reader: JsonDecoder::default(),
        }
    }

    pub fn decode(&mut self, rows: usize) -> usize {
        let mut builder = self.codec.schema().batch_builder(rows);
        for _ in 0..rows {
            decode_with_codec(
                &self.codec,
                br#"{"price":1234567890123456.78}"#,
                &mut self.reader,
                &mut builder,
            )
            .assured("each record fits the benchmark schema");
        }
        builder
            .finish()
            .assured("every completed record contributes one row")
            .batch()
            .num_rows()
    }
}

/// Decodes schemaful `(tenant STRING, value I64)` JSON payloads through
/// [`super::ingest_group::PendingIngestGroup`] into either one full group or many single-row groups.
pub struct SchemafulIngestGroupDecodingBenchmark {
    codec: nervix_primitives::sync::Arc<CompiledCodec>,
    payloads: Vec<Vec<u8>>,
}

impl SchemafulIngestGroupDecodingBenchmark {
    pub fn new(total_rows: usize) -> Self {
        let schema = benchmark_schema();
        let wire = CreateJsonWireSchema {
            labels: Default::default(),
            name: identifier("ingest_group_json"),
            strictness: WireSchemaStrictness::Strict,
            fields: vec![
                WireSchemaField {
                    name: identifier("tenant"),
                    ty: JsonType::String,
                    optional: false,
                },
                WireSchemaField {
                    name: identifier("value"),
                    ty: JsonType::Integer,
                    optional: false,
                },
            ],
        };
        let codec = compile_codec(
            &CreateCodec {
                labels: Default::default(),
                name: identifier("ingest_group_codec"),
                wire_format: CodecWireFormat::Json {
                    wire_schema: wire.name.clone(),
                },
                schema: identifier("admitted_work_benchmark"),
                encoding_rules: Vec::new(),
            },
            schema,
            ResolvedCodecWireFormat::Json((&wire).into()),
        )
        .assured("the schemaful ingest group benchmark codec compiles");
        let payloads = (0..total_rows)
            .map(|seq| {
                format!(r#"{{"tenant":"tenant-{:04}","value":{seq}}}"#, seq % 64).into_bytes()
            })
            .collect();
        Self { codec, payloads }
    }

    /// Decodes all payloads into groups of `group_rows` messages, closing each group into rows.
    pub fn decode_groups(&self, group_rows: usize) -> usize {
        let projection = super::IngestMetadataProjection::none();
        let mut total = 0_usize;
        let mut pending = super::ingest_group::PendingIngestGroup::new(projection.clone());
        let metadata = nervix_connector::NoIngestMetadata(0);
        let ingested_at = Timestamp::from_unix_nanos(1);
        for payload in &self.payloads {
            pending
                .decode_schemaful(&self.codec, payload)
                .assured("each benchmark payload fits the schema");
            pending
                .accept_runs(
                    vec![super::IngestRun {
                        metadata: nervix_connector::IngestMetadataRow::headers(
                            &nervix_connector::NoIngestHeaders,
                            &metadata,
                        ),
                        acks: AckSet::empty(),
                        messages: 1,
                    }],
                    ingested_at,
                )
                .assured("each decoded benchmark row is accepted");
            if pending.len() >= group_rows {
                let closed = std::mem::replace(
                    &mut pending,
                    super::ingest_group::PendingIngestGroup::new(projection.clone()),
                );
                let rows = closed
                    .into_rows()
                    .assured("every accepted benchmark group closes into rows");
                total = total
                    .checked_add(rows.len())
                    .assured("benchmark row counts fit in usize");
            }
        }
        if !pending.is_empty() {
            let rows = pending
                .into_rows()
                .assured("trailing benchmark group closes into rows");
            total = total
                .checked_add(rows.len())
                .assured("benchmark row counts fit in usize");
        }
        total
    }
}

/// `rows` rows spread evenly over `branches` tenants, one relay batch per tenant, in tenant order.
fn tenant_batches(
    schema: &nervix_primitives::sync::Arc<CompiledSchema>,
    rows: usize,
    branches: usize,
) -> Vec<RelayRecordBatch> {
    let per_branch = rows
        .checked_div(branches)
        .assured("a benchmark has at least one branch");
    let mut batches = Vec::with_capacity(branches);
    for branch in 0..branches {
        let tenant = format!("tenant_{branch}");
        let key = BranchKey::from_fields([(
            identifier::<FieldName>("tenant"),
            RuntimeValue::String(tenant.clone()),
        )])
        .assured("a tenant key has one field");
        let values = (0..per_branch)
            .map(|row| i64::try_from(row).assured("a benchmark batch holds far fewer rows"))
            .collect::<Vec<_>>();
        let record_batch = arrow_array::RecordBatch::try_new(
            schema.arrow_schema(),
            vec![
                nervix_primitives::sync::StdArc::new(arrow_array::StringArray::from(vec![
                    tenant.as_str();
                    per_branch
                ])),
                nervix_primitives::sync::StdArc::new(arrow_array::Int64Array::from(values)),
            ],
        )
        .assured("the columns are built here for the schema declared beside them");
        let runtime_batch = nervix_primitives::sync::Arc::new(
            RuntimeRecordBatch::from_record_batch(schema.arrow_schema(), record_batch)
                .assured("the batch was built for this schema"),
        );
        let watermark = Timestamp::from_unix_nanos(1);
        let mut messages = Vec::with_capacity(per_branch);
        for row in 0..per_branch {
            messages.push(RelayMessage {
                key: Some(key.clone()),
                record: RuntimeRow::new(
                    nervix_primitives::sync::Arc::clone(&runtime_batch),
                    row,
                    RuntimeRecordMetadata::from_ingested_at_watermarks(watermark, watermark),
                )
                .assured("the row index is inside the batch built above"),
                acks: AckSet::empty(),
            });
        }
        batches.push(
            RelayRecordBatch::from_messages(nervix_primitives::sync::Arc::clone(schema), messages)
                .assured("every message of one tenant shares its key and the schema"),
        );
    }
    batches
}

/// One parametrized entrypoint input, prepared into its branch batches through the executor as an
/// ingestor's route task prepares every input it forwards.
pub struct ParametrizedInputBenchmark {
    runtime: nervix_primitives::runtime::Runtime,
    executor: Executor,
    /// The remote acknowledgement timing a route task keeps from its start.
    ack_timing: SharedRemoteAckTiming,
    input: RelayRecordBatch,
}

impl ParametrizedInputBenchmark {
    /// An input of `rows` rows spread evenly over `branches` branch keys.
    pub fn new(rows: usize, branches: usize) -> Self {
        let schema = benchmark_schema();
        let input = RelayRecordBatch::concat(tenant_batches(&schema, rows, branches))
            .assured("the tenant batches share one schema");
        Self {
            runtime: benchmark_runtime(),
            executor: Executor::default(),
            ack_timing: SharedRemoteAckTiming::default(),
            input,
        }
    }

    /// Prepare one copy of the input, and answer how many branch batches it produced.
    pub fn prepare(&self) -> usize {
        let prepared = self.runtime.block_on(prepare_parametrized_entrypoint_input(
            &self.executor,
            &self.ack_timing,
            self.input.clone(),
            BranchAckBoundary::Preserve,
        ));
        match prepared {
            Ok(branches) => branches.len(),
            Err(_) => panic!("the benchmark input prepares into its branches"),
        }
    }
}

/// One emitter batch whose every row is encoded through an `ON EMITTING` JAQ program, as a record
/// emitter's rows are before they are published.
pub struct TransformedEncodingBenchmark {
    runtime: nervix_primitives::runtime::Runtime,
    context: EmitterConnectorContext,
    codec: nervix_primitives::sync::Arc<CompiledCodec>,
    batch: EmitterPublishBatch,
    rows: Vec<usize>,
}

impl TransformedEncodingBenchmark {
    /// A batch of `rows` rows of one tenant, encoded with an identity transformation.
    pub fn new(rows: usize) -> Self {
        Self::with_runtime(rows, FlushedEmitter::Records, benchmark_runtime)
    }

    fn with_runtime(
        rows: usize,
        flushed: FlushedEmitter,
        build_runtime: impl FnOnce() -> nervix_primitives::runtime::Runtime,
    ) -> Self {
        let schema = benchmark_schema();
        let format = flushed.codec_format();
        let transformations = CodecJaqTransformations {
            on_ingestion: None,
            on_emitting: Some(".".to_string()),
            on_emitting_batch: None,
        };
        let codec = compile_codec(
            &CreateCodec {
                labels: Default::default(),
                name: identifier("admitted_work_codec"),
                wire_format: CodecWireFormat::JaqNative {
                    format,
                    transformations: transformations.clone(),
                },
                schema: identifier("admitted_work_benchmark"),
                encoding_rules: Vec::new(),
            },
            nervix_primitives::sync::Arc::clone(&schema),
            ResolvedCodecWireFormat::JaqNative {
                format,
                transformations: &transformations,
            },
        )
        .assured("the identity program encodes the benchmark schema");
        let batch = tenant_batches(&schema, rows, 1)
            .into_iter()
            .next()
            .assured("one tenant yields one batch");
        let domain = identifier::<DomainName>("admitted_work");
        let lifecycle = DomainClockLifecycle::new(domain.clone());
        lifecycle.synchronize(
            &DomainState {
                labels: nervix_models::EntityLabels::default(),
                id: domain.clone(),
                config: DomainConfig {
                    pace: DomainPace::Unpaced,
                },
                status: DomainStatus::Running,
                start_version: 0,
                last_start: DomainStartPoint::Resume,
                clock: None,
                stop: None,
            },
            &DomainClockAuthority::initial(),
        );
        let clock = lifecycle
            .bind()
            .assured("the benchmark installs its unpaced domain clock above");
        let node_runtime = Runtime::new();
        let emitter = identifier::<EmitterName>("admitted_work_emitter");
        let key = nervix_models::DomainNodeUnitRef::single(DomainNodeRef::node_in(
            domain.clone(),
            ModelKind::Emitter,
            emitter.clone(),
        ));
        Self {
            runtime: build_runtime(),
            context: EmitterConnectorContext {
                routing: node_runtime
                    .stage_domain_routing(&domain, DomainRoutingSnapshot::default())
                    .shared(),
                metrics_dirty: node_runtime.branch_metrics_mark(
                    &domain,
                    ModelKind::Emitter,
                    &emitter,
                ),
                status: node_runtime.emitter_status(&key),
                readiness: node_runtime.register_emitter_readiness(&key),
                confirmation_waits: node_runtime.emitter_confirmation_counter(&key),
                interactions: node_runtime.inner.metrics.register_emitter_interactions(
                    &domain,
                    &emitter,
                    nervix_models::Unit::SINGLE,
                    None,
                    flushed.kind(),
                ),
                remote_ack_timing: node_runtime.remote_ack_timing().clone(),
                task_end: nervix_primitives::sync::CancellationToken::new(),
                client_stop: nervix_connector::ClientReceiveStop::default(),
                cut_report: nervix_primitives::sync::Arc::default(),
                lost_in_flight: None,
                executor: node_runtime.executor().clone(),
                exposition_registry: None,
                runtime: node_runtime,
                domain,
                emitter,
                unit: nervix_models::Unit::SINGLE,
                udfs: None,
                clock,
            },
            codec,
            batch: EmitterPublishBatch::new(
                identifier("admitted_work_relay"),
                batch,
                None,
                Timestamp::from_unix_nanos(1),
            )
            .assured("a batch without headers has no header count to mismatch"),
            rows: (0..rows).collect(),
        }
    }

    /// Encode every row of the batch once, and answer how many payloads were produced.
    pub fn encode(&self) -> usize {
        let encoded = self.runtime.block_on(encode_pending_broker_payloads(
            nervix_primitives::sync::Arc::clone(&self.codec),
            &self.context,
            &self.batch,
            self.rows.clone(),
        ));
        match encoded {
            Ok(payloads) => payloads.len(),
            Err(_) => panic!("the benchmark rows encode through the identity program"),
        }
    }
}

/// What a benchmarked emitter makes of the rows a flush gives it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FlushedEmitter {
    /// One JSON record for each row.
    Records,
    /// One payload of a batch codec for all of them.
    Batch(CodecJaqFormat),
    /// One write of their mapped `VALUES` columns, whose unresolved rows a later attempt maps again.
    MappedRows,
    /// Keyed writes of their mapped `VALUES` columns, which a later attempt repeats whole.
    KeyedRowWrites,
}

impl FlushedEmitter {
    /// The entity the emitter's interactions are counted for.
    fn kind(self) -> EmitterEntityKind {
        match self {
            Self::Records | Self::Batch(_) => nervix_connector_fake::Records::KIND,
            Self::MappedRows => nervix_connector_fake::Rows::KIND,
            Self::KeyedRowWrites => nervix_connector_fake::RowWrites::KIND,
        }
    }

    /// The format of the codec a record emitter encodes with. A database emitter has none, and the
    /// one the driver compiles for every emitter stays unused.
    fn codec_format(self) -> CodecJaqFormat {
        match self {
            Self::Batch(format) => format,
            Self::Records | Self::MappedRows | Self::KeyedRowWrites => CodecJaqFormat::Json,
        }
    }

    /// The production emitter around a scripted boundary that confirms every row.
    fn connector(
        self,
        rows: usize,
        codec: &nervix_primitives::sync::Arc<CompiledCodec>,
    ) -> Box<dyn EmitterConnector> {
        match self {
            Self::Records => Box::new(EncodedRecordEmitter {
                connector: Box::new(confirming::<nervix_connector_fake::Records>()),
                codec: nervix_primitives::sync::Arc::clone(codec),
                batch: None,
            }),
            Self::Batch(_) => {
                let max_messages = BatchMessageLimit::try_from(
                    u32::try_from(rows).assured("the benchmark row count fits a batch limit"),
                )
                .assured("the benchmark has at least one row");
                let max_size = PayloadSizeLimit::new(NonZeroU64::MIN, ByteSizeUnit::MiB)
                    .assured("one mebibyte fits a payload limit");
                Box::new(EncodedRecordEmitter {
                    connector: Box::new(confirming::<nervix_connector_fake::Records>()),
                    codec: nervix_primitives::sync::Arc::clone(codec),
                    batch: Some(EmitterBatchPolicy {
                        max_messages,
                        max_size,
                    }),
                })
            }
            Self::MappedRows => Box::new(MappedRowEmitter::new(
                Box::new(confirming::<nervix_connector_fake::Rows>()),
                self.mapped_values(),
            )),
            Self::KeyedRowWrites => Box::new(MappedRowWriteEmitter::new(
                Box::new(confirming::<nervix_connector_fake::RowWrites>()),
                self.mapped_values(),
            )),
        }
    }

    /// The `VALUES` of a benchmarked database emitter: a column passed through and a computed one.
    fn mapped_values(self) -> MappedValuesProjection {
        let emitter = identifier::<EmitterName>("admitted_work_emitter");
        let schema = benchmark_schema();
        let value = |column: &str, expression: &str| EmitterValueMapping {
            column: column.to_string(),
            expression: nervix_plexus::parse_expression(expression)
                .assured("the benchmark's VALUES expressions are valid Plexus"),
        };
        let mapping = MappedValuesPlan::decide(
            &emitter,
            &EmitterPlanLabel::new(self.kind().connector()),
            &[
                value("tenant", "input.tenant"),
                value("doubled", "input.value * 2"),
            ],
            None,
        )
        .assured("the benchmark's VALUES lower without a store's encodings");
        MappedValuesProjection::compile(MappedValuesProjectionInit {
            vm_settings: nervix_vm::VmSettings::default(),
            emitter: &emitter,
            mapping: &mapping,
            input_schema: schema.arrow_schema(),
            input_sensitivity: schema.vm_sensitivity(),
            udfs: None,
        })
        .assured("the benchmark's VALUES read the fields of its schema")
    }
}

/// A scripted boundary that confirms everything it is given.
fn confirming<F: EmitterFamily>() -> FakeEmitter<F> {
    FakeEmitter::new(PublishScript::Repeat(PublishAnswer::ConfirmAll))
}

/// One retained emitter and buffer, with all rows confirmed by the scripted boundary of its kind.
/// Construction and handle registration stay outside the measured flush.
pub struct EmitterFlushBenchmark {
    work: TransformedEncodingBenchmark,
    connector: super::emitter_publishing::EmitterConnectorState,
    buffer: super::emitter_buffer::EmitterBatchBuffer,
    faults: crate::ConfiguredFaultInjection,
    backoff: super::RuntimeReconnectBackoff,
    _shutdown: nervix_primitives::sync::watch::Sender<bool>,
    shutdown_rx: nervix_primitives::sync::watch::Receiver<bool>,
    _stop: nervix_primitives::sync::watch::Sender<Option<nervix_primitives::time::Instant>>,
    stop_rx: nervix_primitives::sync::watch::Receiver<Option<nervix_primitives::time::Instant>>,
}

impl EmitterFlushBenchmark {
    /// A flush of `rows` rows through `flushed`.
    pub fn new(rows: usize, flushed: FlushedEmitter) -> Self {
        let work = TransformedEncodingBenchmark::with_runtime(rows, flushed, || {
            nervix_primitives::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_time()
                .build()
                .assured("the flush host runs on a two-worker runtime with timers")
        });
        let connector = super::emitter_publishing::EmitterConnectorState::opened(
            flushed.connector(rows, &work.codec),
        );
        let buffer = super::emitter_buffer::EmitterBatchBuffer::new(
            &work.context,
            &nervix_models::FlushPolicy::Each {
                interval: "1s".to_string(),
                max_batch_size: "1B".to_string(),
            },
            nervix_primitives::sync::Arc::new(
                super::emitter_buffer::EmitterBufferedMessages::default(),
            ),
        );
        let (shutdown, shutdown_rx) = nervix_primitives::sync::watch::channel(false);
        let (stop, stop_rx) = nervix_primitives::sync::watch::channel(None);
        Self {
            work,
            connector,
            buffer,
            faults: crate::ConfiguredFaultInjection::default(),
            backoff: super::RuntimeReconnectBackoff::default(),
            _shutdown: shutdown,
            shutdown_rx,
            _stop: stop,
            stop_rx,
        }
    }

    /// Buffer, encode or map, and publish one batch through the same owner that flushes a running
    /// emitter. The returned delivered-row count is the benchmark's complete publication oracle.
    pub fn flush(&mut self) -> u64 {
        // The benchmarked emitter declares no GIVE UP AFTER, as the running emitter it measures.
        let mut give_up = super::emitter_retry::EmitterGiveUp::new(None);
        let mut control = super::emitter_publishing::EmitterPublishControl {
            fault_injection: &self.faults,
            shutdown_rx: &mut self.shutdown_rx,
            stop_rx: &mut self.stop_rx,
            backoff: &mut self.backoff,
            give_up: &mut give_up,
        };
        let result = self.work.runtime.block_on(self.connector.publish_batch(
            &self.work.context,
            &mut control,
            &mut self.buffer,
            self.work.batch.clone(),
        ));
        match result {
            Ok(Some(report)) => report.messages,
            Ok(None) => panic!("every benchmark batch exceeds its one-byte flush boundary"),
            Err(failure) => panic!("the benchmark flush failed: {:#}", failure.error()),
        }
    }
}

/// How a decoding benchmark's payload holds its records.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JaqPayloadShape {
    /// One JSON object per line, each of which unfolds into one message.
    Lines,
    /// One JSON array of every record, which `.[]` unfolds into one message per element.
    Array,
}

impl JaqPayloadShape {
    /// The name a benchmark reports for this shape.
    pub fn name(self) -> &'static str {
        match self {
            Self::Lines => "lines",
            Self::Array => "array",
        }
    }
}

/// One JSON payload decoded through a JAQ JSON codec's `ON INGESTION` program into ingest groups, as
/// an ingestor's batch decoding reads it: piece by piece behind the data-path semaphore, every
/// group's rows dropped once it fills, as a flush takes them.
pub struct JaqDecodingBenchmark {
    runtime: nervix_primitives::runtime::Runtime,
    node: Runtime,
    codec: nervix_primitives::sync::Arc<CompiledCodec>,
    payload: Vec<u8>,
    row_bound: usize,
}

impl JaqDecodingBenchmark {
    /// A payload of `values` records held as `shape` says, each of which unfolds into one message,
    /// decoded into groups that close at `row_bound` rows.
    pub fn new(shape: JaqPayloadShape, values: usize, row_bound: usize) -> Self {
        let program = match shape {
            JaqPayloadShape::Lines => "{tenant: .tenant, value: .value}",
            JaqPayloadShape::Array => ".[] | {tenant: .tenant, value: .value}",
        };
        let transformations = CodecJaqTransformations {
            on_ingestion: Some(program.to_string()),
            on_emitting: None,
            on_emitting_batch: None,
        };
        let codec = compile_codec(
            &CreateCodec {
                labels: Default::default(),
                name: identifier("jaq_decoding_benchmark"),
                wire_format: CodecWireFormat::JaqNative {
                    format: CodecJaqFormat::Json,
                    transformations: transformations.clone(),
                },
                schema: identifier("admitted_work_benchmark"),
                encoding_rules: Vec::new(),
            },
            benchmark_schema(),
            ResolvedCodecWireFormat::JaqNative {
                format: CodecJaqFormat::Json,
                transformations: &transformations,
            },
        )
        .assured("the benchmark codec declares an ON INGESTION program over its schema");
        let records: Vec<serde_json::Value> = (0..values)
            .map(|value| {
                serde_json::json!({
                    "tenant": format!("tenant_{}", value % 16),
                    "value": value,
                    "note": "a field the program drops",
                })
            })
            .collect();
        let payload = match shape {
            JaqPayloadShape::Lines => {
                let mut payload = Vec::new();
                for record in &records {
                    serde_json::to_writer(&mut payload, record)
                        .assured("a JSON value serializes into memory");
                    payload.push(b'\n');
                }
                payload
            }
            JaqPayloadShape::Array => {
                serde_json::to_vec(&records).assured("a JSON array serializes into memory")
            }
        };
        Self {
            runtime: benchmark_runtime(),
            node: Runtime::default(),
            codec,
            payload,
            row_bound,
        }
    }

    /// The payload's bytes.
    pub fn payload_bytes(&self) -> usize {
        self.payload.len()
    }

    /// Decode the payload once, and answer how many messages it decoded into.
    pub fn decode(&self) -> usize {
        self.runtime.block_on(async {
            let domain = identifier::<DomainName>("jaq_decoding_benchmark");
            let ingestor = identifier::<nervix_models::IngestorName>("jaq_decoding_benchmark");
            let metrics = self.node.metrics().resolve_global_node_message_metrics(
                &domain,
                ModelKind::Ingestor,
                &nervix_models::ModelName::from(&ingestor),
                None,
                "received",
            );
            let mut collector = super::IngestRouteCollector::new(
                super::IngestMetadataProjection::none(),
                metrics,
                nervix_models::DataPlaneSettings::default().ingest_group_idle_flush(),
            );
            let payload = [super::BatchPayload::Lent(self.payload.as_slice())];
            let mut decoding = super::BatchDecoding::new(
                &self.codec,
                payload,
                self.row_bound,
                super::RefusedPayloadBytes::Discard,
            );
            let mut messages = 0_usize;
            loop {
                let event = decoding
                    .next(&self.node, self.node.executor(), &mut collector)
                    .await;
                match event {
                    Ok(super::DecodeEvent::Run { messages: run, .. }) => {
                        messages = messages
                            .checked_add(run)
                            .assured("a payload unfolds into fewer messages than memory has bytes");
                    }
                    Ok(super::DecodeEvent::GroupFull) => collector.discard_unaccepted(),
                    Ok(super::DecodeEvent::Ended { .. }) => {}
                    Ok(super::DecodeEvent::Finished) => return messages,
                    Ok(super::DecodeEvent::Failed { .. }) | Err(_) => {
                        panic!("the benchmark payload decodes whole on an idle node")
                    }
                }
            }
        })
    }
}
