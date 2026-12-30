//! Columnar ingestion group execution.
//!
//! Layer: data plane.
//! - **Owns.** Group decoding, timestamped row metadata, route execution and in-memory ACKs.
//! - **Depends on.** Installed domain capabilities, compiled codecs and branch-local routes.
//! - **Must not know.** Plexus parsing, consensus decisions or ingestor transport lifecycle.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use ahash::RandomState;
use arrow_buffer::{BooleanBuffer, BooleanBufferBuilder};
use error_stack::ResultExt as _;
use indexmap::{Equivalent, IndexMap};
use nervix_connector::{IngestMessageMetadata, IngestMetadataRow, IngestMetadataValues};
use nervix_execution::{CpuForm, CpuSemaphore, DataKind};
use nervix_models::UserName;

use super::*;
use crate::runtime_schema::{Appended, UnfoldedSet};

#[derive(Debug, Clone, Copy, strum::Display)]
pub(in crate::runtime) enum IngestGroupRecordOperation {
    #[strum(serialize = "finish the decoded ingest batch")]
    FinishDecodedBatch,
    #[strum(serialize = "address an ingest row")]
    AddressRow,
    #[strum(serialize = "filter an ingest batch")]
    FilterBatch,
    #[strum(serialize = "concatenate transformed ingest rows")]
    ConcatenateTransformedRows,
    #[strum(serialize = "concatenate output rows for parametrization")]
    ConcatenateBranchOutputs,
    #[strum(serialize = "select input rows for parametrization")]
    SelectParametrizationInputs,
    #[strum(serialize = "concatenate branch input batches")]
    ConcatenateBranchInputs,
    #[strum(serialize = "filter a branch input batch")]
    FilterBranchInput,
}

#[derive(Debug, Clone, Copy, strum::Display)]
pub(in crate::runtime) enum IngestMetadataOperation {
    #[strum(serialize = "append ingest metadata")]
    Append,
    #[strum(serialize = "finish ingest metadata")]
    Finish,
    #[strum(serialize = "select ingest metadata")]
    Select,
}

/// The work an ingest group admits through the node's bounded executor.
#[derive(Debug, Clone, Copy, strum::Display)]
pub(in crate::runtime) enum IngestGroupAdmittedOperation {
    #[strum(serialize = "prepare a branch input")]
    PrepareBranchInput,
}

/// Whether the bytes of a payload its codec refuses are kept for its ingestor's own error arms,
/// which read them only where an arm reads `error.payload`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum RefusedPayloadBytes {
    /// An arm reads `error.payload`, so each refused payload keeps a copy of its bytes.
    Keep,
    /// No arm reads `error.payload`, so no refused payload keeps its bytes.
    Discard,
}

#[derive(Debug, Error)]
pub(in crate::runtime) enum IngestGroupError {
    #[error("the route cannot admit an inherited key before its topology resolves")]
    AwaitingPartitionTopology,
    #[error(
        "accepted runs of {accepted} messages, but only {decoded} decoded rows wait for acceptance"
    )]
    UnacceptedRowCount { accepted: usize, decoded: usize },
    #[error("failed to {operation}")]
    Metadata { operation: IngestMetadataOperation },
    #[error("ingest group has {ack_sets} ACK sets and {ingest_timestamps} ingest timestamps")]
    TimestampCount {
        ack_sets: usize,
        ingest_timestamps: usize,
    },
    #[error("ingest group closed without opening its metadata builders")]
    MissingMetadataBuilders,
    #[error("ingest group has {records} records and {metadata_rows} ingest metadata rows")]
    MetadataRowCount {
        records: usize,
        metadata_rows: usize,
    },
    #[error("ingest group closed without opening its record builder")]
    MissingRecordBuilder,
    #[error("ingest group has {records} records and {decoded_rows} decoded rows")]
    DecodedRowCount { records: usize, decoded_rows: usize },
    #[error("ingest row {row} is outside record metadata with {record_metadata_rows} rows")]
    RecordMetadataRowOutOfBounds {
        row: usize,
        record_metadata_rows: usize,
    },
    #[error(
        "ingest group has {arrow_rows} Arrow rows, {record_metadata_rows} record metadata rows, \
         {ingest_metadata_rows} ingest metadata rows, and {ack_sets} ACK sets"
    )]
    RowCount {
        arrow_rows: usize,
        record_metadata_rows: usize,
        ingest_metadata_rows: usize,
        ack_sets: usize,
    },
    #[error("ingest selection has {found} rows for a group with {expected} rows")]
    SelectionLengthMismatch { expected: usize, found: usize },
    #[error("failed to {operation}")]
    RuntimeSchema {
        operation: IngestGroupRecordOperation,
    },
    #[error(
        "ingest group for '{existing_domain}.{existing_ingestor}' cannot collect rows for \
         '{received_domain}.{received_ingestor}'"
    )]
    CollectorIdentity {
        existing_domain: DomainName,
        existing_ingestor: IngestorName,
        received_domain: DomainName,
        received_ingestor: IngestorName,
    },
    #[error("ingest group closed with {rows} decoded rows that were never accepted")]
    UnacceptedRows { rows: usize },
    #[error(
        "branch input has {arrow_rows} Arrow rows, {metadata_rows} metadata rows, {branch_keys} \
         branch keys, and {ack_sets} ACK sets"
    )]
    BranchInputRowCount {
        arrow_rows: usize,
        metadata_rows: usize,
        branch_keys: usize,
        ack_sets: usize,
    },
    #[error("a branch input batch must contain at least one input")]
    EmptyBranchInputs,
    #[error("branch selection row {row} is outside batch with {batch_rows} rows")]
    BranchSelectionRowOutOfBounds { row: usize, batch_rows: usize },
    #[error("failed to construct a filtered relay batch")]
    FilteredRelayBatch,
    #[error("the node's bounded execution did not {operation}")]
    Execution {
        operation: IngestGroupAdmittedOperation,
    },
    #[error("failed to load routing for domain '{domain}'")]
    Routing { domain: DomainName },
    #[error(
        "ingest group for '{group_domain}.{group_ingestor}' cannot flush as \
         '{requested_domain}.{requested_ingestor}'"
    )]
    FlushIdentity {
        group_domain: DomainName,
        group_ingestor: IngestorName,
        requested_domain: DomainName,
        requested_ingestor: IngestorName,
    },
    #[error("domain '{domain}' is not running")]
    DomainNotRunning { domain: DomainName },
    #[error("relay '{relay}' schema is not instantiated in domain '{domain}'")]
    RelaySchemaMissing {
        domain: DomainName,
        relay: RelayName,
    },
    #[error("failed to build an ingest batch for relay '{relay}'")]
    RelayBatch { relay: RelayName },
    #[error("ingestor '{ingestor}' has no branch entrypoint for relay '{relay}'")]
    BranchEntrypointMissing {
        ingestor: IngestorName,
        relay: RelayName,
    },
    #[error("ingestor '{ingestor}' failed to forward a batch to relay '{relay}'")]
    BranchEntrypointClosed {
        ingestor: IngestorName,
        relay: RelayName,
    },
    #[error("failed to collect a group for ingestor '{ingestor}'")]
    Collect { ingestor: IngestorName },
    #[error("failed to establish ingestion time for '{domain}.{ingestor}'")]
    IngestionTime {
        domain: DomainName,
        ingestor: IngestorName,
    },
    #[error("failed to load materialized state for ingestor '{ingestor}'")]
    MaterializedState { ingestor: IngestorName },
    #[error("failed to load materialized state for ingestor '{ingestor}' route '{relay}'")]
    RouteMaterializedState {
        ingestor: IngestorName,
        relay: RelayName,
    },
    #[error("failed to evaluate the FILTER WHERE program for ingestor '{ingestor}'")]
    FilterWhere { ingestor: IngestorName },
    #[error("failed to evaluate route '{relay}' for ingestor '{ingestor}'")]
    RouteProgram {
        ingestor: IngestorName,
        relay: RelayName,
    },
    #[error("failed to evaluate parametrization for ingestor '{ingestor}' route '{relay}'")]
    ParametrizationProgram {
        ingestor: IngestorName,
        relay: RelayName,
    },
    #[error("ingestor '{ingestor}' route '{relay}' has no parametrization result for row {row}")]
    MissingParametrizationResult {
        ingestor: IngestorName,
        relay: RelayName,
        row: usize,
    },
}

#[derive(Debug)]
pub(super) struct IngestGroupFailure<T> {
    pub(super) error: Report<IngestGroupError>,
    pub(super) preserved: T,
}

impl<T> IngestGroupFailure<T> {
    fn new(error: Report<IngestGroupError>, preserved: T) -> Self {
        Self { error, preserved }
    }
}

/// One ingestor's input as this node binds it, and what every execution of the ingestor dispatches
/// through.
pub(super) struct BoundIngestor {
    pub(super) input: BoundIngestorInput,
    pub(super) dependencies: IngestorDependencies,
}

/// What an ingestor reads, bound on this node.
pub(super) enum BoundIngestorInput {
    /// A transport: the codec that decodes its payloads, and the plan of its ingestor.
    Transport {
        codec: Arc<CompiledCodec>,
        source: IngestorConnectorPlan,
    },
    /// Batches producers submit, which already carry the plan's schema, and the `START`
    /// generation of the execution the ingestor was bound in.
    Client {
        plan: ClientIngestorStartPlan,
        generation: u64,
    },
}

impl BoundIngestorInput {
    /// The schema the ingestor's filter and routes read.
    pub(super) fn schema(&self) -> Arc<CompiledSchema> {
        match self {
            Self::Transport { codec, .. } => codec.schema(),
            Self::Client { plan, .. } => plan.schema.clone(),
        }
    }
}

/// What every execution of one ingestor dispatches through, whatever input it reads.
pub(super) struct IngestorDependencies {
    pub(super) handles: IngestTaskHandles,
    /// The routing publication of the domain execution the ingestor belongs to, whose ingestor's
    /// own error arms handle what fails before its routes. The execution publishes it once it is
    /// installed, so it is taken from the execution rather than looked up when the ingestor
    /// starts, before that.
    pub(super) routing: SharedDomainRouting,
    pub(super) output_routes: Arc<BoundIngestorRoutes>,
    pub(super) filter_where: Option<CompiledProgramWithMaterializedInterest>,
    /// Its `RATE LIMIT` clauses compiled for this node, which each execution unit's allowance
    /// charges. Absent for an ingestor that writes none.
    pub(super) rate_limit: Option<Arc<BoundRateLimit>>,
    pub(super) parametrized_templates: HashMap<RelayName, IngestorRouteTemplate>,
    pub(super) metrics: MessageMetricsHandle,
}

pub(super) struct IngestGroupContext {
    pub(super) handles: IngestTaskHandles,
    pub(super) domain: DomainName,
    pub(super) ingestor: IngestorName,
    pub(super) timestamp_source: Option<IngestTimestampSource>,
    pub(super) output_routes: Arc<BoundIngestorRoutes>,
    pub(super) filter_where: Option<CompiledProgramWithMaterializedInterest>,
}

/// The host's bound route and quiesce state for request-scoped ingestion. HTTP bodies and
/// client batches keep their wire decoders, then each request dispatches through this intake.
pub(super) struct RequestIntake {
    pub(super) context: IngestGroupContext,
    pub(super) parametrized_senders: HashMap<RelayName, mpsc::Sender<EntrypointInput>>,
    pub(super) metrics: MessageMetricsHandle,
    pub(super) quiesce: Arc<IngestorQuiesceControl>,
    /// The work the ingestor's execution unit holds. A request its quiesce lets in counts among it
    /// from before that decision until its rows are in the graph, so a drain, an ownership handoff
    /// and a graceful stop wait for it.
    pub(super) work: Arc<NodeQuiesceCounters>,
}

impl RequestIntake {
    pub(super) fn collector(
        &self,
        runtime: &Runtime,
        metadata: Arc<IngestMetadataProjection>,
        row_bound: usize,
    ) -> IngestRouteCollector {
        IngestRouteCollector::new(
            metadata,
            row_bound,
            self.metrics.clone(),
            runtime.inner.data_plane.ingest_group_idle_flush(),
        )
        .held_in(self.context.handles.executor())
    }

    /// Routes a codec's runs, and flushes their held work even if collecting a run failed.
    pub(super) async fn dispatch_runs(
        &self,
        runtime: &Runtime,
        collector: &mut IngestRouteCollector,
        runs: Vec<IngestRun<'_>>,
        ingested_at: Timestamp,
    ) -> error_stack::Result<(), IngestGroupError> {
        let context = &self.context;
        let dispatch = if runs.is_empty() {
            Ok(())
        } else {
            runtime
                .dispatch_ingested_records(IngestGroupDispatch {
                    handles: &context.handles,
                    domain: &context.domain,
                    ingestor: &context.ingestor,
                    timestamp_source: context.timestamp_source.as_ref(),
                    output_routes: &context.output_routes,
                    filter_where: context.filter_where.as_ref(),
                    runs,
                    ingested_at,
                    collector,
                })
                .await
        };
        let flushed = self.flush(runtime, collector).await;
        dispatch.and(flushed)
    }

    async fn flush(
        &self,
        runtime: &Runtime,
        collector: &mut IngestRouteCollector,
    ) -> error_stack::Result<(), IngestGroupError> {
        runtime
            .flush_ingest_collector(
                &self.context.domain,
                &self.context.ingestor,
                &self.parametrized_senders,
                collector,
            )
            .await
    }
}

/// The runs of messages an ingestor decoded into its ingest group and now accepts.
///
/// The messages were decoded into the group's record builder by a [`BatchDecoding`], run by run in
/// payload order; this call accepts them, by giving every message of a run the metadata row of
/// the payload it came from and a share of the run's ACK set. An ingestor may contribute one batch
/// or several consecutive single-payload polls. The collector owns the group boundary: a group
/// closes at its row bound while a payload is still being decoded, and otherwise request-scoped
/// ingestors flush at the end of the request, while streaming ingestors flush at the message or
/// idle-time bound.
pub(super) struct IngestGroupDispatch<'a> {
    pub(super) handles: &'a IngestTaskHandles,
    pub(super) domain: &'a DomainName,
    pub(super) ingestor: &'a IngestorName,
    pub(super) timestamp_source: Option<&'a IngestTimestampSource>,
    pub(super) output_routes: &'a Arc<BoundIngestorRoutes>,
    pub(super) filter_where: Option<&'a CompiledProgramWithMaterializedInterest>,
    /// The runs, in the order their messages were decoded into the group.
    pub(super) runs: Vec<IngestRun<'a>>,
    pub(super) ingested_at: Timestamp,
    pub(super) collector: &'a mut IngestRouteCollector,
}

/// One run of messages a payload decoded into one ingest group, with what each message takes.
pub(super) struct IngestRun<'a> {
    /// The metadata row of the payload, which every message of the run takes.
    pub(super) metadata: IngestMetadataRow<'a>,
    /// The set every message of the run takes a share of: a payload's own for its first run, and
    /// a share attached to it for each later run in another group, so the payload's
    /// acknowledgement waits for every message it produced.
    pub(super) acks: AckSet,
    /// How many messages the run holds.
    pub(super) messages: usize,
}

/// The acknowledgement root of one payload whose messages are accepted run by run, possibly into
/// several ingest groups.
pub(super) struct PayloadRoot {
    root: AckSet,
    runs: usize,
}

impl PayloadRoot {
    pub(super) fn new(root: AckSet) -> Self {
        Self { root, runs: 0 }
    }

    /// The ACK set the payload's next run of messages takes. The first run of a payload that no
    /// route sender takes takes the root itself, as the payload's messages always did; every other
    /// run takes a share attached to the root, so the root resolves only once every message of
    /// every run has, and once its own share resolves.
    pub(super) fn next_run(&mut self, without_route_senders: bool) -> AckSet {
        let acks = if self.runs == 0 && without_route_senders {
            self.root.clone()
        } else {
            self.root.attached()
        };
        self.runs = self
            .runs
            .checked_add(1)
            .assured("a payload unfolds into fewer runs than memory has bytes");
        acks
    }

    /// The root, whose own share its owner resolves once the group that holds the payload's last
    /// run was dispatched.
    pub(super) fn into_root(self) -> AckSet {
        self.root
    }
}

pub(super) struct IngestGroupContribution<'a> {
    pub(super) handles: &'a IngestTaskHandles,
    pub(super) domain: &'a DomainName,
    pub(super) ingestor: &'a IngestorName,
    pub(super) timestamp_source: Option<&'a IngestTimestampSource>,
    pub(super) output_routes: &'a Arc<BoundIngestorRoutes>,
    pub(super) filter_where: Option<&'a CompiledProgramWithMaterializedInterest>,
    pub(super) runs: Vec<IngestRun<'a>>,
    pub(super) ingested_at: Timestamp,
}

/// One validated client batch entering its ingestor's filter and routes as one ingest group.
///
/// Each ACK set names its original submitted row, before filtering and routing reorder it.
pub(super) struct ClientBatchDispatch<'a> {
    pub(super) user: &'a UserName,
    pub(super) batch: RuntimeRecordBatch,
    pub(super) payload_bytes: usize,
    pub(super) acks: Vec<AckSet>,
    pub(super) ingested_at: Timestamp,
}

/// The authenticated producer identity shared by every row of an admitted client batch.
pub(super) struct ClientBatchMetadata<'a> {
    pub(super) user: &'a UserName,
    pub(super) payload_bytes: usize,
}

impl IngestMessageMetadata for ClientBatchMetadata<'_> {
    fn payload_bytes(&self) -> usize {
        self.payload_bytes
    }

    fn visit_metadata(&self, values: &mut dyn IngestMetadataValues) {
        values.string(self.user.as_str());
    }
}

/// Columnar ingest group state.
///
/// Record columns and the shared ingest-metadata view are selected together. ACKs remain
/// row-indexed hot-path state so a message error and its ACK identity stay attributable
/// to the record that produced them after filtering.
pub(super) struct IngestGroupRows {
    pub(super) batch: Arc<RuntimeRecordBatch>,
    pub(super) record_metadata: RecordMetadataColumns,
    pub(super) ingest_metadata: IngestFilterMapMetadata,
    pub(super) acks: Vec<AckSet>,
}

/// One ingest group's messages before the group closes.
///
/// The group owns exactly one record builder and exactly one set of metadata builders: it opens
/// each with its first message, appends one row per decoded message, and finishes both once in
/// `into_rows`. Nothing here is built per message, so a group of `n` messages is one set of Arrow
/// columns rather than `n` single-row batches and a concatenation.
///
/// Decoding and accepting are two steps, because a payload that fails to decode has to stay
/// attributable to the message that carried it. A payload's messages are decoded into the group's
/// builder run by run, and `accept_runs` then accepts them, giving every message of each run the
/// metadata row of the payload it came from and a share of the run's ACK set. The rows decoded and
/// not accepted yet are always the last rows of the builder.
pub(super) struct PendingIngestGroup {
    /// Which declared metadata fields the ingestor's programs read, so its builders build those.
    pub(super) projection: Arc<IngestMetadataProjection>,
    /// The number of rows the group is expected to reach, used to size its builders.
    pub(super) row_bound: usize,
    pub(super) records: Option<RuntimeRecordBatchBuilder>,
    decoder: JsonDecoder,
    pub(super) metadata: Option<IngestMetadataBuilders>,
    /// One ACK set per accepted message.
    pub(super) acks: Vec<AckSet>,
    /// One ingestion instant per accepted message.
    pub(super) ingested_at: Vec<Timestamp>,
    /// What the group's record builder holds, in the node's line for ingest, for a group whose
    /// collector reports to the node's held memory. The builder is the group's own, so its bytes
    /// count in the total too, until `into_rows` turns them into a claimed batch.
    held: Option<nervix_execution::HeldBytes>,
}

/// How an ingestor's collector reports its groups to the node's held memory, resolved when the
/// collector opened.
#[derive(Debug, Clone)]
pub(super) struct IngestHeld {
    line: nervix_execution::HeldLine,
    pool: crate::runtime_schema::HeldArrowPool,
}

impl IngestHeld {
    fn of(executor: &nervix_execution::Executor) -> Self {
        Self {
            line: executor
                .held_memory()
                .line(nervix_models::HeldMemoryHolder::Ingest),
            pool: crate::runtime_schema::HeldArrowPool::of(executor),
        }
    }

    /// Count a finished group's rows until the returned guard is dropped: their buffers in the
    /// total through their claim, and what they carry in the line.
    fn hold_rows(&self, rows: &IngestGroupRows) -> nervix_execution::HeldBytes {
        rows.batch.claim(&self.pool);
        rows.record_metadata.claim(&self.pool);
        self.line.hold_shared(
            rows.batch
                .held_bytes()
                .checked_add(rows.record_metadata.payload_bytes())
                .assured("one group's rows in memory fit in u64"),
        )
    }
}

impl PendingIngestGroup {
    pub(super) fn new(projection: Arc<IngestMetadataProjection>, row_bound: usize) -> Self {
        Self {
            projection,
            row_bound,
            records: None,
            decoder: JsonDecoder::default(),
            metadata: None,
            acks: Vec::new(),
            ingested_at: Vec::new(),
            held: None,
        }
    }

    /// The same group reporting its builder to `held`'s line.
    fn held_in(mut self, held: Option<&IngestHeld>) -> Self {
        self.held = held.map(|held| held.line.hold(0));
        self.observe_held();
        self
    }

    /// Report what the record builder holds now.
    fn observe_held(&mut self) {
        let Some(held) = &mut self.held else {
            return;
        };
        let bytes = match &mut self.records {
            Some(records) => records.held_bytes(),
            None => 0,
        };
        held.resize(bytes);
    }

    /// The group's record builder, opened for `codec`'s schema with the group's first message.
    fn records(&mut self, codec: &CompiledCodec) -> &mut RuntimeRecordBatchBuilder {
        let row_bound = self.row_bound;
        self.records
            .get_or_insert_with(|| codec.schema().batch_builder(row_bound))
    }

    /// Drops the record builder once a failed payload left it without any row, so the rows a
    /// rejected payload abandoned do not stay allocated while the group waits for a message it
    /// keeps.
    fn drop_empty_records(&mut self) {
        if self.decoded_rows() == 0 {
            self.records = None;
        }
    }

    /// Decodes one payload of a schemaful codec into the group's record builder, as the one message
    /// it holds. A payload that fails to decode leaves the group's rows exactly as they were.
    pub(super) fn decode_schemaful(
        &mut self,
        codec: &CompiledCodec,
        payload: &[u8],
    ) -> error_stack::Result<(), CodecError> {
        let row_bound = self.row_bound;
        let records = self
            .records
            .get_or_insert_with(|| codec.schema().batch_builder(row_bound));
        let decoded = decode_with_codec(codec, payload, &mut self.decoder, records);
        if decoded.is_err() {
            self.drop_empty_records();
        }
        self.observe_held();
        decoded
    }

    /// Appends the messages of a set a payload's decoding produced to the group's record builder.
    /// A message that does not fit the schema fails the payload there: the messages before it stay,
    /// and none after it is appended.
    pub(super) fn append_set(&mut self, codec: &CompiledCodec, set: &mut UnfoldedSet) -> Appended {
        let appended = set.append_to(codec, self.records(codec));
        if appended.failed.is_some() {
            self.drop_empty_records();
        }
        self.observe_held();
        appended
    }

    /// Appends every message of a whole payload's set to the group's record builder, or none of
    /// them.
    pub(super) fn append_whole_set(
        &mut self,
        codec: &CompiledCodec,
        set: &mut UnfoldedSet,
    ) -> error_stack::Result<usize, CodecError> {
        let appended = set.append_whole_to(codec, self.records(codec));
        if appended.is_err() {
            self.drop_empty_records();
        }
        self.observe_held();
        appended
    }

    /// The rows the group's record builder holds, accepted or not.
    pub(super) fn decoded_rows(&self) -> usize {
        match self.records.as_ref() {
            Some(records) => records.rows(),
            None => 0,
        }
    }

    /// The rows decoded and not accepted yet.
    pub(super) fn unaccepted_rows(&self) -> usize {
        self.decoded_rows()
            .checked_sub(self.acks.len())
            .verified("every accepted message is a decoded row")
    }

    /// Drops the decoded rows the caller could not accept, so the group keeps only the messages it
    /// accepted.
    pub(super) fn discard_unaccepted(&mut self) {
        let accepted = self.acks.len();
        if let Some(records) = self.records.as_mut() {
            records.abandon_rows_after(accepted);
        }
        self.drop_empty_records();
        self.observe_held();
    }

    /// Accepts the rows decoded since the last acceptance, run by run in the order they were
    /// decoded.
    ///
    /// Every message of a run takes the metadata row of its payload and one share of the run's ACK
    /// set, so a payload's acknowledgement resolves only once all of its messages have. The runs
    /// account for exactly the rows decoded and not accepted yet.
    pub(super) fn accept_runs(
        &mut self,
        runs: Vec<IngestRun<'_>>,
        ingested_at: Timestamp,
    ) -> error_stack::Result<(), IngestGroupError> {
        let mut accepted = 0_usize;
        for run in &runs {
            accepted = accepted
                .checked_add(run.messages)
                .assured("runs hold fewer messages than memory has bytes");
        }
        let decoded = self.unaccepted_rows();
        if accepted != decoded {
            return Err(Report::new(IngestGroupError::UnacceptedRowCount {
                accepted,
                decoded,
            }));
        }
        if runs.is_empty() {
            return Ok(());
        }
        if self.metadata.is_none() {
            self.metadata = Some(IngestMetadataBuilders::new(
                self.projection.clone(),
                self.row_bound,
            ));
        }
        let builders = self
            .metadata
            .as_mut()
            .verified("this group opens its metadata builders immediately above");
        for IngestRun {
            metadata,
            acks,
            messages,
        } in runs
        {
            for _ in 0..messages {
                builders
                    .append(&metadata, None)
                    .change_context(IngestGroupError::Metadata {
                        operation: IngestMetadataOperation::Append,
                    })?;
            }
            acks.split_into(messages, &mut self.acks);
            self.ingested_at
                .extend(std::iter::repeat_n(ingested_at, messages));
        }
        Ok(())
    }

    pub(super) fn is_empty(&self) -> bool {
        self.acks.is_empty()
    }

    pub(super) fn len(&self) -> usize {
        self.acks.len()
    }

    pub(super) fn into_rows(self) -> error_stack::Result<IngestGroupRows, IngestGroupError> {
        let row_count = self.acks.len();
        if self.ingested_at.len() != row_count {
            return Err(Report::new(IngestGroupError::TimestampCount {
                ack_sets: row_count,
                ingest_timestamps: self.ingested_at.len(),
            }));
        }
        let metadata = self
            .metadata
            .ok_or_else(|| Report::new(IngestGroupError::MissingMetadataBuilders))?;
        let ingest_metadata = metadata
            .finish()
            .change_context(IngestGroupError::Metadata {
                operation: IngestMetadataOperation::Finish,
            })?;
        if ingest_metadata.len() != row_count {
            return Err(Report::new(IngestGroupError::MetadataRowCount {
                records: row_count,
                metadata_rows: ingest_metadata.len(),
            }));
        }
        let records = self
            .records
            .ok_or_else(|| Report::new(IngestGroupError::MissingRecordBuilder))?;
        let batch = records
            .finish()
            .change_context(IngestGroupError::RuntimeSchema {
                operation: IngestGroupRecordOperation::FinishDecodedBatch,
            })?;
        if batch.batch().num_rows() != row_count {
            return Err(Report::new(IngestGroupError::DecodedRowCount {
                records: row_count,
                decoded_rows: batch.batch().num_rows(),
            }));
        }
        Ok(IngestGroupRows {
            batch: Arc::new(batch),
            record_metadata: RecordMetadataColumns::from_ingestion_nanos(
                self.ingested_at
                    .into_iter()
                    .map(Timestamp::unix_nanos)
                    .collect(),
            ),
            ingest_metadata,
            acks: self.acks,
        })
    }
}

impl IngestGroupRows {
    pub(super) fn len(&self) -> usize {
        self.batch.batch().num_rows()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.batch.batch().num_rows() == 0
    }

    pub(super) fn metadata_row(&self, row: usize) -> Option<IngestFilterMapMetadata> {
        self.ingest_metadata.row(row)
    }

    pub(super) fn metadata_rows(&self) -> Option<&IngestFilterMapMetadata> {
        Some(&self.ingest_metadata)
    }

    pub(super) fn row(&self, row: usize) -> error_stack::Result<RuntimeRow, IngestGroupError> {
        let metadata = self.record_metadata.row(row).ok_or_else(|| {
            Report::new(IngestGroupError::RecordMetadataRowOutOfBounds {
                row,
                record_metadata_rows: self.record_metadata.len(),
            })
        })?;
        RuntimeRow::new(self.batch.clone(), row, metadata).change_context(
            IngestGroupError::RuntimeSchema {
                operation: IngestGroupRecordOperation::AddressRow,
            },
        )
    }

    /// Keeps only the rows selected by `keep`, moving records, metadata and acks
    /// together so the three stay row-aligned.
    pub(super) fn select(
        self,
        keep: &BooleanBuffer,
    ) -> error_stack::Result<Self, IngestGroupError> {
        let row_count = self.len();
        if self.record_metadata.len() != row_count
            || self.ingest_metadata.len() != row_count
            || self.acks.len() != row_count
        {
            return Err(Report::new(IngestGroupError::RowCount {
                arrow_rows: row_count,
                record_metadata_rows: self.record_metadata.len(),
                ingest_metadata_rows: self.ingest_metadata.len(),
                ack_sets: self.acks.len(),
            }));
        }
        if keep.len() != row_count {
            return Err(Report::new(IngestGroupError::SelectionLengthMismatch {
                expected: row_count,
                found: keep.len(),
            }));
        }
        if keep.count_set_bits() == row_count {
            return Ok(self);
        }
        let selected_rows = keep.set_indices().collect::<Vec<_>>();
        let predicate = BooleanArray::new(keep.clone(), None);
        let mut acks = Vec::with_capacity(selected_rows.len());
        for (row_acks, kept) in self.acks.into_iter().zip(keep.iter()) {
            if kept {
                acks.push(row_acks);
            }
        }
        Ok(Self {
            batch: Arc::new(self.batch.filter(&predicate).change_context(
                IngestGroupError::RuntimeSchema {
                    operation: IngestGroupRecordOperation::FilterBatch,
                },
            )?),
            record_metadata: self
                .record_metadata
                .take(&selected_rows)
                .verified("the selected rows are within the metadata length checked above"),
            ingest_metadata: self.ingest_metadata.select(keep).change_context(
                IngestGroupError::Metadata {
                    operation: IngestMetadataOperation::Select,
                },
            )?,
            acks,
        })
    }
}

/// An ingestor-wide message error, with the row it came from.
pub(super) struct IngestorMessageError<'a> {
    pub(super) executor: &'a Executor,
    pub(super) routing: &'a DomainRoutingSnapshot,
    pub(super) domain: &'a DomainName,
    pub(super) ingestor: &'a IngestorName,
    pub(super) record: &'a RuntimeRow,
    pub(super) ingest_metadata: Option<IngestFilterMapMetadata>,
    pub(super) acks: AckSet,
    pub(super) error: RaisedMessageError,
    pub(super) materialized_state: HashMap<String, RuntimeValue>,
    pub(super) execution_now: Timestamp,
}

/// Accumulates one ingestor's group before program execution, then holds its routed
/// messages long enough to build one Arrow batch per (relay, branch key).
///
/// An ingestor decodes its payloads into the open group through a [`BatchDecoding`] and accepts
/// each run of messages with `collect`, so the group's records, metadata and ACKs stay
/// row-aligned. The
/// metadata projection is fixed when the ingestor binds its programs, so every group the collector
/// opens builds the same columns.
pub(super) struct IngestRouteCollector {
    pub(super) projection: Arc<IngestMetadataProjection>,
    /// The number of rows a group is expected to reach, used to size its metadata builders.
    pub(super) row_bound: usize,
    pub(super) context: Option<IngestGroupContext>,
    metrics: MessageMetricsHandle,
    routing: Option<DomainRoutingCache>,
    pub(super) pending: PendingIngestGroup,
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "the entry point groups work by branch outside the parametrizer partition; move the work to its branch in https://app.clickup.com/t/86bd1z13v"
        )
    )]
    pub(super) routed: IndexMap<RoutedGroupKey, Vec<RelayMessage>, RandomState>,
    pub(super) flush_at: Option<Instant>,
    idle_flush: Duration,
    /// Whether local input construction was refused during this collector's lifetime. This stays
    /// distinct from downstream ACK failure, which can arrive concurrently with dispatch.
    input_refused: bool,
    /// How this collector reports its groups to the node's held memory, when it does.
    held: Option<IngestHeld>,
    /// Counts the open group as work its unit admitted, for as long as it holds rows an ingestor
    /// host left here. Their transport may present none of them again, so a drain waits until a
    /// flush handed them to their routes.
    counted: Option<NodeQuiesceWorkGuard>,
}

impl IngestRouteCollector {
    /// Opens a collector whose groups build the metadata columns `projection` reads and close at
    /// `row_bound` rows.
    ///
    /// Ingestors that flush one group per message or per poll pass their own bound so a
    /// short group does not size its builders for a streaming one.
    pub(super) fn new(
        projection: Arc<IngestMetadataProjection>,
        row_bound: usize,
        metrics: MessageMetricsHandle,
        idle_flush: Duration,
    ) -> Self {
        Self {
            idle_flush,
            pending: PendingIngestGroup::new(projection.clone(), row_bound),
            projection,
            row_bound,
            context: None,
            metrics,
            routing: None,
            routed: IndexMap::with_hasher(RandomState::default()),
            flush_at: None,
            input_refused: false,
            held: None,
            counted: None,
        }
    }

    /// The same collector, reporting its open group and the finished rows it routes to the
    /// node's line for ingest on `executor`'s node.
    pub(super) fn held_in(mut self, executor: &nervix_execution::Executor) -> Self {
        let held = IngestHeld::of(executor);
        let pending = std::mem::replace(
            &mut self.pending,
            PendingIngestGroup::new(self.projection.clone(), self.row_bound),
        );
        self.pending = pending.held_in(Some(&held));
        self.held = Some(held);
        self
    }

    pub(super) fn input_refused(&self) -> bool {
        self.input_refused
    }

    /// Leaves `in_hand`, the count of the input an ingestor host just took in, with the open group
    /// until the flush that hands the group's rows to their routes. The group counts once, however
    /// many intakes filled it, so the count of input that joined a counted group, or that left no
    /// row here, ends now.
    pub(super) fn count_until_flushed(&mut self, in_hand: NodeQuiesceWorkGuard) {
        if self.counted.is_none() && !self.is_empty() {
            self.counted = Some(in_hand);
        }
    }

    /// Decodes one payload of a schemaful codec into the open group's record builder, as the one
    /// message it holds. A payload that fails to decode leaves the group exactly as it was, and
    /// the error names that payload alone.
    pub(super) fn decode_schemaful(
        &mut self,
        codec: &CompiledCodec,
        payload: &[u8],
    ) -> error_stack::Result<(), CodecError> {
        self.pending.decode_schemaful(codec, payload)
    }

    /// Appends the messages of a set a payload's decoding produced to the open group.
    pub(super) fn append_set(&mut self, codec: &CompiledCodec, set: &mut UnfoldedSet) -> Appended {
        self.pending.append_set(codec, set)
    }

    /// Appends every message of a whole payload's set to the open group, or none of them.
    pub(super) fn append_whole_set(
        &mut self,
        codec: &CompiledCodec,
        set: &mut UnfoldedSet,
    ) -> error_stack::Result<usize, CodecError> {
        self.pending.append_whole_set(codec, set)
    }

    /// The rows the open group holds, accepted or not: the group closes once they reach its row
    /// bound.
    pub(super) fn decoded_rows(&self) -> usize {
        self.pending.decoded_rows()
    }

    /// Drops decoded rows a caller could not accept, so a failed dispatch leaves no stray row.
    pub(super) fn discard_unaccepted(&mut self) {
        self.pending.discard_unaccepted();
    }

    pub(super) fn collect(
        &mut self,
        contribution: IngestGroupContribution<'_>,
    ) -> error_stack::Result<(), IngestGroupError> {
        let IngestGroupContribution {
            handles,
            domain,
            ingestor,
            timestamp_source,
            output_routes,
            filter_where,
            runs,
            ingested_at,
        } = contribution;
        if runs.is_empty() && self.pending.unaccepted_rows() == 0 {
            return Ok(());
        }
        if let Some(existing) = self.context.as_ref()
            && (existing.domain != *domain || existing.ingestor != *ingestor)
        {
            self.pending.discard_unaccepted();
            return Err(Report::new(IngestGroupError::CollectorIdentity {
                existing_domain: existing.domain.clone(),
                existing_ingestor: existing.ingestor.clone(),
                received_domain: domain.clone(),
                received_ingestor: ingestor.clone(),
            }));
        }
        let accepted_before = self.pending.len();
        if let Err(error) = self.pending.accept_runs(runs, ingested_at) {
            self.pending.discard_unaccepted();
            return Err(error);
        }
        // Runs of no message leave nothing to deliver, so they neither open the group nor push its
        // idle close back.
        if self.pending.len() == accepted_before {
            return Ok(());
        }
        if self.context.is_none() {
            self.context = Some(IngestGroupContext {
                handles: handles.clone(),
                domain: domain.clone(),
                ingestor: ingestor.clone(),
                timestamp_source: timestamp_source.cloned(),
                output_routes: output_routes.clone(),
                filter_where: filter_where.cloned(),
            });
        }
        self.flush_at = Some(Instant::now() + self.idle_flush);
        Ok(())
    }

    pub(super) fn take_pending(
        &mut self,
    ) -> error_stack::Result<Option<(IngestGroupContext, IngestGroupRows)>, IngestGroupError> {
        // A decoded row the ingestor never accepted would put the records out of step with the
        // metadata and ACKs, so the group says so rather than closing over the mismatch.
        let unaccepted = self.pending.unaccepted_rows();
        if unaccepted != 0 {
            self.pending.discard_unaccepted();
            return Err(Report::new(IngestGroupError::UnacceptedRows {
                rows: unaccepted,
            }));
        }
        if self.pending.is_empty() {
            return Ok(None);
        }
        self.flush_at = None;
        let context = self.context.take().verified(
            "the empty check above already returned, and a group keeps its context while it holds \
             rows",
        );
        let pending = std::mem::replace(
            &mut self.pending,
            PendingIngestGroup::new(self.projection.clone(), self.row_bound)
                .held_in(self.held.as_ref()),
        );
        Ok(Some((context, pending.into_rows()?)))
    }

    fn routing_snapshot(
        &mut self,
        runtime: &Runtime,
        domain: &DomainName,
    ) -> Result<StdArc<DomainRoutingSnapshot>, Report<DomainRoutingError>> {
        if self.routing.is_none() {
            self.routing = runtime.domain_routing_cache(domain);
        }
        let Some(routing) = self.routing.as_mut() else {
            return Err(Report::new(DomainRoutingError::DomainNotInstantiated {
                domain: domain.clone(),
            }));
        };
        Ok(routing.load().clone())
    }

    pub(super) fn push(&mut self, relay: &RelayName, message: RelayMessage) {
        let lookup = RoutedGroupLookup {
            relay,
            key: &message.key,
        };
        if let Some(messages) = self.routed.get_mut(&lookup) {
            messages.push(message);
            return;
        }

        let group_key = RoutedGroupKey {
            relay: relay.clone(),
            key: message.key.clone(),
        };
        self.routed.insert(group_key, vec![message]);
    }

    pub(super) fn is_empty(&self) -> bool {
        self.pending.is_empty() && self.routed.is_empty()
    }

    /// The messages the open group has accepted.
    ///
    /// Ingestors close the group once its rows reach the configured row bound. It counts messages
    /// rather than payloads: a payload's messages close a group as soon as they fill it, and the
    /// rest of the payload goes on into the next group.
    pub(super) fn len(&self) -> usize {
        self.pending.len()
    }

    pub(super) fn next_flush(&self) -> Option<Instant> {
        self.flush_at
    }

    /// Groups by relay and branch key, preserving arrival order within each group.
    /// `RelayRecordBatch::from_messages` requires a uniform key per batch.
    pub(super) fn drain_groups(&mut self) -> Vec<RoutedGroup> {
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "the entry point groups work by branch outside the parametrizer partition; move the work to its branch in https://app.clickup.com/t/86bd1z13v"
            )
        )]
        let routed = std::mem::take(&mut self.routed);
        let mut groups = Vec::with_capacity(routed.len());
        for (key, messages) in routed {
            groups.push(RoutedGroup {
                relay: key.relay,
                messages,
            });
        }
        groups
    }
}

/// The relay and branch key a routed message is grouped under. Branch identity is part of the key
/// because a relay batch carries exactly one branch key.
pub(super) struct RoutedGroupKey {
    pub(super) relay: RelayName,
    pub(super) key: Option<BranchKey>,
}

/// A borrowed grouping key avoids reference-count traffic while an existing group is found.
struct RoutedGroupLookup<'a> {
    relay: &'a RelayName,
    key: &'a Option<BranchKey>,
}

impl std::hash::Hash for RoutedGroupKey {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        RoutedGroupLookup {
            relay: &self.relay,
            key: &self.key,
        }
        .hash(state);
    }
}
impl PartialEq for RoutedGroupKey {
    fn eq(&self, other: &Self) -> bool {
        RoutedGroupLookup {
            relay: &self.relay,
            key: &self.key,
        }
        .equivalent(other)
    }
}
impl Eq for RoutedGroupKey {}
impl std::hash::Hash for RoutedGroupLookup<'_> {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.relay.hash(state);
        self.key.hash(state);
        if let Some(partition) = self.key.as_ref().and_then(BranchKey::inherited_origin) {
            partition.hash(state);
        }
    }
}

impl Equivalent<RoutedGroupKey> for RoutedGroupLookup<'_> {
    fn equivalent(&self, key: &RoutedGroupKey) -> bool {
        self.relay == &key.relay
            && self.key == &key.key
            && self.key.as_ref().and_then(BranchKey::inherited_origin)
                == key.key.as_ref().and_then(BranchKey::inherited_origin)
    }
}

/// Messages routed to one relay under one branch key, in arrival order.
pub(super) struct RoutedGroup {
    pub(super) relay: RelayName,
    pub(super) messages: Vec<RelayMessage>,
}

#[derive(Clone, Default)]
pub(super) struct IngestorRouteRuntimes {
    pub(super) runtimes: Vec<Arc<IngestorRouteRuntime>>,
    pub(super) senders: HashMap<RelayName, mpsc::Sender<EntrypointInput>>,
}

pub(super) type EntrypointInput = RelayRecordBatch;

pub(super) struct EntrypointDispatchBatch {
    pub(super) batch: RuntimeRecordBatch,
    pub(super) metadata: RecordMetadataColumns,
    pub(super) keys: Vec<Option<BranchKey>>,
    pub(super) acks: Vec<AckSet>,
}

#[derive(Clone)]
pub(super) struct RoutedBranchSelection {
    pub(super) key: Option<BranchKey>,
    pub(super) rows: Vec<usize>,
}

impl EntrypointDispatchBatch {
    pub(super) fn from_inputs(
        inputs: Vec<EntrypointInput>,
    ) -> Result<Self, IngestGroupFailure<Vec<AckSet>>> {
        if inputs.is_empty() {
            return Err(IngestGroupFailure::new(
                Report::new(IngestGroupError::EmptyBranchInputs),
                Vec::new(),
            ));
        }
        let mut batches = Vec::<Arc<RuntimeRecordBatch>>::new();
        let mut metadata_parts = Vec::<RecordMetadataColumns>::new();
        let mut keys = Vec::<Option<BranchKey>>::new();
        let mut acks = Vec::<AckSet>::new();

        for input in inputs {
            let parts = input.into_unkeyed_parts();
            batches.push(parts.batch);
            metadata_parts.push(parts.metadata);
            keys.extend(parts.keys);
            acks.extend(parts.acks.into_rows());
        }
        let metadata = RecordMetadataColumns::concat(&metadata_parts);
        let batch_refs = batches.iter().map(Arc::as_ref).collect::<Vec<_>>();
        let batch = match RuntimeRecordBatch::concat(&batch_refs) {
            Ok(batch) => batch,
            Err(error) => {
                return Err(IngestGroupFailure::new(
                    error.change_context(IngestGroupError::RuntimeSchema {
                        operation: IngestGroupRecordOperation::ConcatenateBranchInputs,
                    }),
                    acks,
                ));
            }
        };
        let row_count = batch.batch().num_rows();
        if metadata.len() != row_count || keys.len() != row_count || acks.len() != row_count {
            return Err(IngestGroupFailure::new(
                Report::new(IngestGroupError::BranchInputRowCount {
                    arrow_rows: row_count,
                    metadata_rows: metadata.len(),
                    branch_keys: keys.len(),
                    ack_sets: acks.len(),
                }),
                acks,
            ));
        }

        Ok(Self {
            batch,
            metadata,
            keys,
            acks,
        })
    }

    pub(super) fn branch_selections(
        &self,
    ) -> error_stack::Result<Vec<RoutedBranchSelection>, IngestGroupError> {
        let row_count = self.batch.batch().num_rows();
        if self.metadata.len() != row_count
            || self.keys.len() != row_count
            || self.acks.len() != row_count
        {
            return Err(Report::new(IngestGroupError::BranchInputRowCount {
                arrow_rows: row_count,
                metadata_rows: self.metadata.len(),
                branch_keys: self.keys.len(),
                ack_sets: self.acks.len(),
            }));
        }
        let mut selections = Vec::<RoutedBranchSelection>::new();
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "the entry point groups work by branch outside the parametrizer partition; move the work to its branch in https://app.clickup.com/t/86bd1z13v"
            )
        )]
        let mut positions = HashMap::<Option<BranchKey>, usize>::default();
        for (index, key) in self.keys.iter().enumerate() {
            let key = key.clone();
            if let Some(position) = positions.get(&key).copied() {
                selections[position].rows.push(index);
                continue;
            }
            positions.insert(key.clone(), selections.len());
            selections.push(RoutedBranchSelection {
                key,
                rows: vec![index],
            });
        }

        Ok(selections)
    }

    pub(super) fn filter_branch(
        &self,
        selection: RoutedBranchSelection,
        ack_boundary: BranchAckBoundary,
    ) -> Result<RelayRecordBatch, IngestGroupFailure<Vec<AckSet>>> {
        // Contiguous branch rows can be sliced directly. Interleaved rows use the predicate
        // path, which preserves their order within one branch batch.
        let contiguous = selection.rows.first().copied().is_some_and(|start| {
            selection
                .rows
                .iter()
                .enumerate()
                .all(|(offset, row)| start.checked_add(offset) == Some(*row))
        });
        let (filtered_batch, metadata, selected_rows) = if contiguous {
            let row_count = self.batch.batch().num_rows();
            if let Some(&row) = selection.rows.iter().find(|&&row| row >= row_count) {
                return Err(IngestGroupFailure::new(
                    Report::new(IngestGroupError::BranchSelectionRowOutOfBounds {
                        row,
                        batch_rows: row_count,
                    }),
                    selection
                        .rows
                        .iter()
                        .copied()
                        .filter(|row| *row < self.acks.len())
                        .map(|row| self.acks[row].clone())
                        .collect(),
                ));
            }
            let start = selection.rows[0];
            let length = selection.rows.len();
            let batch = self.batch.slice(start, length).map_err(|error| {
                IngestGroupFailure::new(
                    error.change_context(IngestGroupError::RuntimeSchema {
                        operation: IngestGroupRecordOperation::FilterBranchInput,
                    }),
                    selection
                        .rows
                        .iter()
                        .map(|row| self.acks[*row].clone())
                        .collect(),
                )
            })?;
            (
                batch,
                self.metadata.slice(start, length),
                selection.rows.clone(),
            )
        } else {
            let predicate = match self.branch_predicate(&selection) {
                Ok(predicate) => predicate,
                Err(error) => {
                    let mut rows = selection
                        .rows
                        .iter()
                        .copied()
                        .filter(|row| *row < self.acks.len())
                        .collect::<Vec<_>>();
                    rows.sort_unstable();
                    rows.dedup();
                    let preserved = rows.into_iter().map(|row| self.acks[row].clone()).collect();
                    return Err(IngestGroupFailure::new(error, preserved));
                }
            };
            // The filter keeps rows in source order, so metadata and ACKs use its set bits.
            let selected_rows = predicate.values().set_indices().collect::<Vec<_>>();
            let batch = match self.batch.filter(&predicate) {
                Ok(batch) => batch,
                Err(error) => {
                    return Err(IngestGroupFailure::new(
                        error.change_context(IngestGroupError::RuntimeSchema {
                            operation: IngestGroupRecordOperation::FilterBranchInput,
                        }),
                        selected_rows
                            .iter()
                            .map(|row| self.acks[*row].clone())
                            .collect(),
                    ));
                }
            };
            let metadata = self.metadata.take(&selected_rows).verified(
                "the selection predicate spans the batch and its metadata has one entry per row",
            );
            (batch, metadata, selected_rows)
        };
        let acks = selected_rows
            .iter()
            .map(|row| match ack_boundary {
                BranchAckBoundary::Preserve => self.acks[*row].clone(),
                BranchAckBoundary::Reingestor(_) => AckSet::empty(),
            })
            .collect::<Vec<_>>();
        let mut batch = match RelayRecordBatch::from_filtered_parts(
            selection.key,
            filtered_batch,
            metadata,
            acks,
        ) {
            Ok(batch) => batch,
            Err(error) => {
                return Err(IngestGroupFailure::new(
                    error.change_context(IngestGroupError::FilteredRelayBatch),
                    selected_rows
                        .iter()
                        .map(|row| self.acks[*row].clone())
                        .collect(),
                ));
            }
        };
        match ack_boundary {
            BranchAckBoundary::Preserve => {}
            BranchAckBoundary::Reingestor(AckMode::Attached) => {
                let mut attached = Vec::with_capacity(selected_rows.len());
                for row in selected_rows {
                    attached.push(self.acks[row].attached());
                    self.acks[row].ack_success();
                }
                batch.acks = RowAcks::from(attached);
            }
            BranchAckBoundary::Reingestor(AckMode::Detached) => {
                for row in selected_rows {
                    self.acks[row].ack_success();
                }
            }
        }
        Ok(batch)
    }

    /// The branch's rows as a predicate over the batch, with each row's bit set directly from the
    /// selection rather than from a mask of the batch's length.
    pub(super) fn branch_predicate(
        &self,
        selection: &RoutedBranchSelection,
    ) -> error_stack::Result<BooleanArray, IngestGroupError> {
        let row_count = self.batch.batch().num_rows();
        let mut selected = BooleanBufferBuilder::new(row_count);
        selected.append_n(row_count, false);
        for &row in &selection.rows {
            if row >= row_count {
                return Err(Report::new(
                    IngestGroupError::BranchSelectionRowOutOfBounds {
                        row,
                        batch_rows: row_count,
                    },
                ));
            }
            selected.set_bit(row, true);
        }
        Ok(BooleanArray::new(selected.finish(), None))
    }
}

/// One output branch of a prepared input: its batch, or why it could not be filtered, with the
/// acknowledgements the failure preserves.
pub(super) type PreparedBranch = Result<RelayRecordBatch, IngestGroupFailure<Vec<AckSet>>>;

/// The input's existing failure-preservation copy, with renewal presence learned while cloning.
/// Both admission waits can then check the same obligation without scanning every row again.
struct BranchInputAcknowledgements {
    acks: Vec<AckSet>,
    needs_keepalive: bool,
}

impl BranchInputAcknowledgements {
    fn cloned(source: &[AckSet]) -> Self {
        let mut needs_keepalive = false;
        let mut acks = Vec::with_capacity(source.len());
        for source_acks in source {
            let cloned_acks = source_acks.clone();
            needs_keepalive |= !cloned_acks.is_empty();
            acks.push(cloned_acks);
        }
        Self {
            acks,
            needs_keepalive,
        }
    }

    fn into_vec(self) -> Vec<AckSet> {
        self.acks
    }
}

impl AcknowledgementKeepalive for BranchInputAcknowledgements {
    fn needs_keepalive(&self) -> bool {
        self.needs_keepalive
    }

    fn keep_alive(&self) {
        self.acks.as_slice().keep_alive();
    }
}

/// Builds one input's route batch, plans its output branches, and filters a batch for each, as one
/// job: inline for a small input, and behind the data-path semaphore for a larger one, since
/// grouping the rows by key and filtering a branch each run over the whole input and cannot yield.
///
/// One job per input, not one per branch, keeps an input that fans out to many branches from
/// taking more than one data-path permit or one place in its queue. The job is charged twice the
/// input's bytes, for the concatenated input and for the branch batches filtered from it, whose
/// rows together are the input's rows, and never more than one relay batch may decode into. It
/// checks for cancellation before each branch it filters. A failure that stops the whole input
/// preserves every acknowledgement it carried; a branch that fails preserves only its rows.
pub(super) async fn prepare_parametrized_entrypoint_input(
    executor: &Executor,
    ack_timing: &SharedRemoteAckTiming,
    input: EntrypointInput,
    ack_boundary: BranchAckBoundary,
) -> Result<Vec<PreparedBranch>, IngestGroupFailure<Vec<AckSet>>> {
    let acks = BranchInputAcknowledgements::cloned(&input.acks);
    let decoded_limit = executor.limits().relay_decoded_bytes.as_u64();
    let charge = match input.batch.estimated_bytes().checked_mul(2) {
        Some(bytes) => bytes.min(decoded_limit),
        None => decoded_limit,
    };
    let reservation = match ack_timing
        .keep_alive_while_pending(&acks, executor.reserve(DataKind::Completion, charge))
        .await
    {
        Ok(reservation) => reservation,
        Err(error) => {
            return Err(IngestGroupFailure::new(
                error.change_context(IngestGroupError::Execution {
                    operation: IngestGroupAdmittedOperation::PrepareBranchInput,
                }),
                acks.into_vec(),
            ));
        }
    };
    let prepared = ack_timing
        .keep_alive_while_pending(
            &acks,
            executor.run(
                CpuForm::BySize(CpuSemaphore::DataPath),
                reservation,
                move |_charge, cancellation| {
                    let batch = EntrypointDispatchBatch::from_inputs(vec![input])?;
                    let selections = match batch.branch_selections() {
                        Ok(selections) => selections,
                        Err(error) => {
                            return Err(IngestGroupFailure::new(error, batch.acks.clone()));
                        }
                    };
                    let mut branches = Vec::with_capacity(selections.len());
                    for selection in selections {
                        if let Err(cancelled) = cancellation.check() {
                            return Err(IngestGroupFailure::new(
                                Report::new(cancelled).change_context(
                                    IngestGroupError::Execution {
                                        operation: IngestGroupAdmittedOperation::PrepareBranchInput,
                                    },
                                ),
                                batch.acks.clone(),
                            ));
                        }
                        branches.push(batch.filter_branch(selection, ack_boundary));
                    }
                    Ok(branches)
                },
            ),
        )
        .await;
    match prepared {
        Ok(prepared) => prepared,
        Err(error) => Err(IngestGroupFailure::new(
            error.change_context(IngestGroupError::Execution {
                operation: IngestGroupAdmittedOperation::PrepareBranchInput,
            }),
            acks.into_vec(),
        )),
    }
}

/// Target of one hand-off from an ingest boundary to its relay unit's current owner.
struct UnitOwnerDelivery<'a> {
    domain: &'a DomainName,
    relay: &'a RelayName,
    services: &'a RelayBoundaryServices,
    unit: Unit,
    entry: OwnerEntry,
    executor: &'a Executor,
}

impl Runtime {
    #[cfg_attr(
        nervix_lint,
        nervix::error_boundary(
            outcome,
            reason = "dispatch returns the unadmitted batch when its owner cannot accept it; this \
                      is an ownership refusal, not an operation failure"
        )
    )]
    /// Hands `batch` to the owner of the unit of `relay` its key lands in: this node's owner buffer
    /// of that unit when this node owns it, and otherwise a delivery to the unit's owner. `entry`
    /// says how it passes the relay's gates on either way: a producer's batch as a producer, and a
    /// batch another node delivered to the relay's owner here as what the relay already accepted.
    ///
    /// A route change can move the unit before its former owner admits a delivery to it. The rows
    /// no owner admitted then follow the unit to its owner on the new route once that route is in
    /// force: the next delivery waits at the unit's dispatch gate, which the change holds until it
    /// has installed the route. Each further delivery follows another such change, so the rows go
    /// round at most once per route change that happens while they travel.
    ///
    /// A delivery to another node encodes its body and stores its records through `executor`, the
    /// executor of the unit that hands the batch on, or the relay's for a batch it already accepted.
    ///
    /// The former owner can have admitted the first rows of `batch`, and it reports them alive to
    /// their sources only until it answers them. Whoever handed `batch` over keeps a share of every
    /// row until the last one is in the relay. So once rows follow their unit, every row of `batch`
    /// is reported alive here until then.
    pub(in crate::runtime) async fn ingest_stream_boundary_message(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        services: &RelayBoundaryServices,
        batch: &RelayRecordBatch,
        executor: &Executor,
        entry: OwnerEntry,
    ) -> RelayDispatchResult {
        // A producer on another node sent this batch before it applied the drop that removed the
        // relay, with every producer and consumer of it: the batch counts as done.
        if services.is_dropped() {
            return Ok(());
        }
        let unit = match services.unit_of(&batch.key) {
            Ok(unit) => unit,
            Err(refusal) => {
                let reason = format!("{refusal:#}");
                for ack in batch.acks.iter() {
                    ack.no_ack(reason.clone());
                }
                let cause = refusal.change_context(RelayRefusal::Partition);
                return Err(RelayRejection::new(batch.clone(), cause));
            }
        };
        let mut rerouted: Option<Box<RelayRecordBatch>> = None;
        loop {
            nervix_primitives::task::consume_budget().await;
            let (pending, reported): (&RelayRecordBatch, &[AckSet]) = match &rerouted {
                Some(rows) => (rows, &batch.acks),
                None => (batch, &[]),
            };
            let delivery = {
                let delivery = std::pin::pin!(self.deliver_to_unit_owner(
                    UnitOwnerDelivery {
                        domain,
                        relay,
                        services,
                        unit,
                        entry,
                        executor,
                    },
                    pending,
                ));
                services
                    .remote_ack_timing
                    .keep_alive_while_pending(reported, delivery)
                    .await
            };
            match delivery {
                OwnerDelivery::Admitted => return Ok(()),
                OwnerDelivery::Failed(rejection) => return Err(rejection),
                OwnerDelivery::Rerouted(rows) => rerouted = Some(rows),
            }
        }
    }

    /// Hands `batch` to the owner the route in force names for `target.unit`: to this node's owner
    /// buffer of the unit, or in a delivery to the owner on another node.
    async fn deliver_to_unit_owner(
        &self,
        target: UnitOwnerDelivery<'_>,
        batch: &RelayRecordBatch,
    ) -> OwnerDelivery {
        let UnitOwnerDelivery {
            domain,
            relay,
            services,
            unit,
            entry,
            executor,
        } = target;
        if self.owns_relay_unit(services, unit) {
            return services
                .deliver_to_local_owner(domain, relay, batch, unit, entry)
                .await;
        }
        match entry {
            OwnerEntry::Produced => {
                services
                    .dispatch_to_owner(domain, relay, batch, unit, executor)
                    .await
            }
            OwnerEntry::Accepted => {
                services
                    .forward_accepted_to_owner(domain, relay, batch, unit, executor)
                    .await
            }
        }
    }

    /// Executes the collected ingest group, then builds one Arrow batch per (relay,
    /// branch key) and forwards each batch to its branch entrypoint.
    ///
    /// This is the counterpart to `IngestGroupDispatch::collector`. Building the batch once per
    /// group replaces N single-row batch constructions, N channel sends, and the hop behind the
    /// node's data-path semaphore the route task would pay per message.
    ///
    /// Every failure below is handled before it is returned: the affected acknowledgements go to
    /// a reported batch failure of the ingestor, which refuses them. The returned error is a second copy of the first such failure, for callers that
    /// need to stop rather than continue collecting. A caller that only continues is therefore
    /// right to discard it, and discarding it loses no report. Such a caller names
    /// [`INGEST_FLUSH_FAILURES_ARE_HANDLED`] as its reason.
    ///
    /// The group counts as work its unit admitted until its entrypoints hold every row it routed.
    /// A flush that leaves rows in the group leaves their count with them.
    pub(in crate::runtime) async fn flush_ingest_collector(
        &self,
        domain: &DomainName,
        ingestor: &IngestorName,
        parametrized_senders: &HashMap<RelayName, mpsc::Sender<EntrypointInput>>,
        collector: &mut IngestRouteCollector,
    ) -> error_stack::Result<(), IngestGroupError> {
        let flushed = self
            .hand_on_open_group(domain, ingestor, parametrized_senders, collector)
            .await;
        if collector.is_empty() {
            collector.counted = None;
        }
        flushed
    }

    /// Executes the open group and forwards what it routed, as [`Self::flush_ingest_collector`]
    /// describes.
    async fn hand_on_open_group(
        &self,
        domain: &DomainName,
        ingestor: &IngestorName,
        parametrized_senders: &HashMap<RelayName, mpsc::Sender<EntrypointInput>>,
        collector: &mut IngestRouteCollector,
    ) -> error_stack::Result<(), IngestGroupError> {
        if collector.is_empty() {
            return Ok(());
        }
        let mut first_error = None;
        let routing =
            collector
                .routing_snapshot(self, domain)
                .change_context(IngestGroupError::Routing {
                    domain: domain.clone(),
                })?;
        if let Some((context, rows)) = collector.take_pending()? {
            if context.domain != *domain || context.ingestor != *ingestor {
                return Err(Report::new(IngestGroupError::FlushIdentity {
                    group_domain: context.domain,
                    group_ingestor: context.ingestor,
                    requested_domain: domain.clone(),
                    requested_ingestor: ingestor.clone(),
                }));
            }
            // The rows routed before a failure still go on. Taking the group ended its idle close,
            // so no later flush would be due for them.
            if let Err(error) = self
                .execute_ingest_group(&routing, &context, rows, collector)
                .await
            {
                first_error = Some(error);
            }
        }
        if collector.is_empty() {
            return match first_error {
                Some(error) => Err(error),
                None => Ok(()),
            };
        }
        let groups = collector.drain_groups();
        if routing.passive_only {
            let error = Report::new(IngestGroupError::DomainNotRunning {
                domain: domain.clone(),
            });
            for group in &groups {
                self.handle_batch_failure_for_acks(
                    domain,
                    &NodeRef::new(ModelKind::Ingestor, ingestor),
                    group.messages.iter().map(|message| &message.acks),
                    // Nervix stopped the domain or the branch the payload was for: it cut the work.
                    MessageErrorClass::INTERRUPTED,
                    &error,
                );
            }
            return Err(first_error.unwrap_or(error));
        }

        for RoutedGroup { relay, messages } in groups {
            nervix_primitives::task::consume_budget().await;
            let acks = messages
                .iter()
                .map(|message| message.acks.clone())
                .collect::<Vec<_>>();
            let Some(schema) = routing.relay_schemas.get(&relay).cloned() else {
                let error = Report::new(IngestGroupError::RelaySchemaMissing {
                    domain: domain.clone(),
                    relay: relay.clone(),
                });
                self.handle_batch_failure_for_acks(
                    domain,
                    &NodeRef::new(ModelKind::Ingestor, ingestor),
                    acks.iter(),
                    // The ingestor's own routing failed, which breaks Nervix's contract.
                    MessageErrorClass::INTERNAL,
                    &error,
                );
                first_error.get_or_insert(error);
                continue;
            };
            let batch = match RelayRecordBatch::from_messages(schema, messages) {
                Ok(batch) => batch,
                Err(error) => {
                    let error = error.change_context(IngestGroupError::RelayBatch {
                        relay: relay.clone(),
                    });
                    self.handle_batch_failure_for_acks(
                        domain,
                        &NodeRef::new(ModelKind::Ingestor, ingestor),
                        acks.iter(),
                        // The ingestor's own routing failed, which breaks Nervix's contract.
                        MessageErrorClass::INTERNAL,
                        &error,
                    );
                    first_error.get_or_insert(error);
                    continue;
                }
            };
            let Some(sender) = parametrized_senders.get(&relay) else {
                let error = Report::new(IngestGroupError::BranchEntrypointMissing {
                    ingestor: ingestor.clone(),
                    relay: relay.clone(),
                });
                self.handle_batch_failure_for_acks(
                    domain,
                    &NodeRef::new(ModelKind::Ingestor, ingestor),
                    batch.acks.iter(),
                    // The ingestor's own routing failed, which breaks Nervix's contract.
                    MessageErrorClass::INTERNAL,
                    &error,
                );
                first_error.get_or_insert(error);
                continue;
            };
            if let Err(error) = sender.send(batch).await {
                let batch = error.0;
                let error = Report::new(IngestGroupError::BranchEntrypointClosed {
                    ingestor: ingestor.clone(),
                    relay: relay.clone(),
                });
                self.handle_batch_failure_for_acks(
                    domain,
                    &NodeRef::new(ModelKind::Ingestor, ingestor),
                    batch.acks.iter(),
                    // Nervix stopped the domain or the branch the payload was for: it cut the work.
                    MessageErrorClass::INTERRUPTED,
                    &error,
                );
                first_error.get_or_insert(error);
            }
        }
        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    /// Accepts the rows an ingestor decoded into the current ingest group.
    ///
    /// Program execution is deliberately deferred until `flush_ingest_collector`, so
    /// ingestors that receive one record per poll still enter the columnar VM once for the
    /// collected group rather than once per call to this method.
    pub(in crate::runtime) async fn dispatch_ingested_records(
        &self,
        dispatch: IngestGroupDispatch<'_>,
    ) -> error_stack::Result<(), IngestGroupError> {
        let IngestGroupDispatch {
            handles,
            domain,
            ingestor,
            timestamp_source,
            output_routes,
            filter_where,
            runs,
            ingested_at,
            collector,
        } = dispatch;
        #[cfg(feature = "testing")]
        self.inner
            .fault_injection
            .pause_ingestor_dispatch_if_armed(domain, ingestor)
            .await;
        collector
            .collect(IngestGroupContribution {
                handles,
                domain,
                ingestor,
                timestamp_source,
                output_routes,
                filter_where,
                runs,
                ingested_at,
            })
            .change_context(IngestGroupError::Collect {
                ingestor: ingestor.clone(),
            })
    }

    /// Executes one collected ingest group.
    ///
    /// The ingestor `FILTER WHERE` runs once over the group and each route's filter-map
    /// runs once over the rows that survived it. Record and ingest-metadata columns use
    /// the same row projection while ACKs retain their corresponding hot-path indices,
    /// keeping errors and acknowledgements attributable to their original records.
    pub(super) async fn execute_ingest_group(
        &self,
        routing: &DomainRoutingSnapshot,
        context: &IngestGroupContext,
        mut rows: IngestGroupRows,
        collector: &mut IngestRouteCollector,
    ) -> error_stack::Result<(), IngestGroupError> {
        // The finished rows are the ingest group's until they are routed.
        let _rows_held = collector.held.as_ref().map(|held| held.hold_rows(&rows));
        let domain = &context.domain;
        let ingestor = &context.ingestor;
        let timestamp_source = context.timestamp_source.as_ref();
        let output_routes = &context.output_routes;
        let filter_where = context.filter_where.as_ref();

        // Ingestors that do not track acks themselves still need a root for downstream
        // resolution to land on. Those completions are deliberately never observed.
        let mut _unobserved_completions = Vec::new();
        for slot in rows.acks.iter_mut().filter(|slot| slot.is_empty()) {
            let (tracked, completion) = context.handles.tracked_root();
            *slot = tracked;
            _unobserved_completions.push(completion);
        }
        // One execution clock for the whole group: a batch is evaluated against the
        // state it was admitted with.
        let ingestion_time = context
            .handles
            .ingestion_time(domain, ingestor)
            .change_context(IngestGroupError::IngestionTime {
                domain: domain.clone(),
                ingestor: ingestor.clone(),
            })?;
        let execution_now = ingestion_time.now();

        if let Some(filter_where) = filter_where {
            let side_inputs = self
                .load_materialized_side_inputs(
                    routing,
                    domain,
                    &None,
                    &filter_where.materialized_interest,
                )
                .await
                .change_context(IngestGroupError::MaterializedState {
                    ingestor: ingestor.clone(),
                })?;
            let keys = vec![None; rows.len()];
            let outcomes = context
                .handles
                .remote_ack_timing()
                .keep_alive_while_pending(
                    rows.acks.as_slice(),
                    evaluate_filter_map_on_batch(
                        context.handles.executor(),
                        context.handles.remote_ack_timing(),
                        filter_where,
                        FilterMapOutcomeInputs {
                            carrier: &rows.batch,
                            record_metadata: &rows.record_metadata,
                            keys: &keys,
                            filter_map_metadata: rows.metadata_rows(),
                            side_inputs: &side_inputs,
                        },
                        execution_now,
                    ),
                )
                .await
                .change_context(IngestGroupError::FilterWhere {
                    ingestor: ingestor.clone(),
                })?;
            let mut keep = BooleanBufferBuilder::new(rows.len());
            let mut transformed = Vec::new();
            for (row, outcome) in outcomes.into_iter().enumerate() {
                nervix_primitives::task::consume_budget().await;
                match outcome {
                    SingleRecordFilterMapOutcome::Filtered => {
                        keep.append(false);
                        rows.acks[row].ack_success();
                    }
                    SingleRecordFilterMapOutcome::Output(record) => {
                        keep.append(true);
                        transformed.push((row, record));
                    }
                    SingleRecordFilterMapOutcome::MessageError {
                        error,
                        materialized_state,
                        ..
                    } => {
                        keep.append(false);
                        let acks = std::mem::replace(&mut rows.acks[row], AckSet::empty());
                        collector.input_refused |= self
                            .handle_ingestor_message_error(IngestorMessageError {
                                executor: context.handles.executor(),
                                routing,
                                domain,
                                ingestor,
                                record: &rows.row(row)?,
                                ingest_metadata: rows.metadata_row(row),
                                acks,
                                error,
                                materialized_state,
                                execution_now,
                            })
                            .await;
                    }
                }
            }
            rows = rows.select(&keep.finish())?;
            if !transformed.is_empty() {
                transformed.sort_unstable_by_key(|(row, _)| *row);
                let batches = transformed
                    .into_iter()
                    .map(|(_, record)| record.one_row_batch())
                    .collect::<Vec<_>>();
                let batch_refs = batches.iter().collect::<Vec<_>>();
                rows.batch = Arc::new(RuntimeRecordBatch::concat(&batch_refs).change_context(
                    IngestGroupError::RuntimeSchema {
                        operation: IngestGroupRecordOperation::ConcatenateTransformedRows,
                    },
                )?);
            }
        }
        rows = self
            .refuse_unrepresentable_metadata(routing, context, rows, collector, execution_now)
            .await?;
        if rows.is_empty() {
            return Ok(());
        }

        // Resolve the event timestamp once from the decoded Arrow batch. The window kernel
        // produces one bit per row, so a rejected event does not discard its admitted neighbors.
        let event_timestamps = ingestion_time
            .select_column(
                timestamp_source,
                &rows.batch,
                &rows.record_metadata,
                &rows.ingest_metadata,
            )
            .change_context(IngestGroupError::IngestionTime {
                domain: domain.clone(),
                ingestor: ingestor.clone(),
            })?;
        let admitted = ingestion_time.admit_column(&event_timestamps);
        let error_fields = match timestamp_source {
            Some(IngestTimestampSource::At(field)) => vec![FieldPath::new(field.as_str())],
            Some(IngestTimestampSource::AtMetadata(field)) => vec![FieldPath::new(format!(
                "{INGEST_METADATA_NAMESPACE}.{}",
                field.as_str()
            ))],
            Some(IngestTimestampSource::Now) | None => Vec::new(),
        };
        if admitted.count_set_bits() != rows.len() {
            for row in 0..rows.len() {
                nervix_primitives::task::consume_budget().await;
                if admitted.value(row) {
                    continue;
                }
                let missing = event_timestamps.is_null(row);
                let error = raised_message_error(
                    execution_now,
                    MessageErrorClass::VALIDATION,
                    ingestion_time
                        .rejection(timestamp_source, missing)
                        .to_string(),
                    MessageErrorOperation::Admit,
                    None,
                    error_fields.clone(),
                );
                let acks = std::mem::replace(&mut rows.acks[row], AckSet::empty());
                collector.input_refused |= self
                    .handle_ingestor_message_error(IngestorMessageError {
                        executor: context.handles.executor(),
                        routing,
                        domain,
                        ingestor,
                        record: &rows.row(row)?,
                        ingest_metadata: rows.metadata_row(row),
                        acks,
                        error,
                        materialized_state: HashMap::default(),
                        execution_now,
                    })
                    .await;
            }
        }
        rows.record_metadata = RecordMetadataColumns::from_timestamp_column(&event_timestamps);
        rows = rows.select(&admitted)?;
        if rows.is_empty() {
            return Ok(());
        }
        let estimated_bytes = rows.batch.estimated_bytes();
        let row_count: u64 = rows.len().arch_into();
        // One decoded group is one metrics recording unit. Its latest event time gives the
        // rolling domain rate the group's high-water mark.
        let domain_timestamp = rows.record_metadata.latest_high_watermark();
        collector
            .metrics
            .observe(row_count, estimated_bytes, domain_timestamp);
        context.handles.mark_metrics();

        // Every route filters the same surviving group in one VM execution. Outcomes are
        // transposed back onto their originating row so each record's ack split still
        // counts only the routes that actually took it.
        /// One output route's result for one input row, kept with the branch key that route
        /// constructed so the row's ACK can be split across every route it reached.
        struct RoutedOutcome {
            output_index: usize,
            outcome: SingleRecordFilterMapOutcome,
            key: Option<BranchKey>,
        }

        /// One route that produced a record, waiting for its share of the input row's ACK.
        struct RouteOutput {
            output_index: usize,
            key: Option<BranchKey>,
            record: RuntimeRow,
        }

        /// One route that failed, waiting for its share of the input row's ACK.
        struct RouteError {
            output_index: usize,
            error: RaisedMessageError,
            partial_output: Option<RuntimeRecordBatch>,
            materialized_state: HashMap<String, RuntimeValue>,
        }

        let mut routed = (0..rows.len())
            .map(|_| Vec::<RoutedOutcome>::new())
            .collect::<Vec<_>>();
        for (output_index, output) in output_routes.routes.iter().enumerate() {
            nervix_primitives::task::consume_budget().await;
            let side_inputs = self
                .load_materialized_side_inputs(
                    routing,
                    domain,
                    &None,
                    &output.program.materialized_interest,
                )
                .await
                .change_context(IngestGroupError::RouteMaterializedState {
                    ingestor: ingestor.clone(),
                    relay: output.relay.clone(),
                })?;
            let keys = vec![None; rows.len()];
            let outcomes = context
                .handles
                .remote_ack_timing()
                .keep_alive_while_pending(
                    rows.acks.as_slice(),
                    evaluate_filter_map_on_batch(
                        context.handles.executor(),
                        context.handles.remote_ack_timing(),
                        &output.program,
                        FilterMapOutcomeInputs {
                            carrier: &rows.batch,
                            record_metadata: &rows.record_metadata,
                            keys: &keys,
                            filter_map_metadata: rows.metadata_rows(),
                            side_inputs: &side_inputs,
                        },
                        execution_now,
                    ),
                )
                .await
                .change_context(IngestGroupError::RouteProgram {
                    ingestor: ingestor.clone(),
                    relay: output.relay.clone(),
                })?;
            let mut route_keys = (0..rows.len()).map(|_| None).collect::<Vec<_>>();
            let mut branch_state_snapshot = HashMap::default();
            if let Some((parametrization_program, partition_field)) =
                output.parametrization.construction()
            {
                let successful = outcomes
                    .iter()
                    .enumerate()
                    .filter_map(|(row, outcome)| {
                        if let SingleRecordFilterMapOutcome::Output(record) = outcome {
                            Some((row, record.one_row_batch()))
                        } else {
                            None
                        }
                    })
                    .collect::<Vec<_>>();
                if !successful.is_empty() {
                    let input_rows = successful.iter().map(|(row, _)| *row).collect::<Vec<_>>();
                    let output_batches = successful
                        .iter()
                        .map(|(_, batch)| batch)
                        .collect::<Vec<_>>();
                    let output_batch = RuntimeRecordBatch::concat(&output_batches).change_context(
                        IngestGroupError::RuntimeSchema {
                            operation: IngestGroupRecordOperation::ConcatenateBranchOutputs,
                        },
                    )?;
                    let input_batch = rows.batch.take(&input_rows).change_context(
                        IngestGroupError::RuntimeSchema {
                            operation: IngestGroupRecordOperation::SelectParametrizationInputs,
                        },
                    )?;
                    let input_keys = vec![None; input_rows.len()];
                    let side_inputs = self
                        .load_materialized_side_inputs(
                            routing,
                            domain,
                            &None,
                            &parametrization_program.program.materialized_interest,
                        )
                        .await
                        .change_context(IngestGroupError::RouteMaterializedState {
                            ingestor: ingestor.clone(),
                            relay: output.relay.clone(),
                        })?;
                    branch_state_snapshot = relay_state_snapshot_from_side_inputs(&side_inputs);
                    let external_partitions = match partition_field {
                        Some(projection) => {
                            let partitions = projection.partitions.ok_or_else(|| {
                                Report::new(IngestGroupError::AwaitingPartitionTopology)
                            })?;
                            let source = projection.source.ok_or_else(|| {
                                Report::new(IngestGroupError::AwaitingPartitionTopology)
                            })?;
                            Some(
                                rows.ingest_metadata
                                    .external_partitions(projection.field, &input_rows, source)
                                    .change_context(IngestGroupError::Metadata {
                                        operation: IngestMetadataOperation::Select,
                                    })?
                                    .into_iter()
                                    .map(|partition| {
                                        let unit =
                                            partitions.unit_of(partition).ok_or_else(|| {
                                                Report::new(
                                                    IngestGroupError::AwaitingPartitionTopology,
                                                )
                                            })?;
                                        Ok(nervix_models::InheritedPartitionOrigin {
                                            partition,
                                            epoch: projection.epoch,
                                            unit,
                                        })
                                    })
                                    .collect::<Result<Vec<_>, Report<IngestGroupError>>>()?,
                            )
                        }
                        None => None,
                    };
                    let evaluated = context
                        .handles
                        .remote_ack_timing()
                        .keep_alive_while_pending(
                            rows.acks.as_slice(),
                            evaluate_parametrization_program(
                                ProgramRun {
                                    executor: context.handles.executor(),
                                    now: execution_now,
                                    ack_timing: context.handles.remote_ack_timing(),
                                },
                                parametrization_program,
                                &input_batch,
                                &output_batch,
                                &input_keys,
                                &side_inputs,
                                external_partitions.as_deref(),
                            ),
                        )
                        .await
                        .change_context(IngestGroupError::ParametrizationProgram {
                            ingestor: ingestor.clone(),
                            relay: output.relay.clone(),
                        })?;
                    for (row, key) in input_rows.into_iter().zip(evaluated) {
                        route_keys[row] = Some(key.map(Some));
                    }
                }
            } else {
                // An ingestor's input is unparametrized, so a route that preserves the incoming
                // branch leaves its records unparametrized as well.
                for (row, outcome) in outcomes.iter().enumerate() {
                    if let SingleRecordFilterMapOutcome::Output(_) = outcome {
                        route_keys[row] = Some(Ok(None));
                    }
                }
            }
            for (row, outcome) in outcomes.into_iter().enumerate() {
                if let SingleRecordFilterMapOutcome::Filtered = outcome {
                    continue;
                }
                match outcome {
                    SingleRecordFilterMapOutcome::Output(record) => {
                        let branch_result = route_keys[row].take().ok_or_else(|| {
                            Report::new(IngestGroupError::MissingParametrizationResult {
                                ingestor: ingestor.clone(),
                                relay: output.relay.clone(),
                                row,
                            })
                        })?;
                        match branch_result {
                            Ok(key) => routed[row].push(RoutedOutcome {
                                output_index,
                                outcome: SingleRecordFilterMapOutcome::Output(record),
                                key,
                            }),
                            Err(error) => routed[row].push(RoutedOutcome {
                                output_index,
                                outcome: SingleRecordFilterMapOutcome::MessageError {
                                    error: raised_message_error(
                                        execution_now,
                                        MessageErrorClass::EVALUATION,
                                        error.to_string(),
                                        MessageErrorOperation::Parametrization,
                                        None,
                                        std::iter::empty(),
                                    ),
                                    partial_output: Some(record.one_row_batch()),
                                    materialized_state: branch_state_snapshot.clone(),
                                },
                                key: None,
                            }),
                        }
                    }
                    outcome => routed[row].push(RoutedOutcome {
                        output_index,
                        outcome,
                        key: None,
                    }),
                }
            }
        }

        for (row, outcomes) in routed.into_iter().enumerate() {
            nervix_primitives::task::consume_budget().await;
            let acks = std::mem::replace(&mut rows.acks[row], AckSet::empty());
            if outcomes.is_empty() {
                acks.ack_success();
                continue;
            }
            let mut route_errors = Vec::new();
            let mut route_outputs = Vec::new();
            for routed in outcomes {
                match routed.outcome {
                    SingleRecordFilterMapOutcome::Filtered => {}
                    SingleRecordFilterMapOutcome::Output(record) => {
                        route_outputs.push(RouteOutput {
                            output_index: routed.output_index,
                            key: routed.key,
                            record,
                        });
                    }
                    SingleRecordFilterMapOutcome::MessageError {
                        error,
                        partial_output,
                        materialized_state,
                    } => route_errors.push(RouteError {
                        output_index: routed.output_index,
                        error,
                        partial_output,
                        materialized_state,
                    }),
                }
            }
            let routed_count = route_errors.len() + route_outputs.len();
            let mut ack_queue = VecDeque::with_capacity(routed_count);
            for _ in 1..routed_count {
                ack_queue.push_back(acks.attached());
            }
            ack_queue.push_front(acks);
            for route_error in route_errors {
                let acks = ack_queue
                    .pop_front()
                    .verified("the queue above was filled with one ACK entry per route");
                let outcome = self
                    .handle_structured_message_error(MessageErrorHandling {
                        executor: context.handles.executor(),
                        routing: Some(routing),
                        domain,
                        node_kind: ModelKind::Ingestor,
                        node: &ModelName::from(ingestor),
                        arms: Some(ErrorArmsSite::Route(route_error.output_index)),
                        message: RelayMessage {
                            key: None,
                            record: rows.row(row)?,
                            acks,
                        },
                        error: route_error.error,
                        partial_output: route_error.partial_output,
                        materialized_state: route_error.materialized_state,
                        ingest_metadata: rows.metadata_row(row),
                        execution_now,
                    })
                    .await;
                collector.input_refused |= outcome == MessageErrorOutcome::Refused;
            }
            for route_output in route_outputs {
                let acks = ack_queue
                    .pop_front()
                    .verified("the queue above was filled with one ACK entry per route");
                let output = &output_routes.routes[route_output.output_index];
                collector.push(
                    &output.relay,
                    RelayMessage {
                        key: route_output.key,
                        record: route_output.record,
                        acks,
                    },
                );
            }
        }
        Ok(())
    }

    /// Refuses every row whose message handed a field the ingestor's programs read a value that
    /// field's type cannot hold, through every output route's error arms with class
    /// `validation` and operation `admit`, and returns the rows that remain. A group none of whose
    /// messages was refused returns as it came, without visiting a row.
    async fn refuse_unrepresentable_metadata(
        &self,
        routing: &DomainRoutingSnapshot,
        context: &IngestGroupContext,
        mut rows: IngestGroupRows,
        collector: &mut IngestRouteCollector,
        execution_now: Timestamp,
    ) -> error_stack::Result<IngestGroupRows, IngestGroupError> {
        if !rows.ingest_metadata.refuses_any() {
            return Ok(rows);
        }
        let mut keep = BooleanBufferBuilder::new(rows.len());
        for row in 0..rows.len() {
            nervix_primitives::task::consume_budget().await;
            let Some(refusal) = rows.ingest_metadata.refusal(row) else {
                keep.append(true);
                continue;
            };
            let error = raised_message_error(
                execution_now,
                MessageErrorClass::VALIDATION,
                refusal.message(),
                MessageErrorOperation::Admit,
                None,
                [refusal.field_path()],
            );
            keep.append(false);
            let acks = std::mem::replace(&mut rows.acks[row], AckSet::empty());
            collector.input_refused |= self
                .handle_ingestor_message_error(IngestorMessageError {
                    executor: context.handles.executor(),
                    routing,
                    domain: &context.domain,
                    ingestor: &context.ingestor,
                    record: &rows.row(row)?,
                    ingest_metadata: rows.metadata_row(row),
                    acks,
                    error,
                    materialized_state: HashMap::default(),
                    execution_now,
                })
                .await;
        }
        rows.select(&keep.finish())
    }

    /// Fans an ingestor-wide message error out to every output route's error arms, splitting
    /// ACKs the same way a routed message would have, and returns whether a route refused the row:
    /// its arms rethrew the error or none handled it.
    pub(super) async fn handle_ingestor_message_error(
        &self,
        handling: IngestorMessageError<'_>,
    ) -> bool {
        let IngestorMessageError {
            executor,
            routing,
            domain,
            ingestor,
            record,
            ingest_metadata,
            acks,
            error,
            materialized_state,
            execution_now,
        } = handling;
        // A failure before the router belongs to no route, so the ingestor's own list handles it,
        // once.
        let outcome = self
            .handle_structured_message_error(MessageErrorHandling {
                executor,
                routing: Some(routing),
                domain,
                node_kind: ModelKind::Ingestor,
                node: &ModelName::from(ingestor),
                arms: Some(ErrorArmsSite::Node),
                message: RelayMessage {
                    key: None,
                    record: record.clone(),
                    acks,
                },
                error,
                partial_output: None,
                materialized_state,
                ingest_metadata,
                execution_now,
            })
            .await;
        outcome == MessageErrorOutcome::Refused
    }
}

impl RequestIntake {
    /// Runs one validated client batch through its ingestor as one ingest group, then forwards
    /// the routed rows to their branch entrypoints. The caller counts the batch among the
    /// ingestor's work while this runs.
    ///
    /// Like [`Runtime::flush_ingest_collector`], every failure after the rows entered the group is
    /// reported as the ingestor's batch failure or handled by its error arms before it is
    /// returned.
    pub(super) async fn dispatch_client_batch(
        &self,
        runtime: &Runtime,
        dispatch: ClientBatchDispatch<'_>,
    ) -> error_stack::Result<(), IngestGroupError> {
        let ClientBatchDispatch {
            user,
            batch,
            payload_bytes,
            acks,
            ingested_at,
        } = dispatch;
        let row_count = batch.batch().num_rows();
        if row_count == 0 {
            return Ok(());
        }
        #[cfg(feature = "testing")]
        runtime
            .inner
            .fault_injection
            .pause_ingestor_dispatch_if_armed(&self.context.domain, &self.context.ingestor)
            .await;
        let fields = ClientBatchMetadata {
            user,
            payload_bytes,
        };
        let ingest_metadata = IngestFilterMapMetadata::client_batch(
            self.context.output_routes.metadata.clone(),
            &fields,
            row_count,
        )
        .change_context(IngestGroupError::Metadata {
            operation: IngestMetadataOperation::Finish,
        })?;
        debug_assert_eq!(acks.len(), row_count);
        // Every row of the batch was received at the one instant the batch was admitted.
        let record_metadata =
            RecordMetadataColumns::from_ingestion_nanos(vec![ingested_at.unix_nanos(); row_count]);
        let rows = IngestGroupRows {
            batch: Arc::new(batch),
            record_metadata,
            ingest_metadata,
            acks,
        };
        let mut collector = self.collector(runtime, IngestMetadataProjection::none(), row_count);
        let domain = &self.context.domain;
        let routing = collector.routing_snapshot(runtime, domain).change_context(
            IngestGroupError::Routing {
                domain: domain.clone(),
            },
        )?;
        runtime
            .execute_ingest_group(&routing, &self.context, rows, &mut collector)
            .await?;
        self.flush(runtime, &mut collector).await
    }
}

#[cfg(test)]
#[path = "ingest_group_tests.rs"]
mod tests;
