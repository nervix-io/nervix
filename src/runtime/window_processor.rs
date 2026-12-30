//! Branch-local window processor execution.
//!
//! Layer: data plane.
//! - **Owns.** The rows a branch's window retains, admitting evaluated batches into the window's
//!   accumulators, due-window emission, stepping, and eviction.
//! - **Depends on.** Validated window plans, Arrow batches, the window accumulators, and bound
//!   domain time.
//! - **Must not know.** Plexus parsing, placement decisions or connector transports.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use error_stack::{Report, ResultExt as _};

use self::output::{
    build_window_output, capture_partial_window_columns, report_failed_window_output,
    window_output_with_partial,
};
use super::{
    window_state_charge::{WindowChargeRule, WindowStateCharge},
    *,
};

mod output;

/// Every way a window processor fails, from evaluating one batch's aggregate arguments to
/// publishing the branch-local window it owns.
#[derive(Debug, thiserror::Error)]
pub(super) enum WindowProcessorError {
    #[error("window aggregate requires a non-empty window")]
    EmptyWindow,
    #[error("{} failed to collect retained window values", .function.plexus_name())]
    Collection { function: WindowAggregateFunction },
    #[error("fixed window collection requires {expected} retained rows, found {rows}")]
    CollectionLength { expected: i32, rows: i32 },
    #[error("window collection cannot address {rows} retained rows with list offsets")]
    CollectionRows { rows: usize },
    #[error("window collection exceeds variable offsets at argument depth {depth}")]
    CollectionOffsets { depth: usize },
    #[error("window collection working memory size overflows")]
    CollectionSizeOverflow,
    #[error("window collection working memory was not admitted")]
    CollectionAdmission,
    #[error("window collection data execution failed")]
    CollectionExecution,
    #[error("window collection cannot produce the compiled {data_type:?} output type")]
    CollectionOutputType { data_type: ArrowDataType },
    #[error("failed to build the window collection output column")]
    BuildCollection,
    #[error(
        "window collection output has {bytes} decoded bytes, exceeding the relay limit {limit}"
    )]
    CollectionOutputLimit { bytes: u64, limit: u64 },
    #[error("window collection output cannot be carried as a relay batch")]
    CollectionOutput,
    #[error("window processor '{}' failed to snapshot branch state", .processor.as_str())]
    Snapshot { processor: ModelName },
    #[error(
        "window processor '{}' could not read its domain time to publish its window",
        .processor.as_str()
    )]
    PublicationTime { processor: ModelName },
    #[error(
        "window snapshot accumulator count {accumulators} does not match aggregate demand count \
         {demands}"
    )]
    SnapshotDemandCount { accumulators: usize, demands: usize },
    #[error("window snapshot does not carry the {storage:?} state of aggregate structure {demand}")]
    SnapshotAccumulator {
        demand: usize,
        storage: WindowAggregateStorageKind,
    },
    #[error("window snapshot argument columns do not match the compiled aggregate demands")]
    SnapshotArgumentSchema,
    #[error("window snapshot input columns do not match the compiled input schema")]
    SnapshotInputSchema,
    #[error("window snapshot row belongs to another branch")]
    SnapshotBranchKey,
    #[error("window snapshot row sequence {found} does not follow sequence {previous}")]
    SnapshotSequence { previous: u64, found: u64 },
    #[error("window snapshot delays a removal from bucket {bucket} of {buckets} buckets")]
    SnapshotHistogramBucket { bucket: usize, buckets: usize },
    #[error("failed to encode a window entry for the branch snapshot")]
    EncodeSnapshotEntry,
    #[error("failed to restore a window entry from the branch snapshot")]
    RestoreSnapshotEntry,
    #[error("failed to project the window aggregate input batch")]
    ProjectAggregateInput,
    #[error("window aggregate input VM execution failed")]
    AggregateInputExecution,
    #[error("window aggregate input VM produced {rows} rows for {expected} input rows")]
    AggregateInputRowCount { rows: usize, expected: usize },
    #[error("window aggregate input VM did not preserve all {expected} input rows")]
    AggregateInputRowsDropped { expected: usize },
    #[error("window aggregate input VM produced no '{field}' field")]
    AggregateInputFieldMissing { field: String },
    #[error("window aggregate input VM failed with {}: {reason}", .reason.code().as_str())]
    AggregateInputRow { reason: nervix_vm::SideErrorReason },
    #[error(
        "window aggregate arguments evaluated for {evaluated} structures, the window has {demands}"
    )]
    ArgumentDemandCount { evaluated: usize, demands: usize },
    #[error("window aggregate structure {demand} was evaluated with the wrong number of arguments")]
    ArgumentShape { demand: usize },
    #[error(
        "window aggregate argument '{field}' of structure {demand} evaluated to {found:?}, \
         expected {expected:?}"
    )]
    ArgumentColumnType {
        demand: usize,
        field: String,
        expected: ArrowDataType,
        found: ArrowDataType,
    },
    #[error("{} requires finite floating-point arguments", .function.plexus_name())]
    NonFiniteArgument { function: WindowAggregateFunction },
    #[error("SUM of the window does not fit {data_type:?}")]
    SumOverflow { data_type: ArrowDataType },
    #[error("{} of the window is not finite", .function.plexus_name())]
    StatisticNotFinite { function: WindowAggregateFunction },
    #[error("{} of the window does not fit {data_type:?}", .function.plexus_name())]
    StatisticOverflow {
        function: WindowAggregateFunction,
        data_type: ArrowDataType,
    },
    #[error("window aggregate did not initialize required output field '{field}'")]
    UninitializedOutputField { field: String },
    #[error("failed to build the window aggregate output batch")]
    BuildAggregateOutput,
    #[error("window aggregate VM compile input is invalid")]
    AggregateExprInput,
    #[error("window aggregate VM execution failed")]
    AggregateExprExecution,
    #[error("window result field '{field}' failed with {}: {reason}", .reason.code().as_str())]
    AggregateExprRow {
        field: String,
        reason: nervix_vm::SideErrorReason,
    },
    #[error("window aggregate VM produced {rows} rows instead of one for field '{field}'")]
    AggregateExprRowCount { field: String, rows: usize },
    #[error("window aggregate VM produced no '{field}' output field")]
    AggregateExprFieldMissing { field: String },
    #[error("window aggregate VM produced null '{field}' output")]
    AggregateExprNullOutput { field: String },
    #[error("window needs {required} state bytes, exceeding MAX STATE SIZE {limit}B")]
    StateBudgetExceeded { required: u128, limit: u64 },
    #[error("window needs {panes} panes, exceeding its WIDTH/STEP pane limit {limit}")]
    PaneLimitExceeded { panes: usize, limit: u64 },
    #[error("approximate distinct estimate exceeds I64")]
    SketchEstimateOverflow,
    #[error("{aggregates} compiled aggregate programs do not match {routes} output routes")]
    AggregateProgramCount { routes: usize, aggregates: usize },
    #[error("failed to resolve the output schema of route '{relay}'")]
    OutputSchema { relay: RelayName },
    #[error("the aggregate of output route '{relay}' failed")]
    RouteAggregate { relay: RelayName },
    #[error("failed to construct the output row of route '{relay}'")]
    OutputRow { relay: RelayName },
    #[error("failed to build the output batch of route '{relay}'")]
    OutputBatch { relay: RelayName },
}

/// One row the window retains: its place in the window and the record it arrived as, under its
/// branch. The window answered the row's acknowledgement when it took the row in, so the row holds
/// none: it is state, as a deduplicator's key is.
#[derive(Debug)]
pub(super) struct WindowEntry {
    pub(super) row: WindowRow,
    pub(super) key: Option<BranchKey>,
    pub(super) record: RuntimeRow,
}

/// A row of an evaluated batch that the window admits.
#[derive(Debug)]
pub(super) struct WindowAdmission {
    pub(super) message: RelayMessage,
    /// The row's index within the batch's evaluated argument columns.
    pub(super) row: usize,
}

#[derive(Debug)]
pub(super) struct WindowProcessorState {
    pub(super) entries: VecDeque<WindowEntry>,
    pub(super) next_sequence: u64,
    /// The sequence of the last row that came of what the branch accepted. Rows leave oldest
    /// first, so such a row still rests here as long as this one does.
    last_accepted: Option<u64>,
    pub(super) incarnation: u64,
    pub(super) accumulators: Vec<WindowAccumulator>,
    /// How [`Self::check_admission`] counts the rows, which goes out with every copy of a window
    /// that limits its state.
    charge: Option<WindowChargeRule>,
    private: Option<nervix_execution::HeldBytes>,
    /// The copy this window lifetime published last, or the one it was restored from.
    pub(super) last_copy: LastWindowCopy,
}

/// The copy a window lifetime published last, which decides whether a final publication must
/// publish again and how soon a running copy must be persisted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LastWindowCopy {
    /// The lifetime has published no copy, and none was restored.
    Unpublished,
    /// The last copy holds every row the window confirmed before it.
    Final,
    /// The last copy was published while the branch kept running.
    Running,
}

/// What one publication of a window is.
#[derive(Debug, Clone, Copy)]
pub(super) enum WindowPublication {
    /// The branch stops or hands over after this copy, so it confirms nothing after it.
    Final,
    /// The branch keeps running after this copy, published at `now` in its domain's time.
    Running { now: Timestamp },
}

impl WindowPublication {
    /// Whether a window whose last copy is `last` and that changed since it (`changed`) must
    /// publish this copy. A final copy is published again over a running one even when nothing
    /// changed, so the copy a restore reads says the window confirmed nothing after it.
    pub(super) fn is_due(self, last: LastWindowCopy, changed: bool) -> bool {
        match self {
            Self::Running { .. } => changed,
            Self::Final => changed || last == LastWindowCopy::Running,
        }
    }
}

impl RetainedWindowRows for VecDeque<WindowEntry> {
    fn retained(&self) -> usize {
        self.len()
    }

    fn retained_row(&self, position: usize) -> &WindowRow {
        &self
            .get(position)
            .verified("accumulators address only positions of rows the window retains")
            .row
    }
}

pub(super) fn message_timestamp(message: &RelayMessage) -> Timestamp {
    record_timestamp(&message.record)
}

/// The watermark a window orders and measures `record` by.
pub(super) fn record_timestamp(record: &RuntimeRow) -> Timestamp {
    record.metadata().ingested_at_low_watermark()
}

pub(super) fn window_output_metadata(
    state: &WindowProcessorState,
    emit_high_watermark: Timestamp,
) -> error_stack::Result<RuntimeRecordMetadata, WindowProcessorError> {
    let low = state
        .entries
        .iter()
        .map(|entry| entry.row.timestamp)
        .min()
        .ok_or_else(|| Report::new(WindowProcessorError::EmptyWindow))?;
    Ok(RuntimeRecordMetadata::from_ingested_at_watermarks(
        low,
        emit_high_watermark,
    ))
}

/// Close every window that is due at `now`: send its results, and let go of the rows it steps over.
///
/// The live state says that it changed before the first result leaves. A result shows whoever sees
/// it that the window has closed, so a save asked for from then on has to wait for the closed
/// window.
pub(super) async fn flush_ready_window_processor(
    context: WindowFlushContext<'_>,
    state: &mut WindowProcessorState,
    plan: &WindowAccumulatorPlan,
    compiled_aggregates: &[CompiledWindowAggregateProgram],
    bounds: WindowBounds,
    now: Timestamp,
) {
    let WindowFlushContext {
        node_kind,
        processor,
        branch,
        output_routes,
        materialized_state,
        result_roots,
        replicated_state,
        closing,
        execution_now,
    } = context;
    // A window with no route emits nothing; its rows were confirmed as it took them in.
    if output_routes.routes.is_empty() {
        replicated_state.generations.mark_live_dirty();
        state.clear(plan);
        return;
    }
    // The rows were confirmed as the window took them in, so a window that cannot compute its
    // results keeps them, reports the failure, and tries again at its next emission.
    if output_routes.routes.len() != compiled_aggregates.len() {
        branch.runtime.handle_internal_processor_error_for_acks(
            &branch.domain,
            node_kind,
            processor,
            [],
            &Report::new(WindowProcessorError::AggregateProgramCount {
                routes: output_routes.routes.len(),
                aggregates: compiled_aggregates.len(),
            }),
        );
        return;
    }
    if state.purge_timeouts(now) {
        replicated_state.generations.mark_live_dirty();
    }
    if !window_width_met(state, bounds.width_messages, bounds.width_duration, now) {
        return;
    }
    // The branch counts the results before the rows they are made of leave the window.
    let _making = match closing {
        WindowClosing::ByInput => None,
        WindowClosing::ByTime => match result_roots.begin(state.results_origin()) {
            OwnOutput::Begun(making) => making,
            // The branch is ending: its rows stay in the window and go with it.
            OwnOutput::Refused => return,
        },
    };
    while window_width_met(state, bounds.width_messages, bounds.width_duration, now) {
        if state.entries.is_empty() {
            break;
        }
        replicated_state.generations.mark_live_dirty();
        let output_metadata = window_output_metadata(state, execution_now)
            .verified("a window with a first row has an ingestion watermark");
        for (output_index, compiled_aggregate) in compiled_aggregates.iter().enumerate() {
            nervix_primitives::task::consume_budget().await;
            let dispatch = ProcessorOutputDispatchContext {
                branch: &mut *branch,
                node_kind,
                entity_kind: ModelKind::WindowProcessor,
                processor,
                materialized_state: ProcessorMaterializedState::ResolvedAtDispatch(
                    materialized_state,
                ),
                execution_now,
            };
            match build_window_output(
                &dispatch,
                state,
                &output_routes.routes[output_index].relay,
                compiled_aggregate,
                &output_metadata,
                result_roots,
            )
            .await
            {
                Ok(forwarded) => {
                    if let Some(acks) =
                        dispatch_processor_output(dispatch, output_routes, forwarded, output_index)
                            .await
                    {
                        for ack in acks {
                            ack.ack_success();
                        }
                    }
                }
                Err(error) => {
                    report_failed_window_output(&dispatch, &output_metadata, output_index, &error)
                        .await;
                }
            }
        }
        advance_window(state, bounds.step_messages, bounds.step_duration, now);
        if state.entries.is_empty() {
            break;
        }
    }
}

/// Publish the branch's live window as `publication`, for everything outside the branch task to
/// read.
///
/// The first running copy after a final copy, or the first copy of a lifetime, is persisted at the
/// snapshot task's next poll rather than its next interval: until it is, a crash would leave a
/// restore reading a copy that claims rows the window confirmed since, or no copy at all, and the
/// loss would go unreported.
pub(super) fn publish_window_processor_live_state(
    processor: &ModelName,
    replicated_state: &ReplicatedWindowProcessorState,
    state: &mut WindowProcessorState,
    publication: WindowPublication,
) -> error_stack::Result<(), WindowProcessorError> {
    let (copy, pace, last_copy) = match publication {
        WindowPublication::Final => (
            WindowCopy::Final,
            WindowSavePace::Interval,
            LastWindowCopy::Final,
        ),
        WindowPublication::Running { now } => {
            let pace = match state.last_copy {
                LastWindowCopy::Running => WindowSavePace::Interval,
                LastWindowCopy::Unpublished | LastWindowCopy::Final => WindowSavePace::Prompt,
            };
            let copy = WindowCopy::Running { published_at: now };
            (copy, pace, LastWindowCopy::Running)
        }
    };
    replicated_state
        .replace_state(state, copy, pace)
        .change_context_lazy(|| WindowProcessorError::Snapshot {
            processor: processor.clone(),
        })?;
    state.last_copy = last_copy;
    Ok(())
}

/// The branches one restore of a window processor continued from running copies, which the
/// restore reports once, with the oldest copy's age.
///
/// It counts and keeps the oldest instant only, never a branch: a running copy lacks the rows the
/// window confirmed after it, and those rows are lost, since no source sends them again.
#[derive(Debug, Default)]
pub(super) struct WindowRecoveries {
    branches: u64,
    oldest: Option<Timestamp>,
}

impl WindowRecoveries {
    /// Count one branch that continued from a running copy published at `published_at`.
    pub(super) fn observe(&mut self, published_at: Timestamp) {
        self.branches = self
            .branches
            .checked_add(1)
            .verified("a restore builds far fewer branches than u64::MAX");
        self.oldest = match self.oldest {
            Some(oldest) => Some(oldest.min(published_at)),
            None => Some(published_at),
        };
    }

    /// Whether any branch continued from a running copy.
    pub(super) fn any(&self) -> bool {
        self.oldest.is_some()
    }

    /// Report the restore of `window` in `domain` at `info`, and count it, when any branch
    /// continued from a running copy. The oldest copy's age is measured in the domain's time, and
    /// left out when the domain's clock cannot be read or stands before the copy.
    pub(super) fn report(&self, runtime: &Runtime, domain: &DomainName, window: &ModelName) {
        let Some(oldest) = self.oldest else {
            return;
        };
        let age = Self::age_of(runtime, domain, oldest);
        runtime.observe_window_state_recovery(domain, window);
        match age {
            Some(age) => info!(
                domain = domain.as_str(),
                window = window.as_str(),
                branches = self.branches,
                oldest_copy_published_at = %oldest,
                oldest_copy_age = ?age,
                "window branches continued from running copies; rows the window confirmed after \
                 a copy are lost"
            ),
            None => info!(
                domain = domain.as_str(),
                window = window.as_str(),
                branches = self.branches,
                oldest_copy_published_at = %oldest,
                "window branches continued from running copies; rows the window confirmed after \
                 a copy are lost"
            ),
        }
    }

    /// Report at `info`, and count, the `branches` branches of `window` in `domain` that ended
    /// although a restore had brought them back, because their parametrizer partition's list of
    /// branches does not name them.
    ///
    /// A node recovers that list apart from the window's copies, so the newest list that survived
    /// can be older than they are. A branch the cluster lost its record of ends, and every row its
    /// copy held is lost with it.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "one processor restore compares its branches with their partition's list once"
        )
    )]
    pub(super) fn report_lost_branches(
        runtime: &Runtime,
        domain: &DomainName,
        window: &ModelName,
        branches: usize,
    ) {
        if branches == 0 {
            return;
        }
        runtime.observe_lost_window_branches(domain, window, branches);
        info!(
            domain = domain.as_str(),
            window = window.as_str(),
            branches,
            "window branches ended because their parametrizer's list of branches does not name \
             them; every row their copies held is lost"
        );
    }

    /// How long before the domain's current time `published_at` was, when that can be told.
    fn age_of(runtime: &Runtime, domain: &DomainName, published_at: Timestamp) -> Option<Duration> {
        let clock = match runtime.bind_domain_clock(domain) {
            Ok(clock) => clock,
            Err(error) => {
                debug!(
                    domain = domain.as_str(),
                    error = %format_args!("{error:#}"),
                    "a window recovery could not bind its domain clock to age its copies"
                );
                return None;
            }
        };
        let snapshot = match clock.snapshot() {
            Ok(snapshot) => snapshot,
            Err(error) => {
                debug!(
                    domain = domain.as_str(),
                    error = %format_args!("{error:#}"),
                    "a window recovery could not read its domain clock to age its copies"
                );
                return None;
            }
        };
        snapshot.now().duration_since(published_at)
    }
}

impl WindowProcessorState {
    pub(super) fn new(plan: &WindowAccumulatorPlan, incarnation: u64) -> Self {
        Self {
            entries: VecDeque::new(),
            next_sequence: 0,
            last_accepted: None,
            incarnation,
            accumulators: plan.empty_accumulators(),
            charge: WindowChargeRule::limiting(plan),
            private: None,
            last_copy: LastWindowCopy::Unpublished,
        }
    }

    pub(super) fn account(mut self, line: Option<&nervix_execution::HeldLine>) -> Self {
        self.private = line.map(|line| line.hold(self.private_state_bytes()));
        self
    }

    fn record_private_bytes(&mut self) {
        if self.private.is_some() {
            let bytes = self.private_state_bytes();
            if let Some(private) = &mut self.private {
                private.resize(bytes);
            }
        }
    }

    fn private_state_bytes(&self) -> u64 {
        use super::state_memory::slots;
        let mut bytes = slots::<WindowEntry>(self.entries.capacity())
            + slots::<WindowAccumulator>(self.accumulators.capacity());
        for accumulator in &self.accumulators {
            bytes += accumulator.private_heap_bytes();
        }
        bytes
    }

    /// The just-restored live state keeps one set of argument columns per decoded batch.
    pub(super) fn restored_private_state_bytes(&self) -> u64 {
        let mut bytes = self.private_state_bytes();
        let mut measured = ahash::HashSet::default();
        for entry in &self.entries {
            if measured.insert(Arc::as_ptr(&entry.row.arguments)) {
                bytes += entry.row.arguments.private_heap_bytes();
            }
        }
        bytes
    }

    /// The window as a copy of kind `copy`, which the snapshot task persists at `pace`.
    pub(super) fn to_snapshot(
        &self,
        copy: WindowCopy,
        pace: WindowSavePace,
    ) -> error_stack::Result<WindowProcessorStateSnapshot, WindowProcessorError> {
        let mut entries = Vec::with_capacity(self.entries.len());
        let mut private = self.private_state_bytes();
        let mut argument_batches: HashMap<*const WindowArgumentColumns, Arc<RuntimeRecordBatch>> =
            HashMap::default();
        for entry in &self.entries {
            let source = Arc::as_ptr(&entry.row.arguments);
            let argument_batch = if let Some(batch) = argument_batches.get(&source) {
                batch.clone()
            } else {
                private += entry.row.arguments.private_heap_bytes();
                let batch = Arc::new(entry.row.arguments.snapshot_batch()?);
                argument_batches.insert(source, batch.clone());
                batch
            };
            let arguments = RuntimeRow::new(
                argument_batch,
                entry.row.row,
                entry.record.metadata().clone(),
            )
            .change_context(WindowProcessorError::EncodeSnapshotEntry)?;
            entries.push(WindowEntrySnapshot {
                sequence: entry.row.sequence,
                timestamp: entry.row.timestamp,
                key: entry.key.clone(),
                record: entry.record.clone(),
                arguments,
            });
        }
        Ok(WindowProcessorStateSnapshot {
            live_private_bytes: private,
            charge: self.charge,
            retained: None,
            private: None,
            entries,
            next_sequence: self.next_sequence,
            incarnation: Some(self.incarnation),
            accumulators: self
                .accumulators
                .iter()
                .map(WindowAccumulator::to_snapshot)
                .collect(),
            copy,
            pace,
        })
    }

    /// Rebuild a branch's live window from a published snapshot, which stays shared with every
    /// other reader and is only read here.
    #[cfg(test)]
    pub(super) fn from_snapshot(
        plan: &WindowAccumulatorPlan,
        input_schema: &CompiledSchema,
        snapshot: &WindowProcessorStateSnapshot,
    ) -> error_stack::Result<Self, WindowProcessorError> {
        Self::restore(plan, input_schema, snapshot, None)
    }

    pub(super) fn restore(
        plan: &WindowAccumulatorPlan,
        input_schema: &CompiledSchema,
        snapshot: &WindowProcessorStateSnapshot,
        accounting: Option<(
            &nervix_execution::HeldLine,
            &crate::runtime_schema::HeldArrowPool,
        )>,
    ) -> error_stack::Result<Self, WindowProcessorError> {
        if snapshot.accumulators.len() != plan.demands().len() {
            return Err(Report::new(WindowProcessorError::SnapshotDemandCount {
                accumulators: snapshot.accumulators.len(),
                demands: plan.demands().len(),
            }));
        }
        let mut argument_batches: HashMap<*const RuntimeRecordBatch, Arc<WindowArgumentColumns>> =
            HashMap::default();
        let mut entries = VecDeque::with_capacity(snapshot.entries.len());
        let mut previous_sequence: Option<u64> = None;
        for entry in &snapshot.entries {
            if let Some(previous) = previous_sequence
                && previous.checked_add(1) != Some(entry.sequence)
            {
                return Err(Report::new(WindowProcessorError::SnapshotSequence {
                    previous,
                    found: entry.sequence,
                }));
            }
            previous_sequence = Some(entry.sequence);
            if entry.record.one_row_batch().schema() != input_schema.arrow_schema() {
                return Err(Report::new(WindowProcessorError::SnapshotInputSchema));
            }
            let source = Arc::as_ptr(entry.arguments.batch());
            let arguments = if let Some(arguments) = argument_batches.get(&source) {
                arguments.clone()
            } else {
                let mut arguments =
                    WindowArgumentColumns::from_snapshot_batch(plan, entry.arguments.batch())?;
                if let Some((line, pool)) = accounting {
                    arguments.account(line, None, pool);
                }
                let arguments = Arc::new(arguments);
                argument_batches.insert(source, arguments.clone());
                arguments
            };
            entries.push_back(WindowEntry {
                row: WindowRow {
                    sequence: entry.sequence,
                    timestamp: entry.timestamp,
                    arguments,
                    row: entry.arguments.row_index(),
                },
                key: entry.key.clone(),
                record: entry.record.clone(),
            });
        }
        if let Some(last) = previous_sequence
            && last >= snapshot.next_sequence
        {
            return Err(Report::new(WindowProcessorError::SnapshotSequence {
                previous: last,
                found: snapshot.next_sequence,
            }));
        }
        let mut accumulators = Vec::with_capacity(plan.demands().len());
        for (demand, (compiled, published)) in plan
            .demands()
            .iter()
            .zip(&snapshot.accumulators)
            .enumerate()
        {
            accumulators.push(WindowAccumulator::restore(
                compiled,
                demand,
                &entries,
                published,
                plan.sketch_layout,
            )?);
        }
        let state = Self {
            entries,
            next_sequence: snapshot.next_sequence,
            // A copy names no row's origin, so every restored row counts as accepted.
            last_accepted: previous_sequence,
            incarnation: snapshot.incarnation.verified(
                "the restore caller checked this snapshot against the branch incarnation",
            ),
            accumulators,
            charge: WindowChargeRule::limiting(plan),
            private: None,
            last_copy: match snapshot.copy {
                WindowCopy::Final => LastWindowCopy::Final,
                WindowCopy::Running { .. } => LastWindowCopy::Running,
            },
        };
        state.check_admission(plan, None, &[])?;
        Ok(state)
    }

    /// Charge retained Arrow allocations, row handles, key storage and every pane's reserved
    /// sketch capacity before changing any state. The branch limit in the model bounds the sum
    /// across live branches by `MAX BRANCHES * MAX STATE SIZE`.
    pub(super) fn check_admission(
        &self,
        plan: &WindowAccumulatorPlan,
        arguments: Option<&Arc<WindowArgumentColumns>>,
        incoming: &[WindowAdmission],
    ) -> error_stack::Result<(), WindowProcessorError> {
        let Some(limit) = plan.max_state_bytes else {
            return Ok(());
        };
        let mut charge = WindowStateCharge::new(WindowChargeRule::of(plan));
        for entry in &self.entries {
            charge.admit(&entry.key, &entry.record, &entry.row.arguments);
        }
        for admission in incoming {
            let arguments = arguments
                .verified("incoming admissions are evaluated together with their argument columns");
            charge.admit(&admission.message.key, &admission.message.record, arguments);
        }
        let required = charge.finish()?;
        if required > u128::from(limit.get()) {
            return Err(Report::new(WindowProcessorError::StateBudgetExceeded {
                required,
                limit: limit.get(),
            }));
        }
        Ok(())
    }

    /// What the results of the window now are made of: of something the branch accepted, as long as
    /// one such row rests here.
    pub(super) fn results_origin(&self) -> WorkOrigin {
        let first = self.entries.front().map(|entry| entry.row.sequence);
        match (first, self.last_accepted) {
            (Some(first), Some(last)) if last >= first => WorkOrigin::Accepted,
            _ => WorkOrigin::Generated,
        }
    }

    /// Admit `run`, consecutive rows of one evaluated batch in arrival order, into the window and
    /// every accumulator, and answer each row's acknowledgement: the window has taken the row into
    /// its state, which every planned operation carries, so its source never sends it again.
    ///
    /// The branch task that owns the window publishes it only between two of its steps, so a
    /// publication made after this call holds every row it acknowledged.
    pub(super) fn admit(
        &mut self,
        arguments: &Arc<WindowArgumentColumns>,
        run: Vec<WindowAdmission>,
    ) {
        let start = self.entries.len();
        let mut latest: Option<Timestamp> = None;
        let mut accepted = Vec::with_capacity(run.len());
        for admission in run {
            let RelayMessage { key, record, acks } = admission.message;
            if acks.origin() == WorkOrigin::Accepted {
                self.last_accepted = Some(self.next_sequence);
            }
            let timestamp = record_timestamp(&record);
            latest = match latest {
                Some(latest) => Some(latest.max(timestamp)),
                None => Some(timestamp),
            };
            self.entries.push_back(WindowEntry {
                row: WindowRow {
                    sequence: self.next_sequence,
                    timestamp,
                    arguments: arguments.clone(),
                    row: admission.row,
                },
                key,
                record,
            });
            accepted.push(acks);
            self.next_sequence = self
                .next_sequence
                .checked_add(1)
                .assured("a window cannot admit 2^64 rows in one branch");
        }
        let Some(admitted_at) = latest else {
            return;
        };
        let end = self.entries.len();
        for (demand, accumulator) in self.accumulators.iter_mut().enumerate() {
            accumulator.admit(demand, &self.entries, start..end, admitted_at);
        }
        self.record_private_bytes();
        for acks in accepted {
            acks.ack_success();
        }
    }

    /// How many of `pending`, admitted in order, fill the window: the rows up to and including the
    /// first one whose admission meets the width, or every pending row when none does.
    pub(super) fn admission_run_len(
        &self,
        pending: &VecDeque<WindowAdmission>,
        width_messages: Option<usize>,
        width_duration: Option<Duration>,
    ) -> usize {
        let mut window_start = self.entries.front().map(|entry| entry.row.timestamp);
        let mut rows = self.entries.len();
        for (index, admission) in pending.iter().enumerate() {
            let timestamp = message_timestamp(&admission.message);
            let start = *window_start.get_or_insert(timestamp);
            rows = rows
                .checked_add(1)
                .assured("pending rows are already held in memory");
            let messages_met = width_messages.is_some_and(|width| rows >= width);
            let duration_met =
                width_duration.is_some_and(|width| timestamp_elapsed(start, timestamp) >= width);
            if messages_met || duration_met {
                return index
                    .checked_add(1)
                    .assured("pending rows are already held in memory");
            }
        }
        pending.len()
    }

    pub(super) fn clear(&mut self, plan: &WindowAccumulatorPlan) {
        self.entries.clear();
        self.accumulators = plan.empty_accumulators();
        self.record_private_bytes();
    }

    pub(super) fn purge_timeouts(&mut self, now: Timestamp) -> bool {
        let mut changed = false;
        for accumulator in &mut self.accumulators {
            changed |= accumulator.purge_expired(now);
        }
        if changed {
            self.record_private_bytes();
        }
        changed
    }

    pub(super) fn next_timeout_deadline(&self) -> Option<Timestamp> {
        self.accumulators
            .iter()
            .filter_map(WindowAccumulator::next_deadline)
            .min()
    }

    /// Remove the `count` oldest rows from every accumulator and from the window, answering the
    /// removed entries oldest first. `removed_at` is the watermark the window stepped at.
    pub(super) fn retract_oldest(
        &mut self,
        count: usize,
        removed_at: Timestamp,
    ) -> Vec<WindowEntry> {
        let count = count.min(self.entries.len());
        for (demand, accumulator) in self.accumulators.iter_mut().enumerate() {
            accumulator.retract_oldest(demand, &self.entries, count, removed_at);
        }
        let retracted = self.entries.drain(..count).collect();
        self.record_private_bytes();
        retracted
    }
}

/// The aggregate arguments one input batch evaluated to, and why rows that cannot be admitted are
/// refused.
#[derive(Debug)]
pub(super) struct EvaluatedWindowArguments {
    pub(super) columns: Arc<WindowArgumentColumns>,
    /// One entry per row once any row is refused; empty while every row is admissible.
    refusals: Vec<Option<Report<WindowProcessorError>>>,
}

impl EvaluatedWindowArguments {
    fn refuse(&mut self, rows: usize, row: usize, refusal: Report<WindowProcessorError>) {
        if self.refusals.is_empty() {
            self.refusals.resize_with(rows, || None);
        }
        let slot = self
            .refusals
            .get_mut(row)
            .verified("refusals hold one slot for every row of the evaluated batch");
        if slot.is_none() {
            *slot = Some(refusal);
        }
    }

    /// Why the row at `row` cannot be admitted, if it cannot.
    pub(super) fn take_refusal(&mut self, row: usize) -> Option<Report<WindowProcessorError>> {
        self.refusals.get_mut(row)?.take()
    }
}

// Counted per thread so a test observes only the argument programs it ran itself, while the rest
// of the suite evaluates windows in parallel.
#[cfg(test)]
nervix_primitives::thread_local! {
    pub(super) static WINDOW_ARGUMENT_VM_EXECUTIONS: std::cell::Cell<usize> =
        const { std::cell::Cell::new(0) };
}

/// Evaluate every aggregate argument of the window's routes over `carrier` once, and find the rows
/// whose arguments cannot be admitted.
pub(super) async fn evaluate_window_arguments(
    executor: &Executor,
    plan: &WindowAccumulatorPlan,
    programs: &[CompiledWindowAggregateProgram],
    carrier: &RuntimeRecordBatch,
    execution_now: Timestamp,
) -> error_stack::Result<EvaluatedWindowArguments, WindowProcessorError> {
    let row_count = carrier.batch().num_rows();
    let mut arrays = Vec::with_capacity(plan.demands().len());
    let mut row_failures: Vec<Option<Report<WindowProcessorError>>> = Vec::new();
    for program in programs {
        nervix_primitives::task::consume_budget().await;
        let result = evaluate_route_arguments(executor, program, carrier, execution_now).await?;
        for demand in &program.route.demands {
            let columns = demand
                .arguments
                .try_convert(|column| route_argument_array(&result, column))?;
            arrays.push(columns);
        }
        if result.batch.errors().is_error_free() {
            continue;
        }
        if row_failures.is_empty() {
            row_failures.resize_with(row_count, || None);
        }
        for (row, failure) in row_failures.iter_mut().enumerate() {
            if failure.is_some() {
                continue;
            }
            if let Some(error) = result.batch.errors().row(row).first() {
                *failure = Some(Report::new(WindowProcessorError::AggregateInputRow {
                    reason: error.reason.clone(),
                }));
            }
        }
    }
    let mut columns = WindowArgumentColumns::new(plan, arrays, row_count)?;
    columns.account(
        &super::state_memory::line(executor),
        Some(carrier),
        &crate::runtime_schema::HeldArrowPool::of(executor),
    );
    let mut evaluated = EvaluatedWindowArguments {
        columns: Arc::new(columns),
        refusals: Vec::new(),
    };
    for (row, failure) in row_failures.into_iter().enumerate() {
        if let Some(failure) = failure {
            evaluated.refuse(row_count, row, failure);
        }
    }
    for (row, function) in evaluated
        .columns
        .refused_functions(plan, row_count)
        .into_iter()
        .enumerate()
    {
        if let Some(function) = function {
            evaluated.refuse(
                row_count,
                row,
                Report::new(WindowProcessorError::NonFiniteArgument { function }),
            );
        }
    }
    Ok(evaluated)
}

/// The evaluated array of one argument column in a route's argument program result.
fn route_argument_array(
    result: &nervix_vm::ExecutionResult,
    column: &WindowArgumentColumn,
) -> error_stack::Result<ArrayRef, WindowProcessorError> {
    let index = result.batch.schema().index_of(&column.field).map_err(|_| {
        Report::new(WindowProcessorError::AggregateInputFieldMissing {
            field: column.field.clone(),
        })
    })?;
    Ok(result.batch.column(index).to_array_ref())
}

/// Whether `field` is a column the argument program writes, which enters its input uninitialized.
fn is_argument_output_field(field: &str) -> bool {
    match field.strip_prefix(WINDOW_ARGUMENT_NAMESPACE) {
        Some(rest) => rest.starts_with('.'),
        None => false,
    }
}

/// Run one route's argument program over every row of `carrier`.
#[cfg_attr(
    nervix_lint,
    nervix::dispatch(reason = "the admitted expression executor owns its generic effects")
)]
async fn evaluate_route_arguments(
    executor: &Executor,
    program: &CompiledWindowAggregateProgram,
    carrier: &RuntimeRecordBatch,
    execution_now: Timestamp,
) -> error_stack::Result<nervix_vm::ExecutionResult, WindowProcessorError> {
    let argument_program = &program.route.argument_program;
    let row_count = carrier.batch().num_rows();
    let keys = vec![None; row_count];
    let side_inputs = HashMap::new();
    let lookup_columns = HashMap::new();
    let uninitialized = VmUninitializedInput {
        fields: argument_program
            .input_schema
            .fields()
            .iter()
            .filter(|field| is_argument_output_field(field.name()))
            .map(|field| field.name().clone())
            .collect(),
    };
    let input = project_vm_input_batch(
        &argument_program.input_schema,
        &VmInputProjectionSources {
            carrier,
            namespace_batches: &[],
            strict_namespaces: &[],
            keys: &keys,
            side_inputs: &side_inputs,
            ingest_metadata: None,
            lookup_columns: &lookup_columns,
            uninitialized: Some(&uninitialized),
        },
        None,
    )
    .change_context(WindowProcessorError::ProjectAggregateInput)?;
    #[cfg(test)]
    WINDOW_ARGUMENT_VM_EXECUTIONS.with(|executions| executions.set(executions.get() + 1));
    let result = execute_program_with_selection_in_context(
        executor,
        argument_program,
        &input,
        &VmExecutionContext {
            now: execution_now,
            injector: None,
        },
    )
    .await
    .change_context(WindowProcessorError::AggregateInputExecution)?;
    if result.batch.row_count() != row_count {
        return Err(Report::new(WindowProcessorError::AggregateInputRowCount {
            rows: result.batch.row_count(),
            expected: row_count,
        }));
    }
    if result.selected_rows.len() != row_count || !result.selected_rows.iter().eq(0..row_count) {
        return Err(Report::new(
            WindowProcessorError::AggregateInputRowsDropped {
                expected: row_count,
            },
        ));
    }
    Ok(result)
}

pub(super) fn window_width_met(
    state: &WindowProcessorState,
    width_messages: Option<usize>,
    width_duration: Option<Duration>,
    now: Timestamp,
) -> bool {
    if state.entries.is_empty() {
        return false;
    }
    if let Some(width_messages) = width_messages
        && state.entries.len() >= width_messages
    {
        return true;
    }
    if let Some(width_duration) = width_duration
        && let Some(first) = state.entries.front()
        && timestamp_elapsed(first.row.timestamp, now) >= width_duration
    {
        return true;
    }
    false
}

pub(super) fn window_next_deadline(
    state: &WindowProcessorState,
    width_duration: Option<Duration>,
) -> Option<Timestamp> {
    let width_deadline = if let Some(width_duration) = width_duration
        && let Some(first) = state.entries.front()
    {
        Some(checked_add_duration_to_timestamp(
            first.row.timestamp,
            width_duration,
        ))
    } else {
        None
    };
    match (width_deadline, state.next_timeout_deadline()) {
        (Some(left), Some(right)) => Some(left.min(right)),
        (Some(deadline), None) | (None, Some(deadline)) => Some(deadline),
        (None, None) => None,
    }
}

pub(super) fn timestamp_elapsed(start: Timestamp, end: Timestamp) -> Duration {
    end.into_datetime()
        .signed_duration_since(start.into_datetime())
        .to_std()
        .unwrap_or(Duration::ZERO)
}

/// Step the window: first by `step_messages` rows, then past every row older than `step_duration`
/// after the new first row. The window confirmed every row as it took it in, so a stepped row
/// leaves the window's state and answers nothing.
pub(super) fn advance_window(
    state: &mut WindowProcessorState,
    step_messages: Option<usize>,
    step_duration: Option<Duration>,
    removed_at: Timestamp,
) {
    let by_messages = step_messages.unwrap_or(0);
    state.retract_oldest(by_messages, removed_at);
    let Some(step_duration) = step_duration else {
        return;
    };
    let Some(first) = state.entries.front() else {
        return;
    };
    let cutoff = checked_add_duration_to_timestamp(first.row.timestamp, step_duration);
    let by_duration = state
        .entries
        .iter()
        .take_while(|entry| entry.row.timestamp < cutoff)
        .count();
    state.retract_oldest(by_duration, removed_at);
}

/// The results of one emission's aggregate invocations, which the route's output programs read.
#[derive(Debug)]
pub(super) struct WindowAggregateResults {
    results: BTreeMap<WindowAggregateInvocation, ArrayRef>,
}

impl VmFunctionInjector for WindowAggregateResults {
    /// Answers an aggregate for the selected output rows. The results hold one value per output
    /// row of the emission, so a conditional arm that selects some rows reads those rows' values
    /// by their identity in the output batch.
    fn inject_with_context(
        &self,
        function: &FunctionName,
        _arguments: &[VmTypedArray],
        rows: &nervix_vm::RowSelection,
        _span: nervix_vm::program::Span,
        _now: Timestamp,
        _prior_error_rows: nervix_vm::RowErrorMask<'_>,
    ) -> error_stack::Result<nervix_vm::InjectedResult, nervix_vm::RuntimeError> {
        let FunctionName::WindowAggregate(invocation) = function else {
            return Err(Report::new(nervix_vm::RuntimeError::InvalidBatch {
                message: format!("function '{}' is not a window aggregate", function.as_str()),
            }));
        };
        let Some(result) = self.results.get(invocation) else {
            return Err(Report::new(nervix_vm::RuntimeError::InvalidBatch {
                message: format!(
                    "window aggregate {} of structure {} was not evaluated for this emission",
                    invocation.function.plexus_name(),
                    invocation.demand_id
                ),
            }));
        };
        if !rows.fits(result.len()) {
            return Err(Report::new(nervix_vm::RuntimeError::InvalidBatch {
                message: format!(
                    "window aggregate {} evaluated {} rows for output rows selected as {rows:?}",
                    invocation.function.plexus_name(),
                    result.len()
                ),
            }));
        }
        let output = match rows {
            nervix_vm::RowSelection::All(_) => result.clone(),
            nervix_vm::RowSelection::Selected(selected) => {
                let indices = UInt64Array::from_iter_values(
                    selected.iter().map(|row| -> u64 { (*row).arch_into() }),
                );
                take_arrow_array(result.as_ref(), &indices, None).verified(
                    "the fit check above keeps every selected row within the result, and take is \
                     defined for every array type an aggregate yields",
                )
            }
        };
        let output = VmTypedArray::try_from_array_ref(output)?;
        Ok(nervix_vm::InjectedResult::success(output))
    }
}

/// Build the one-row output batch of one route from the window's accumulators.
pub(super) async fn evaluate_window_aggregate(
    executor: &Executor,
    program: &CompiledWindowAggregateProgram,
    state: &WindowProcessorState,
    output_schema: &CompiledSchema,
    execution_now: Timestamp,
) -> error_stack::Result<RuntimeRecordBatch, WindowProcessorError> {
    let mut results = BTreeMap::new();
    let mut collects = false;
    for compiled in &program.route.invocations {
        let demand = program
            .demand_offset
            .checked_add(compiled.invocation.demand_id)
            .assured("both index into the accumulators this program already holds in memory");
        let accumulator = state
            .accumulators
            .get(demand)
            .verified("a route's demands follow the demands of every route written before it");
        let result = match compiled.invocation.function {
            WindowAggregateFunction::CollectArray | WindowAggregateFunction::CollectVec => {
                collects = true;
                window_accumulator::collection::CollectedSequence::evaluate(
                    executor,
                    demand,
                    &compiled.output_type,
                    &state.entries,
                )
                .await
                .change_context(WindowProcessorError::Collection {
                    function: compiled.invocation.function,
                })?
            }
            _ => accumulator.evaluate(
                demand,
                &compiled.invocation,
                &compiled.output_type,
                &state.entries,
            )?,
        };
        results.insert(compiled.invocation.clone(), result);
    }
    let injector: Arc<Box<dyn VmFunctionInjector>> =
        Arc::new(Box::new(WindowAggregateResults { results }));
    let schema = output_schema.arrow_schema();
    let mut columns = Vec::with_capacity(schema.fields().len());
    for (field, assignment) in schema.fields().iter().zip(&program.field_assignments) {
        let result = match assignment {
            Some(index) => {
                let assignment = program
                    .route
                    .assignments
                    .get(*index)
                    .verified("field assignments index the route's own assignments");
                evaluate_window_value(
                    executor,
                    &assignment.value,
                    &assignment.field,
                    field.data_type(),
                    injector.clone(),
                    execution_now,
                )
                .await
                .and_then(|column| {
                    if column.is_null(0) && !field.is_nullable() {
                        Err(Report::new(WindowProcessorError::AggregateExprNullOutput {
                            field: field.name().clone(),
                        }))
                    } else {
                        Ok(column)
                    }
                })
            }
            None if field.is_nullable() => Ok(new_null_array(field.data_type(), 1)),
            None => Err(Report::new(
                WindowProcessorError::UninitializedOutputField {
                    field: field.name().clone(),
                },
            )),
        };
        match result {
            Ok(column) => columns.push(column),
            Err(failure) => {
                return Err(window_output_with_partial(
                    failure,
                    capture_partial_window_columns(schema.fields(), columns),
                ));
            }
        }
    }
    let batch = RecordBatch::try_new(StdArc::clone(&schema), columns)
        .change_context(WindowProcessorError::BuildAggregateOutput)?;
    let batch = RuntimeRecordBatch::from_record_batch(schema, batch)
        .change_context(WindowProcessorError::BuildAggregateOutput)?;
    if collects {
        let bytes = batch.estimated_bytes();
        let limit = executor.limits().relay_decoded_bytes.as_u64();
        if bytes > limit {
            let failure = Report::new(WindowProcessorError::CollectionOutputLimit { bytes, limit });
            return Err(window_output_with_partial(
                failure,
                super::message_error::finalized_partial_output(&batch, 0),
            ));
        }
        // Qualify the complete emitted row before any route can publish it. The maintained IPC
        // writer owns the encoded limit; its typed error stays a window emission failure.
        let encoded = batch
            .encode_arrow_ipc_as(executor, nervix_execution::DataKind::Completion)
            .await
            .map_err(|error| {
                window_output_with_partial(
                    error.change_context(WindowProcessorError::CollectionOutput),
                    super::message_error::finalized_partial_output(&batch, 0),
                )
            })?;
        drop(encoded);
    }
    Ok(batch)
}

/// Evaluate one assigned value as a one-row array of `data_type`.
fn evaluate_window_value<'a>(
    executor: &'a Executor,
    value: &'a CompiledWindowExpr,
    target_field: &'a str,
    data_type: &'a ArrowDataType,
    injector: Arc<Box<dyn VmFunctionInjector>>,
    execution_now: Timestamp,
) -> BoxFuture<'a, error_stack::Result<ArrayRef, WindowProcessorError>> {
    Box::pin(async move {
        match value {
            CompiledWindowExpr::Scalar(program) => {
                let input = VmTypedBatch::try_new(
                    program.input_schema.clone(),
                    program
                        .input_schema
                        .fields()
                        .iter()
                        .map(|field| VmTypedArray::uninitialized(field.data_type().clone(), 1))
                        .collect(),
                )
                .change_context(WindowProcessorError::AggregateExprInput)?;
                let result = execute_program_with_selection_in_context(
                    executor,
                    program,
                    &input,
                    &VmExecutionContext {
                        now: execution_now,
                        injector: Some(injector),
                    },
                )
                .await
                .change_context(WindowProcessorError::AggregateExprExecution)?;
                let rows = result.batch.row_count();
                if rows != 1 {
                    return Err(Report::new(WindowProcessorError::AggregateExprRowCount {
                        field: target_field.to_string(),
                        rows,
                    }));
                }
                if let Some(error) = result.batch.errors().row(0).first() {
                    return Err(Report::new(WindowProcessorError::AggregateExprRow {
                        field: target_field.to_string(),
                        reason: error.reason.clone(),
                    }));
                }
                let column_index = result.batch.schema().index_of(target_field).map_err(|_| {
                    Report::new(WindowProcessorError::AggregateExprFieldMissing {
                        field: target_field.to_string(),
                    })
                })?;
                Ok(result.batch.column(column_index).to_array_ref())
            }
            CompiledWindowExpr::Array { items, fixed_size } => {
                let element = match data_type {
                    ArrowDataType::FixedSizeList(element, _) | ArrowDataType::List(element) => {
                        Some(element)
                    }
                    _ => None,
                };
                let element = element.verified(
                    "an array value compiles only against a fixed-size or variable list field",
                );
                let mut values = Vec::with_capacity(items.len());
                for item in items {
                    values.push(
                        evaluate_window_value(
                            executor,
                            item,
                            target_field,
                            element.data_type(),
                            injector.clone(),
                            execution_now,
                        )
                        .await?,
                    );
                }
                let value_refs = values
                    .iter()
                    .map(AsRef::as_ref)
                    .collect::<Vec<&dyn Array>>();
                let values = concat_arrow_arrays(&value_refs)
                    .change_context(WindowProcessorError::BuildAggregateOutput)?;
                let array: ArrayRef = if *fixed_size {
                    let length = i32::try_from(items.len())
                        .change_context(WindowProcessorError::BuildAggregateOutput)?;
                    StdArc::new(
                        arrow_array::FixedSizeListArray::try_new(
                            StdArc::clone(element),
                            length,
                            values,
                            None,
                        )
                        .change_context(WindowProcessorError::BuildAggregateOutput)?,
                    )
                } else {
                    StdArc::new(
                        ListArray::try_new(
                            StdArc::clone(element),
                            arrow_buffer::OffsetBuffer::from_lengths([items.len()]),
                            values,
                            None,
                        )
                        .change_context(WindowProcessorError::BuildAggregateOutput)?,
                    )
                };
                Ok(array)
            }
        }
    })
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;
