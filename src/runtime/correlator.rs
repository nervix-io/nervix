//! Branch-local correlator execution.
//!
//! Layer: data plane.
//! - **Owns.** Correlator program compilation, paired-input evaluation and output construction.
//! - **Depends on.** Validated correlator plans, Arrow batches and bound domain execution time.
//! - **Must not know.** Plexus parsing, placement decisions or connector transports.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use arrow_buffer::{BooleanBuffer, BooleanBufferBuilder};
use error_stack::{Report, ResultExt as _};

use super::*;

mod waiting;

/// Every way building a correlator's matched batch fails once its pairs are chosen.
#[derive(Debug, thiserror::Error)]
pub(super) enum CorrelatorError {
    #[error("cannot batch zero correlator matches")]
    NoMatches,
    #[error("correlator match cannot combine {left} with {right}")]
    MixedBranchKeys {
        left: BranchScope,
        right: BranchScope,
    },
    #[error("failed to batch correlator {side:?} rows")]
    SideRows { side: CorrelatorSide },
    #[error("correlator materialized input '{field}' has conflicting Arrow fields")]
    ConflictingMaterializedField { field: String },
    #[error("correlator output row {row} is outside {rows} metadata rows")]
    MetadataRowOutOfRange { row: usize, rows: usize },
    #[error("correlator output row {row} is outside {keys} branch keys")]
    BranchKeyRowOutOfRange { row: usize, keys: usize },
    #[error("failed to build correlator output row {row}")]
    OutputRow { row: usize },
    #[error(
        "correlator input has {left} left rows, {right} right rows, and {materialized} \
         materialized-state rows"
    )]
    InputRowCount {
        left: usize,
        right: usize,
        materialized: usize,
    },
    #[error("failed to build correlator materialized input column '{field}'")]
    MaterializedColumn { field: String },
    #[error("failed to build the correlator input batch")]
    InputBatch,
    #[error("received input from relay '{relay}', which is on neither of its sides")]
    UnexpectedRelay { relay: RelayName },
    #[error("the CORRELATE WHERE program is not prepared")]
    MissingMatchProgram,
    #[error("failed to build the batched {side} CORRELATE WHERE input")]
    MatchInput { side: CorrelatorSide },
    #[error("failed to project the CORRELATE WHERE input batch")]
    ProjectMatchInput,
    #[error("CORRELATE WHERE selected row {row} outside its {candidates} candidate pairs")]
    MatchRowOutOfRange { row: usize, candidates: usize },
    #[error("CORRELATE WHERE answered {answers} times for {candidates} candidate pairs")]
    MatchAnswerCount { answers: usize, candidates: usize },
    #[error("{programs} output programs do not match {routes} output routes")]
    OutputProgramCount { programs: usize, routes: usize },
    #[error("an output program is not prepared")]
    OutputProgramUnavailable,
    #[error("failed to build the matched Arrow batches")]
    MatchedBatch,
    #[error(
        "correlator output has {rows} Arrow rows, {keys} branch keys, {metadata} metadata rows, \
         {materialized} materialized-state rows, and {acks} ACK sets"
    )]
    OutputShape {
        rows: usize,
        keys: usize,
        metadata: usize,
        materialized: usize,
        acks: usize,
    },
    #[error("failed to build the output batch")]
    OutputBatch,
    #[error("failed to build the timeout batch for relay '{relay}'")]
    TimeoutBatch { relay: RelayName },
    #[error("failed to forward the timeout message to relay '{relay}'")]
    ForwardTimeout { relay: RelayName },
}

/// A correlation that failed as a whole, together with the acknowledgements of every message it
/// held. The correlator reports it under its node policy, which resolves them.
#[derive(Debug)]
pub(super) struct CorrelatorFailure {
    pub(super) error: Report<CorrelatorError>,
    pub(super) acks: Vec<AckSet>,
}

/// Why a record that arrived could not be compared with the records waiting on the other side.
#[derive(Debug)]
pub(super) enum CorrelatorComparisonCause {
    /// `CORRELATE WHERE` could not be computed for the arriving record, as a whole or against one
    /// of the waiting records: an `EVALUATION` error of that record, of the operation `correlate`.
    Evaluation(RaisedMessageError),
    /// The comparison's input could not be built or its answer read, which is Nervix breaking its
    /// own contract.
    Internal(Report<CorrelatorError>),
}

/// A record that arrived and whose comparison could not be computed. It fails alone and pairs with
/// no record, not even one its comparison matched: every record waiting on the other side stays
/// where it was, with its acknowledgement and its `MAX TIME`.
#[derive(Debug)]
pub(super) struct CorrelatorComparisonFailure {
    pub(super) incoming: CorrelatorPendingMessage,
    pub(super) cause: CorrelatorComparisonCause,
}

/// What became of a record that arrived on one side: the pair it makes with a waiting record, left
/// first, nothing while it waits for its partner, or its failure.
pub(super) type CorrelatorArrivalOutcome = Result<
    Option<(CorrelatorPendingMessage, CorrelatorPendingMessage)>,
    Box<CorrelatorComparisonFailure>,
>;

/// The correlator whose comparison failed and the branch it compared in, which its report names.
pub(super) struct CorrelatorComparisonContext<'a> {
    pub(super) branch: &'a BranchRuntime,
    pub(super) node_kind: ModelKind,
    pub(super) processor: &'a ModelName,
    pub(super) execution_now: Timestamp,
}

impl CorrelatorComparisonFailure {
    /// Reports the arriving record's failure and resolves its acknowledgement, and only its own.
    ///
    /// The failure comes before any route, so it belongs to no list of arms: an `EVALUATION` error
    /// is counted, reported and not acknowledged, with the record and the materialized state it
    /// arrived with, and an internal failure goes to the node's report of its internal errors.
    pub(super) async fn report(self, context: CorrelatorComparisonContext<'_>) {
        let CorrelatorComparisonContext {
            branch,
            node_kind,
            processor,
            execution_now,
        } = context;
        let Self { incoming, cause } = self;
        match cause {
            CorrelatorComparisonCause::Evaluation(error) => {
                let materialized_state = incoming.materialized_state.values.clone();
                let planned = planned_message_error(
                    incoming.message,
                    error,
                    None,
                    materialized_state,
                    execution_now,
                );
                branch
                    .runtime
                    .handle_planned_message_errors(
                        branch.routing_snapshot.as_deref(),
                        &branch.domain,
                        NodeRef::new(node_kind, processor.clone()),
                        Some(ErrorArmsSite::Node),
                        vec![planned],
                    )
                    .await;
            }
            CorrelatorComparisonCause::Internal(error) => {
                branch.runtime.handle_internal_processor_error_for_acks(
                    &branch.domain,
                    node_kind,
                    processor,
                    std::iter::once(&incoming.message.acks),
                    &error,
                );
            }
        }
    }
}

pub(super) fn compile_correlator_where_program(
    processor: &ModelName,
    correlate_where: &nervix_models::Expression,
    left_relays: &[RelayName],
    left_schema: &CompiledSchema,
    right_relays: &[RelayName],
    right_schema: &CompiledSchema,
    options: VmCompileOptions,
) -> error_stack::Result<CompiledCorrelatorWhereProgram, ProcessorCompileError> {
    let parsed = lower_route_construction(
        &RouteConstruction {
            where_clause: Some(correlate_where.clone()),
            ..RouteConstruction::default()
        },
        SemanticScopePolicy::unavailable(),
    )
    .change_context_lazy(|| ProcessorCompileError::CorrelateWhereInvalid {
        processor: processor.clone(),
    })?;
    if left_relays.is_empty() || right_relays.is_empty() {
        return Err(Report::new(ProcessorCompileError::CorrelatorSides {
            processor: processor.clone(),
        }));
    }
    // Both sides declare their sensitivity, as the registry's check of this program does, so a
    // conversion error shows a value only where its fields allow it, and the left record passes
    // through with its own sensitivity.
    let left_sensitivity = left_schema.vm_sensitivity();
    let bindings = vec![
        VmCompileBinding::writable("left", left_schema.arrow_schema())
            .with_sensitivity(left_sensitivity.clone()),
        VmCompileBinding::readonly("right", right_schema.arrow_schema())
            .with_sensitivity(right_schema.vm_sensitivity()),
    ];
    let program = compile_vm_program_with_options_for_bindings_with_sensitivity(
        &parsed,
        left_schema.arrow_schema(),
        left_sensitivity,
        bindings,
        options,
    )
    .change_context_lazy(|| ProcessorCompileError::CorrelateWhereCompile {
        processor: processor.clone(),
    })?;
    let mut fields = Vec::new();
    if let Some(filter) = &parsed.inner.filter {
        collect_expression_field_paths(filter, &mut fields);
    }
    Ok(CompiledCorrelatorWhereProgram {
        processor: processor.clone(),
        program: Arc::new(program),
        fields: SortedSet::from_unsorted(fields),
    })
}

impl CompiledCorrelatorWhereProgram {
    /// The `EVALUATION` error of a record whose comparison could not be computed for `failure`,
    /// naming the fields `CORRELATE WHERE` reads.
    fn comparison_error(
        &self,
        execution_now: Timestamp,
        failure: impl std::fmt::Display,
    ) -> RaisedMessageError {
        raised_message_error(
            execution_now,
            MessageErrorClass::EVALUATION,
            format!(
                "correlator '{}' CORRELATE WHERE {failure}",
                self.processor.as_str()
            ),
            MessageErrorOperation::Correlate,
            None,
            self.fields.iter().cloned(),
        )
    }
}

pub(super) struct CorrelatorOutputCompileContext<'a> {
    pub(super) processor: &'a ModelName,
    pub(super) left_schema: StdArc<arrow_schema::Schema>,
    pub(super) left_sensitivity: VmSchemaSensitivity,
    pub(super) right_schema: StdArc<arrow_schema::Schema>,
    pub(super) right_sensitivity: VmSchemaSensitivity,
    pub(super) output_relay: &'a RelayName,
    pub(super) output_schema: StdArc<arrow_schema::Schema>,
    pub(super) output_sensitivity: VmSchemaSensitivity,
    pub(super) construction: &'a RouteConstruction,
    pub(super) runtime: RuntimeVmCompileContext<'a>,
}

impl CorrelatorOutputCompileContext<'_> {
    pub(super) fn compile(
        self,
    ) -> error_stack::Result<CompiledCorrelatorOutputProgram, ProcessorCompileError> {
        let invalid_output = || ProcessorCompileError::CorrelatorOutputInvalid {
            processor: self.processor.clone(),
            relay: self.output_relay.clone(),
        };
        let parsed = nervix_vm::lower_declared_route_construction(
            self.construction,
            SemanticScopePolicy::write_only("output"),
            &self.output_schema,
        )
        .change_context_lazy(invalid_output)?;
        if !parsed.inner.invoke.is_empty() || parsed.inner.set.is_empty() {
            return Err(Report::new(ProcessorCompileError::CorrelatorOutputShape {
                processor: self.processor.clone(),
                relay: self.output_relay.clone(),
            }));
        }
        let error_sites = compiled_message_error_sites(
            &parsed,
            &vec![MessageErrorOperation::Set; parsed.inner.set.len()],
            Some(MessageErrorOperation::RouteWhere),
        )
        .change_context_lazy(invalid_output)?;
        let original_parsed = parsed.clone();
        let mut bindings = vec![
            VmCompileBinding::readonly("left", self.left_schema.clone())
                .with_sensitivity(self.left_sensitivity),
            VmCompileBinding::readonly("right", self.right_schema.clone())
                .with_sensitivity(self.right_sensitivity),
            VmCompileBinding::writeonly("output", self.output_schema.clone())
                .with_sensitivity(self.output_sensitivity.clone()),
        ];
        if let Some(binding) = self.runtime.branch_binding() {
            bindings.push(binding);
        }
        let local_namespaces = HashSet::from_iter([
            "left".to_string(),
            "right".to_string(),
            "output".to_string(),
            BRANCH_NAMESPACE.to_string(),
        ]);
        let (materialized_bindings, materialized_interest) =
            referenced_materialized_stream_bindings(
                &original_parsed,
                &local_namespaces,
                self.runtime.available_materialized_streams,
                self.runtime.current_parametrization,
            )
            .change_context_lazy(invalid_output)?;
        bindings.extend(materialized_bindings);
        let (parsed, pending_lookup_calls) =
            rewrite_lookup_hash_map_program(&parsed, self.runtime.available_lookups)
                .change_context_lazy(invalid_output)?;
        let (lookup_hash_maps, lookup_binding) = compile_lookup_hash_map_calls(
            pending_lookup_calls,
            "output",
            &bindings,
            self.runtime.udfs,
            self.runtime.settings,
        )
        .change_context_lazy(invalid_output)?;
        if let Some(lookup_binding) = lookup_binding {
            bindings.push(lookup_binding);
        }
        let compiled = compile_vm_program_with_options_for_bindings_with_sensitivity(
            &parsed,
            self.output_schema.clone(),
            self.output_sensitivity.clone(),
            bindings,
            self.runtime.compile_options(VmCompileOptions {
                output_mode: VmOutputMode::ExplicitOnly,
                ..VmCompileOptions::default()
            }),
        )
        .change_context_lazy(|| ProcessorCompileError::CorrelatorOutputCompile {
            processor: self.processor.clone(),
            relay: self.output_relay.clone(),
        })?;
        Ok(CompiledCorrelatorOutputProgram {
            program: CompiledProgramWithMaterializedInterest {
                compiled: Arc::new(compiled),
                materialized_interest,
                output_namespace_input: OutputNamespaceInput::Uninitialized,
                lookup_hash_maps,
                error_sites,
            },
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
pub(super) enum CorrelatorSide {
    #[strum(serialize = "LEFT")]
    Left,
    #[strum(serialize = "RIGHT")]
    Right,
}

impl CorrelatorSide {
    /// The side whose records a record arriving on this one is compared with.
    pub(super) fn opposite(self) -> Self {
        match self {
            Self::Left => Self::Right,
            Self::Right => Self::Left,
        }
    }
}

// Counted per thread so a test observes only the programs it ran itself, while the rest of the
// suite correlates in parallel.
#[cfg(test)]
nervix_primitives::thread_local! {
    pub(super) static CORRELATOR_WHERE_VM_EXECUTIONS: std::cell::Cell<usize> =
        const { std::cell::Cell::new(0) };
    pub(super) static CORRELATOR_OUTPUT_VM_EXECUTIONS: std::cell::Cell<usize> =
        const { std::cell::Cell::new(0) };
}

#[derive(Debug, Clone)]
pub(super) struct CorrelatorMaterializedState {
    pub(super) left: Arc<CorrelatorSideInputs>,
    pub(super) right: Arc<CorrelatorSideInputs>,
}

impl CorrelatorMaterializedState {
    pub(super) fn value(&self, name: &str) -> Option<&RuntimeValue> {
        self.right
            .values
            .get(name)
            .or_else(|| self.left.values.get(name))
    }

    pub(super) fn snapshot(&self) -> HashMap<String, RuntimeValue> {
        if Arc::ptr_eq(&self.left, &self.right) {
            return self.right.values.clone();
        }
        let mut snapshot = self.left.values.clone();
        snapshot.extend(
            self.right
                .values
                .iter()
                .map(|(name, value)| (name.clone(), value.clone())),
        );
        snapshot
    }
}

pub(super) struct CorrelatorMatchedBatch {
    pub(super) carrier: Arc<RuntimeRecordBatch>,
    pub(super) keys: Vec<Option<BranchKey>>,
    pub(super) metadata: Vec<RuntimeRecordMetadata>,
    pub(super) materialized_state: Vec<CorrelatorMaterializedState>,
}

impl CorrelatorMatchedBatch {
    pub(super) fn from_correlations(
        correlations: &[(CorrelatorPendingMessage, CorrelatorPendingMessage)],
        programs: &[&CompiledCorrelatorOutputProgram],
    ) -> error_stack::Result<Self, CorrelatorError> {
        if correlations.is_empty() {
            return Err(Report::new(CorrelatorError::NoMatches));
        }
        if let Some((left, right)) = correlations
            .iter()
            .find(|(left, right)| left.message.key != right.message.key)
        {
            return Err(Report::new(CorrelatorError::MixedBranchKeys {
                left: BranchScope::from(&left.message.key),
                right: BranchScope::from(&right.message.key),
            }));
        }
        let left_rows = correlations
            .iter()
            .map(|(left, _)| &left.message.record)
            .collect::<Vec<_>>();
        let right_rows = correlations
            .iter()
            .map(|(_, right)| &right.message.record)
            .collect::<Vec<_>>();
        let left =
            RuntimeRecordBatch::from_rows(left_rows[0].batch().schema(), left_rows.iter().copied())
                .change_context(CorrelatorError::SideRows {
                    side: CorrelatorSide::Left,
                })?;
        let right = RuntimeRecordBatch::from_rows(
            right_rows[0].batch().schema(),
            right_rows.iter().copied(),
        )
        .change_context(CorrelatorError::SideRows {
            side: CorrelatorSide::Right,
        })?;
        let materialized_state = correlations
            .iter()
            .map(|(left, right)| CorrelatorMaterializedState {
                left: left.materialized_state.clone(),
                right: right.materialized_state.clone(),
            })
            .collect::<Vec<_>>();
        let materialized_fields = Self::materialized_fields(programs)?;
        let carrier = Arc::new(correlator_input_batch(
            &left,
            &right,
            &materialized_fields,
            &materialized_state,
        )?);
        Ok(Self {
            carrier,
            keys: correlations
                .iter()
                .map(|(left, _)| left.message.key.clone())
                .collect(),
            metadata: correlations
                .iter()
                .map(|(left, right)| {
                    correlator_output_metadata(
                        left.message.record.metadata(),
                        right.message.record.metadata(),
                    )
                })
                .collect(),
            materialized_state,
        })
    }

    pub(super) fn materialized_fields(
        programs: &[&CompiledCorrelatorOutputProgram],
    ) -> error_stack::Result<Vec<StdArc<arrow_schema::Field>>, CorrelatorError> {
        let mut fields = BTreeMap::<String, StdArc<arrow_schema::Field>>::new();
        for program in programs {
            let schemas = std::iter::once(&program.program.compiled.input_schema).chain(
                program
                    .program
                    .lookup_hash_maps
                    .iter()
                    .map(|call| &call.key_program.input_schema),
            );
            for schema in schemas {
                for field in schema
                    .fields()
                    .iter()
                    .filter(|field| field.name().starts_with("relay_state."))
                {
                    if let Some(existing) = fields.get(field.name())
                        && existing.as_ref() != field.as_ref()
                    {
                        return Err(Report::new(CorrelatorError::ConflictingMaterializedField {
                            field: field.name().clone(),
                        }));
                    }
                    fields.insert(field.name().clone(), field.clone());
                }
            }
        }
        Ok(fields.into_values().collect())
    }

    pub(super) fn row_count(&self) -> usize {
        self.carrier.batch().num_rows()
    }

    pub(super) fn source_message(
        &self,
        row: usize,
        acks: AckSet,
    ) -> error_stack::Result<RelayMessage, CorrelatorError> {
        let metadata = self.metadata.get(row).cloned().ok_or_else(|| {
            Report::new(CorrelatorError::MetadataRowOutOfRange {
                row,
                rows: self.metadata.len(),
            })
        })?;
        let key = self.keys.get(row).cloned().ok_or_else(|| {
            Report::new(CorrelatorError::BranchKeyRowOutOfRange {
                row,
                keys: self.keys.len(),
            })
        })?;
        let record = RuntimeRow::new(self.carrier.clone(), row, metadata)
            .change_context(CorrelatorError::OutputRow { row })?;
        Ok(RelayMessage { key, record, acks })
    }
}

/// The records one correlator branch holds waiting for their partners, each side in the order its
/// records arrived, and what an inspection reads of them.
///
/// Every record that starts or stops waiting does so through this state, which keeps each side's
/// journal in step with it, so an inspection copies what the branch held at the end of any event in
/// constant time. A comparison takes the side it compares against out of the state while it runs
/// and gives back what still waits: those records never stop waiting, so the journal does not see
/// them leave.
#[derive(Debug, Default)]
pub(super) struct CorrelatorBranchState {
    pending_left: Vec<CorrelatorPendingMessage>,
    pending_right: Vec<CorrelatorPendingMessage>,
    held_left: HeldRowsJournal<HeldCorrelatorRecord>,
    held_right: HeldRowsJournal<HeldCorrelatorRecord>,
    line: Option<nervix_execution::HeldLine>,
    waiting_inputs: HashMap<usize, usize>,
    waiting_input_bytes: u64,
    /// How many of the waiting records still owe their source an answer. A record that a `DETACHED`
    /// input brought owes none.
    unanswered: usize,
}

/// The materialized values a batch of records observed together at arrival.
#[derive(Debug, Default)]
pub(super) struct CorrelatorSideInputs {
    values: HashMap<String, RuntimeValue>,
    memory: Option<nervix_execution::HeldBytes>,
}

/// One record of a correlator branch, from its arrival until it pairs, times out or is released.
#[derive(Debug)]
pub(super) struct CorrelatorPendingMessage {
    pub(super) received_at: Timestamp,
    pub(super) message: RelayMessage,
    pub(super) materialized_state: Arc<CorrelatorSideInputs>,
    /// Where its side's journal lists the record while it waits, and `None` before it waits.
    held: Option<HeldEntry>,
}

pub(super) fn take_correlator_opposite_pending(
    state: &mut CorrelatorBranchState,
    incoming_side: CorrelatorSide,
) -> Vec<CorrelatorPendingMessage> {
    match incoming_side {
        CorrelatorSide::Left => std::mem::take(&mut state.pending_right),
        CorrelatorSide::Right => std::mem::take(&mut state.pending_left),
    }
}

pub(super) fn restore_correlator_opposite_pending(
    state: &mut CorrelatorBranchState,
    incoming_side: CorrelatorSide,
    mut pending: Vec<CorrelatorPendingMessage>,
) {
    match incoming_side {
        CorrelatorSide::Left => {
            pending.extend(std::mem::take(&mut state.pending_right));
            state.pending_right = pending;
        }
        CorrelatorSide::Right => {
            pending.extend(std::mem::take(&mut state.pending_left));
            state.pending_left = pending;
        }
    }
}

pub(super) fn store_correlator_unmatched_incoming(
    state: &mut CorrelatorBranchState,
    incoming_side: CorrelatorSide,
    incoming: CorrelatorPendingMessage,
    opposite_pending: Vec<CorrelatorPendingMessage>,
) {
    restore_correlator_opposite_pending(state, incoming_side, opposite_pending);
    state.wait_on(incoming_side, incoming);
}

impl CorrelatorBranchState {
    /// Settles what becomes of `incoming`, which arrived on `incoming_side`, once its comparison
    /// with `candidates` is known: every record that waited on the other side, taken out of this
    /// state in the order it waited, one answer each.
    ///
    /// A comparison that matched some candidates pairs `incoming` with the earliest or the latest
    /// of them, as `match_policy` says, and acknowledges every other match, which nothing else will
    /// pair. One that matched none leaves `incoming` waiting for its partner. One that could not be
    /// computed fails `incoming` alone: every candidate goes back where it waited, and none pairs,
    /// not even one the comparison matched.
    pub(super) fn settle_comparison(
        &mut self,
        incoming_side: CorrelatorSide,
        match_policy: CorrelatorMatchPolicy,
        incoming: CorrelatorPendingMessage,
        candidates: Vec<CorrelatorPendingMessage>,
        comparison: Result<BooleanBuffer, CorrelatorComparisonCause>,
    ) -> CorrelatorArrivalOutcome {
        let matched = match comparison {
            Ok(matched) if matched.len() == candidates.len() => matched,
            Ok(matched) => {
                let cause = CorrelatorComparisonCause::Internal(Report::new(
                    CorrelatorError::MatchAnswerCount {
                        answers: matched.len(),
                        candidates: candidates.len(),
                    },
                ));
                restore_correlator_opposite_pending(self, incoming_side, candidates);
                return Err(Box::new(CorrelatorComparisonFailure { incoming, cause }));
            }
            Err(cause) => {
                restore_correlator_opposite_pending(self, incoming_side, candidates);
                return Err(Box::new(CorrelatorComparisonFailure { incoming, cause }));
            }
        };

        // Every candidate but the few that match stays waiting, so the list they go back in is
        // taken once at its full size.
        let mut matching = Vec::new();
        let mut remaining = Vec::with_capacity(candidates.len());
        for (pending, matched) in candidates.into_iter().zip(matched.iter()) {
            if matched {
                matching.push(pending);
            } else {
                remaining.push(pending);
            }
        }

        if matching.is_empty() {
            store_correlator_unmatched_incoming(self, incoming_side, incoming, remaining);
            return Ok(None);
        }

        let selected_index = match match_policy {
            CorrelatorMatchPolicy::Earliest => 0,
            CorrelatorMatchPolicy::Latest => matching.len() - 1,
        };
        let selected = matching.remove(selected_index);
        let opposite = incoming_side.opposite();
        self.stop_waiting(opposite, &selected);
        for duplicate in matching {
            self.stop_waiting(opposite, &duplicate);
            duplicate.message.acks.ack_success();
        }
        restore_correlator_opposite_pending(self, incoming_side, remaining);

        Ok(Some(match incoming_side {
            CorrelatorSide::Left => (incoming, selected),
            CorrelatorSide::Right => (selected, incoming),
        }))
    }
}

pub(super) async fn correlate_incoming_message(
    run: ProgramRun<'_>,
    program: &CompiledCorrelatorWhereProgram,
    incoming_side: CorrelatorSide,
    match_policy: CorrelatorMatchPolicy,
    state: &mut CorrelatorBranchState,
    incoming: CorrelatorPendingMessage,
) -> CorrelatorArrivalOutcome {
    let candidates = take_correlator_opposite_pending(state, incoming_side);
    let comparison = if candidates.is_empty() {
        // Nothing waits on the other side, so nothing is compared and the record waits.
        Ok(BooleanBuffer::new_unset(0))
    } else {
        run.ack_timing
            .keep_alive_while_pending(
                &*state,
                evaluate_correlator_where_matches(
                    run,
                    program,
                    incoming_side,
                    &incoming,
                    &candidates,
                ),
            )
            .await
    };
    state.settle_comparison(
        incoming_side,
        match_policy,
        incoming,
        candidates,
        comparison,
    )
}

#[cfg_attr(
    nervix_lint,
    nervix::dispatch(
        reason = "the VM selected-row iterator is the bounded row selection for this admitted \
                  batch"
    )
)]
pub(super) async fn evaluate_correlator_where_matches(
    run: ProgramRun<'_>,
    program: &CompiledCorrelatorWhereProgram,
    incoming_side: CorrelatorSide,
    incoming: &CorrelatorPendingMessage,
    candidates: &[CorrelatorPendingMessage],
) -> Result<BooleanBuffer, CorrelatorComparisonCause> {
    let ProgramRun {
        executor,
        now: execution_now,
        ack_timing,
    } = run;
    let incoming_rows =
        std::iter::repeat_n(&incoming.message.record, candidates.len()).collect::<Vec<_>>();
    let candidate_rows = candidates
        .iter()
        .map(|candidate| &candidate.message.record)
        .collect::<Vec<_>>();
    let (left_rows, right_rows) = match incoming_side {
        CorrelatorSide::Left => (&incoming_rows, &candidate_rows),
        CorrelatorSide::Right => (&candidate_rows, &incoming_rows),
    };
    let Some(first_left) = left_rows.first() else {
        return Ok(BooleanBuffer::new_unset(0));
    };
    let left =
        RuntimeRecordBatch::from_rows(first_left.batch().schema(), left_rows.iter().copied())
            .change_context(CorrelatorError::MatchInput {
                side: CorrelatorSide::Left,
            })
            .map_err(CorrelatorComparisonCause::Internal)?;
    let Some(first_right) = right_rows.first() else {
        return Ok(BooleanBuffer::new_unset(0));
    };
    let right =
        RuntimeRecordBatch::from_rows(first_right.batch().schema(), right_rows.iter().copied())
            .change_context(CorrelatorError::MatchInput {
                side: CorrelatorSide::Right,
            })
            .map_err(CorrelatorComparisonCause::Internal)?;
    let keys = match incoming_side {
        CorrelatorSide::Left => vec![incoming.message.key.clone(); candidates.len()],
        CorrelatorSide::Right => candidates
            .iter()
            .map(|candidate| candidate.message.key.clone())
            .collect(),
    };
    let side_inputs = HashMap::default();
    let lookup_columns = HashMap::default();
    let input = project_vm_input_batch(
        &program.program.input_schema,
        &VmInputProjectionSources {
            carrier: &left,
            namespace_batches: &[("left", &left), ("right", &right)],
            strict_namespaces: &["left", "right"],
            keys: &keys,
            side_inputs: &side_inputs,
            ingest_metadata: None,
            lookup_columns: &lookup_columns,
            uninitialized: None,
        },
        None,
    )
    .change_context(CorrelatorError::ProjectMatchInput)
    .map_err(CorrelatorComparisonCause::Internal)?;
    #[cfg(test)]
    CORRELATOR_WHERE_VM_EXECUTIONS.with(|executions| executions.set(executions.get() + 1));
    let executed = ack_timing
        .keep_alive_while_pending(
            &incoming.message.acks,
            ack_timing.keep_alive_while_pending(
                candidates,
                execute_program_with_selection_in_context(
                    executor,
                    &program.program,
                    &input,
                    &VmExecutionContext {
                        now: execution_now,
                        injector: None,
                    },
                ),
            ),
        )
        .await;
    let result = match executed {
        Ok(result) => result,
        Err(error) => {
            return Err(CorrelatorComparisonCause::Evaluation(
                program.comparison_error(
                    execution_now,
                    format_args!("could not be computed: {error:#}"),
                ),
            ));
        }
    };
    // The selection keeps every pair whose comparison failed beside those it holds true, each
    // with the error its row raised. A failed pair fails the arriving record, whatever the
    // waiting record of that pair holds, so the first one ends the comparison.
    let mut matching = BooleanBufferBuilder::new(candidates.len());
    matching.append_n(candidates.len(), false);
    for (output_row, row) in result.selected_rows.iter().enumerate() {
        if row >= candidates.len() {
            return Err(CorrelatorComparisonCause::Internal(Report::new(
                CorrelatorError::MatchRowOutOfRange {
                    row,
                    candidates: candidates.len(),
                },
            )));
        }
        if let Some(side_error) = result.batch.errors().row(output_row).first() {
            return Err(CorrelatorComparisonCause::Evaluation(
                program.comparison_error(
                    execution_now,
                    format_args!(
                        "side error {}: {} at {}",
                        side_error.code().as_str(),
                        side_error.reason,
                        side_error.span
                    ),
                ),
            ));
        }
        matching.set_bit(row, true);
    }
    Ok(matching.finish())
}

pub(super) fn correlator_input_batch(
    left: &RuntimeRecordBatch,
    right: &RuntimeRecordBatch,
    materialized_fields: &[StdArc<arrow_schema::Field>],
    materialized_state: &[CorrelatorMaterializedState],
) -> error_stack::Result<RuntimeRecordBatch, CorrelatorError> {
    let row_count = left.batch().num_rows();
    if right.batch().num_rows() != row_count || materialized_state.len() != row_count {
        return Err(Report::new(CorrelatorError::InputRowCount {
            left: row_count,
            right: right.batch().num_rows(),
            materialized: materialized_state.len(),
        }));
    }
    let mut fields = Vec::with_capacity(
        left.schema().fields().len() + right.schema().fields().len() + materialized_fields.len(),
    );
    let mut columns = Vec::with_capacity(fields.capacity());
    for (namespace, batch) in [("left", left), ("right", right)] {
        for (index, field) in batch.schema().fields().iter().enumerate() {
            fields.push(StdArc::new(arrow_schema::Field::new(
                format!("{namespace}.{}", field.name()),
                field.data_type().clone(),
                field.is_nullable(),
            )));
            columns.push(batch.batch().column(index).clone());
        }
    }
    for field in materialized_fields {
        let column = runtime_values_input_column(
            materialized_state
                .iter()
                .map(|state| state.value(field.name())),
            row_count,
            field,
        )
        .change_context_lazy(|| CorrelatorError::MaterializedColumn {
            field: field.name().clone(),
        })?;
        fields.push(field.clone());
        columns.push(column.to_array_ref());
    }
    let schema = StdArc::new(arrow_schema::Schema::new(fields));
    let batch = if columns.is_empty() {
        RecordBatch::try_new_with_options(
            schema.clone(),
            columns,
            &arrow_array::RecordBatchOptions::new().with_row_count(Some(row_count)),
        )
    } else {
        RecordBatch::try_new(schema.clone(), columns)
    }
    .change_context(CorrelatorError::InputBatch)?;
    RuntimeRecordBatch::from_record_batch(schema, batch).change_context(CorrelatorError::InputBatch)
}

pub(super) fn correlator_output_metadata(
    left: &RuntimeRecordMetadata,
    right: &RuntimeRecordMetadata,
) -> RuntimeRecordMetadata {
    RuntimeRecordMetadata::from_ingested_at_watermarks(
        left.ingested_at_low_watermark()
            .min(right.ingested_at_low_watermark()),
        left.ingested_at_high_watermark()
            .max(right.ingested_at_high_watermark()),
    )
}

pub(super) type CorrelatorOutputOutcome = Result<Option<RelayMessage>, Box<PlannedMessageError>>;

pub(super) fn correlator_output_batch_errors(
    processor: &ModelName,
    matched: &CorrelatorMatchedBatch,
    acks: Vec<AckSet>,
    execution_now: Timestamp,
    class: MessageErrorClass,
    reason: &str,
    operation: MessageErrorOperation,
) -> Vec<CorrelatorOutputOutcome> {
    acks.into_iter()
        .enumerate()
        .map(|(row, acks)| {
            let source = matched.source_message(row, acks).verified(
                "the correlator output batch is built row-aligned with the ACKs it was given",
            );
            Err(Box::new(planned_message_error(
                source,
                raised_message_error(
                    execution_now,
                    class,
                    format!("correlator '{}' {reason}", processor.as_str()),
                    operation,
                    None,
                    std::iter::empty(),
                ),
                None,
                matched.materialized_state[row].snapshot(),
                execution_now,
            )))
        })
        .collect()
}

#[cfg_attr(
    nervix_lint,
    nervix::dispatch(
        reason = "external Arrow row selection and the bounded executor own their generic effects"
    )
)]
pub(super) async fn evaluate_correlator_output_batch(
    run: ProgramRun<'_>,
    processor: &ModelName,
    program: &CompiledCorrelatorOutputProgram,
    matched: &CorrelatorMatchedBatch,
    acks: Vec<AckSet>,
) -> Result<Vec<CorrelatorOutputOutcome>, CorrelatorFailure> {
    let ProgramRun {
        executor,
        now: execution_now,
        ack_timing,
    } = run;
    let row_count = matched.row_count();
    if matched.keys.len() != row_count
        || matched.metadata.len() != row_count
        || matched.materialized_state.len() != row_count
        || acks.len() != row_count
    {
        let error = Report::new(CorrelatorError::OutputShape {
            rows: row_count,
            keys: matched.keys.len(),
            metadata: matched.metadata.len(),
            materialized: matched.materialized_state.len(),
            acks: acks.len(),
        });
        return Err(CorrelatorFailure { error, acks });
    }
    let side_inputs = HashMap::default();
    let lookup_columns = match ack_timing
        .keep_alive_while_pending(
            acks.as_slice(),
            compute_lookup_hash_map_columns(
                executor,
                &program.program,
                &FilterMapBatchInputs {
                    carrier: &matched.carrier,
                    namespace_batches: &[],
                    keys: &matched.keys,
                    side_inputs: &side_inputs,
                    ingest_metadata: None,
                },
                execution_now,
                None,
            ),
        )
        .await
    {
        Ok(columns) => columns,
        Err(error) => {
            return Ok(correlator_output_batch_errors(
                processor,
                matched,
                acks,
                execution_now,
                MessageErrorClass::EVALUATION,
                &format!("failed to prepare TO output lookup inputs: {error}"),
                MessageErrorOperation::Set,
            ));
        }
    };
    let uninitialized = VmUninitializedInput {
        fields: program
            .program
            .compiled
            .input_schema
            .fields()
            .iter()
            .filter(|field| field.name().starts_with("output."))
            .map(|field| field.name().clone())
            .collect(),
    };
    let input = match project_vm_input_batch(
        &program.program.compiled.input_schema,
        &VmInputProjectionSources {
            carrier: &matched.carrier,
            namespace_batches: &[],
            strict_namespaces: &["left", "right"],
            keys: &matched.keys,
            side_inputs: &side_inputs,
            ingest_metadata: None,
            lookup_columns: &lookup_columns,
            uninitialized: Some(&uninitialized),
        },
        None,
    ) {
        Ok(input) => input,
        Err(error) => {
            return Ok(correlator_output_batch_errors(
                processor,
                matched,
                acks,
                execution_now,
                MessageErrorClass::INTERNAL,
                &format!("failed to build TO output input batch: {error}"),
                MessageErrorOperation::Set,
            ));
        }
    };
    #[cfg(test)]
    CORRELATOR_OUTPUT_VM_EXECUTIONS.with(|executions| executions.set(executions.get() + 1));
    let result = match ack_timing
        .keep_alive_while_pending(
            acks.as_slice(),
            execute_program_with_selection_in_context(
                executor,
                &program.program.compiled,
                &input,
                &VmExecutionContext {
                    now: execution_now,
                    injector: None,
                },
            ),
        )
        .await
    {
        Ok(result) => result,
        Err(error) => {
            return Ok(correlator_output_batch_errors(
                processor,
                matched,
                acks,
                execution_now,
                MessageErrorClass::INTERNAL,
                &format!("failed to evaluate TO output: {error}"),
                MessageErrorOperation::Set,
            ));
        }
    };
    if result.selected_rows.len() != result.batch.row_count() {
        return Ok(correlator_output_batch_errors(
            processor,
            matched,
            acks,
            execution_now,
            MessageErrorClass::INTERNAL,
            &format!(
                "TO output produced {} rows for {} selected correlations",
                result.batch.row_count(),
                result.selected_rows.len()
            ),
            MessageErrorOperation::Finalize,
        ));
    }
    let mut seen = BooleanBufferBuilder::new(row_count);
    seen.append_n(row_count, false);
    for input_row in result.selected_rows.iter() {
        if input_row >= row_count {
            return Ok(correlator_output_batch_errors(
                processor,
                matched,
                acks,
                execution_now,
                MessageErrorClass::INTERNAL,
                &format!("TO output selected row {input_row} outside its {row_count} correlations"),
                MessageErrorOperation::Finalize,
            ));
        }
        if seen.get_bit(input_row) {
            return Ok(correlator_output_batch_errors(
                processor,
                matched,
                acks,
                execution_now,
                MessageErrorClass::INTERNAL,
                &format!("TO output selected correlation row {input_row} more than once"),
                MessageErrorOperation::Finalize,
            ));
        }
        seen.set_bit(input_row, true);
    }
    let mut pending_acks = acks.into_iter().map(Some).collect::<Vec<_>>();
    let mut outcomes = (0..row_count).map(|_| None).collect::<Vec<_>>();
    /// One correlation that produced output: the row of the VM output batch it landed on, the
    /// input row it correlates, and the message that carries that input row's ACKs.
    struct SuccessfulCorrelation {
        output_row: usize,
        input_row: usize,
        source: RelayMessage,
    }

    let invalid_outputs = InvalidOutputRows::new(&result.batch);
    let mut successful = Vec::<SuccessfulCorrelation>::new();
    for (output_row, input_row) in result.selected_rows.iter().enumerate() {
        let acks = pending_acks[input_row]
            .take()
            .verified("the selection lists each input row at most once, so its ACK is taken once");
        let source = matched.source_message(input_row, acks).verified(
            "the correlator output batch is built row-aligned with the ACKs it was given",
        );
        if let Some(side_error) = result.batch.errors().row(output_row).first() {
            outcomes[input_row] = Some(Err(Box::new(planned_message_error(
                source,
                program.program.structured_side_error(
                    execution_now,
                    format!(
                        "correlator '{}' TO output side error {}: {} at {}",
                        processor.as_str(),
                        side_error.code().as_str(),
                        side_error.reason,
                        side_error.span
                    ),
                    side_error.span,
                    MessageErrorOperation::Set,
                ),
                captured_partial_output(&result.batch, output_row),
                matched.materialized_state[input_row].snapshot(),
                execution_now,
            ))));
            continue;
        }
        let invalid_fields = invalid_outputs.fields(output_row);
        if !invalid_fields.is_empty() {
            outcomes[input_row] = Some(Err(Box::new(planned_message_error(
                source,
                raised_message_error(
                    execution_now,
                    MessageErrorClass::VALIDATION,
                    format!(
                        "correlator '{}' failed to finalize TO output row",
                        processor.as_str()
                    ),
                    MessageErrorOperation::Finalize,
                    None,
                    invalid_fields,
                ),
                captured_partial_output(&result.batch, output_row),
                matched.materialized_state[input_row].snapshot(),
                execution_now,
            ))));
            continue;
        }
        successful.push(SuccessfulCorrelation {
            output_row,
            input_row,
            source,
        });
    }
    for (input_row, acks) in pending_acks.into_iter().enumerate() {
        if let Some(acks) = acks {
            acks.ack_success();
            outcomes[input_row] = Some(Ok(None));
        }
    }

    if !successful.is_empty() {
        let output_rows = successful
            .iter()
            .map(|correlation| correlation.output_row)
            .collect::<Vec<_>>();
        match vm_typed_batch_selected_rows_to_runtime_batch(&result.batch, &output_rows) {
            Ok(output) => {
                let output = Arc::new(output);
                for (output_row, correlation) in successful.into_iter().enumerate() {
                    let input_row = correlation.input_row;
                    match RuntimeRow::new(
                        output.clone(),
                        output_row,
                        matched.metadata[input_row].clone(),
                    ) {
                        Ok(record) => {
                            let RelayMessage { key, acks, .. } = correlation.source;
                            outcomes[input_row] =
                                Some(Ok(Some(RelayMessage { key, record, acks })));
                        }
                        Err(error) => {
                            outcomes[input_row] = Some(Err(Box::new(planned_message_error(
                                correlation.source,
                                raised_message_error(
                                    execution_now,
                                    MessageErrorClass::INTERNAL,
                                    error.to_string(),
                                    MessageErrorOperation::Finalize,
                                    None,
                                    std::iter::empty(),
                                ),
                                None,
                                matched.materialized_state[input_row].snapshot(),
                                execution_now,
                            ))));
                        }
                    }
                }
            }
            Err(error) => {
                for correlation in successful {
                    let output_row = correlation.output_row;
                    let input_row = correlation.input_row;
                    outcomes[input_row] = Some(Err(Box::new(planned_message_error(
                        correlation.source,
                        raised_message_error(
                            execution_now,
                            MessageErrorClass::VALIDATION,
                            format!(
                                "correlator '{}' failed to finalize TO output row: {error}",
                                processor.as_str()
                            ),
                            MessageErrorOperation::Finalize,
                            None,
                            invalid_outputs.fields(output_row),
                        ),
                        captured_partial_output(&result.batch, output_row),
                        matched.materialized_state[input_row].snapshot(),
                        execution_now,
                    ))));
                }
            }
        }
    }

    Ok(outcomes
        .into_iter()
        .map(|outcome| outcome.verified("the loops above assign an outcome to every input row"))
        .collect())
}

pub(super) struct CorrelatorOutputContext<'a> {
    pub(super) branch: &'a mut BranchRuntime,
    pub(super) node_kind: ModelKind,
    pub(super) processor: &'a ModelName,
    pub(super) output_routes: &'a mut RelayProcessorOutputsNode,
}

pub(super) async fn enqueue_correlator_output(
    context: CorrelatorOutputContext<'_>,
    output_index: usize,
    messages: Vec<RelayMessage>,
    execution_now: Timestamp,
) {
    let CorrelatorOutputContext {
        branch,
        node_kind,
        processor,
        output_routes,
    } = context;
    if messages.is_empty() {
        return;
    }
    let Some(output) = output_routes.routes.get_mut(output_index) else {
        for message in messages {
            message.acks.no_ack(format!(
                "correlator '{}' has no output destination at index {}",
                processor.as_str(),
                output_index
            ));
        }
        return;
    };
    let output_relay = output.relay.clone();
    let output_schema = match branch.relay_schema(&output_relay) {
        Ok(schema) => schema,
        Err(error) => {
            for message in messages {
                branch
                    .runtime
                    .handle_message_error(
                        MessageErrorSourceContext {
                            routing: branch.routing_snapshot.as_deref(),
                            domain: &branch.domain,
                            node_kind,
                            node: processor,
                            execution_now,
                        },
                        message,
                        // Its output relay's schema is installed with the correlator, so a missing
                        // one is Nervix breaking its own contract.
                        MessageErrorFailure::new(
                            Some(ErrorArmsSite::Route(output_index)),
                            MessageErrorClass::INTERNAL,
                            error.to_string(),
                            MessageErrorOperation::Finalize,
                        ),
                    )
                    .await;
            }
            return;
        }
    };
    let batch = match build_stream_record_batch_preserving_acks(output_schema, messages) {
        Ok(batch) => batch,
        Err(failure) => {
            branch.runtime.handle_internal_processor_error_for_acks(
                &branch.domain,
                node_kind,
                processor,
                failure.preserved.iter(),
                &failure.error.change_context(CorrelatorError::OutputBatch),
            );
            return;
        }
    };
    let domain_clock = branch.domain_clock.clone();
    let snapshot = match domain_clock.snapshot() {
        Ok(snapshot) => snapshot,
        Err(error) => {
            branch.runtime.handle_internal_processor_error_for_acks(
                &branch.domain,
                node_kind,
                processor,
                batch.acks.iter(),
                &error.change_context(RouteOutputError::BufferClock),
            );
            return;
        }
    };
    let should_flush = match output.enqueue(batch, &domain_clock, &snapshot) {
        Ok(should_flush) => should_flush,
        Err(error) => {
            let pending = output.take_pending();
            let acks = pending
                .iter()
                .flat_map(|batch| batch.acks.iter().cloned())
                .collect::<Vec<_>>();
            branch.runtime.handle_internal_processor_error_for_acks(
                &branch.domain,
                node_kind,
                processor,
                acks.iter(),
                &error.change_context(RouteOutputError::StartFlushDeadline {
                    relay: output_relay.clone(),
                }),
            );
            return;
        }
    };
    if !should_flush {
        return;
    }
    let pending = output.take_pending();
    let pending_acks = pending
        .iter()
        .flat_map(|batch| batch.acks.iter().cloned())
        .collect::<Vec<_>>();
    let forwarded = match RelayRecordBatch::concat(pending) {
        Ok(batch) => batch,
        Err(error) => {
            branch.runtime.handle_internal_processor_error_for_acks(
                &branch.domain,
                node_kind,
                processor,
                pending_acks.iter(),
                &error.change_context(RouteOutputError::Concatenate {
                    relay: output_relay.clone(),
                }),
            );
            return;
        }
    };
    let dispatched = branch
        .dispatch_output(
            output,
            ModelKind::Correlator,
            &ModelName::from(&RelayName::from(processor)),
            &forwarded,
        )
        .await;
    match dispatched {
        Ok(()) => {
            for ack in &forwarded.acks {
                ack.ack_success();
            }
        }
        Err(rejected) => {
            branch.runtime.handle_internal_processor_error_for_acks(
                &branch.domain,
                node_kind,
                processor,
                forwarded.acks.iter(),
                &rejected.cause.change_context(RouteOutputError::Forward {
                    relay: output_relay.clone(),
                }),
            );
        }
    }
}

pub(super) struct CorrelatorTimeoutContext<'a> {
    pub(super) branch: &'a mut BranchRuntime,
    pub(super) node_kind: ModelKind,
    pub(super) processor: &'a ModelName,
    pub(super) execution_now: Timestamp,
}

pub(super) async fn handle_correlator_timeout_action(
    context: CorrelatorTimeoutContext<'_>,
    action: &CorrelationTimeoutAction,
    message: RelayMessage,
) {
    let CorrelatorTimeoutContext {
        branch,
        node_kind,
        processor,
        execution_now,
    } = context;
    match action {
        CorrelationTimeoutAction::Drop => {
            message.acks.ack_success();
        }
        CorrelationTimeoutAction::SendTo { relay } => {
            let output = RelayProcessorOutputNode {
                relay: relay.clone(),
                construction: RouteConstruction {
                    inherit: Some(nervix_models::Inheritance::All),
                    ..RouteConstruction::default()
                },
                flush_policy: None,
                pending: Vec::new(),
                flush_timer: BranchBufferTimer::default(),
                compiled_program: None,
                held: super::held_batches::HeldBatchLine::of(
                    branch.runtime.executor(),
                    nervix_models::HeldMemoryHolder::Buffers,
                )
                .buffer(),
            };
            let output_schema = match branch.relay_schema(relay) {
                Ok(schema) => schema,
                Err(error) => {
                    branch
                        .runtime
                        .handle_message_error(
                            MessageErrorSourceContext {
                                routing: branch.routing_snapshot.as_deref(),
                                domain: &branch.domain,
                                node_kind,
                                node: processor,
                                execution_now,
                            },
                            message,
                            MessageErrorFailure::new(
                                None,
                                MessageErrorClass::INTERNAL,
                                error.to_string(),
                                MessageErrorOperation::Publish,
                            ),
                        )
                        .await;
                    return;
                }
            };
            let batch =
                match build_stream_record_batch_preserving_acks(output_schema, vec![message]) {
                    Ok(batch) => batch,
                    Err(failure) => {
                        // The timed-out record fails explicitly, with its acknowledgement: its relay's
                        // schema is validated against its side's, so only Nervix breaking its own
                        // contract leaves the record unable to reach it.
                        branch.runtime.handle_internal_processor_error_for_acks(
                            &branch.domain,
                            node_kind,
                            processor,
                            failure.preserved.iter(),
                            &failure.error.change_context(CorrelatorError::TimeoutBatch {
                                relay: relay.clone(),
                            }),
                        );
                        return;
                    }
                };
            let dispatched = branch
                .dispatch_output(
                    &output,
                    ModelKind::Correlator,
                    &ModelName::from(&RelayName::from(processor)),
                    &batch,
                )
                .await;
            match dispatched {
                Ok(()) => {
                    for ack in batch.acks.iter() {
                        ack.ack_success();
                    }
                }
                Err(rejected) => {
                    branch.runtime.handle_internal_processor_error_for_acks(
                        &branch.domain,
                        node_kind,
                        processor,
                        batch.acks.iter(),
                        &rejected
                            .cause
                            .change_context(CorrelatorError::ForwardTimeout {
                                relay: relay.clone(),
                            }),
                    );
                }
            }
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use ahash::HashMap;
    use futures_util::FutureExt as _;
    use nervix_models::{CorrelationTimeoutAction, ParseAsType};
    use nervix_primitives::sync::{Arc, StdArc};

    use super::*;
    use crate::{
        runtime_ack::{AckCompletion, AckOutcome, AckProgress, AckSet},
        runtime_schema::{
            RuntimeRecordBatch, RuntimeRecordMetadata, RuntimeRow, RuntimeValue, test_runtime_row,
        },
    };
    #[test]
    fn correlator_runtime_rows_use_only_left_and_right_scopes() {
        let left = test_runtime_row([
            ("id".to_string(), RuntimeValue::U32(1)),
            (
                "relay_state.profiles.status".to_string(),
                RuntimeValue::String("active".to_string()),
            ),
        ]);
        let right = test_runtime_row([("id".to_string(), RuntimeValue::U32(2))]);
        let left = RuntimeRecordBatch::from_rows(left.batch().schema(), std::iter::once(&left))
            .expect("left batch should build");
        let right = RuntimeRecordBatch::from_rows(right.batch().schema(), std::iter::once(&right))
            .expect("right batch should build");
        let materialized_state = [CorrelatorMaterializedState {
            left: Arc::new(CorrelatorSideInputs::default()),
            right: Arc::new(CorrelatorSideInputs::default()),
        }];
        let combined = correlator_input_batch(&left, &right, &[], &materialized_state)
            .expect("correlator inputs should form one Arrow batch")
            .runtime_row(0, RuntimeRecordMetadata::test())
            .expect("correlator inputs should form one Arrow row");

        assert_eq!(row_value(&combined, "left.id"), Some(RuntimeValue::U32(1)));
        assert_eq!(row_value(&combined, "right.id"), Some(RuntimeValue::U32(2)));
        assert_eq!(
            row_value(&combined, "left.relay_state.profiles.status"),
            Some(RuntimeValue::String("active".to_string()))
        );
        assert_eq!(row_value(&combined, "relay_state.profiles.status"), None);
        assert_eq!(row_value(&combined, "id"), None);
    }

    #[nervix_primitives::test]
    async fn accepted_work_correlator_keeps_both_sides_while_waiting() {
        let left_schema = test_schema(&[("id", ParseAsType::U32), ("marker", ParseAsType::I64)]);
        let right_schema = test_schema(&[("id", ParseAsType::U32)]);
        let processor = named("join_profiles");
        let program = compile_correlator_where_program(
            &processor,
            &expression("left.id = right.id"),
            &[named("left_profiles")],
            &left_schema,
            &[named("right_profiles")],
            &right_schema,
            runtime_udf_compile_options(
                None,
                VmCompileOptions {
                    settings: offloaded_vm_settings(),
                    ..VmCompileOptions::default()
                },
            ),
        )
        .expect("correlator WHERE should compile");
        let now = Timestamp::now();
        let pending = |id, marker| CorrelatorPendingMessage {
            received_at: now,
            message: RelayMessage {
                key: None,
                record: test_runtime_row([
                    ("id".to_string(), RuntimeValue::U32(id)),
                    ("marker".to_string(), RuntimeValue::I64(marker)),
                ]),
                acks: AckSet::empty(),
            },
            materialized_state: Arc::new(CorrelatorSideInputs::default()),
            held: None,
        };
        let mut waiting = vec![pending(7, 1), pending(8, 2), pending(7, 3)];
        waiting.extend((0..1022).map(|_| pending(9, 99)));
        let mut state = CorrelatorBranchState::waiting_on(waiting, Vec::new());
        let incoming = CorrelatorPendingMessage {
            received_at: now,
            message: RelayMessage {
                key: None,
                record: test_runtime_row([("id".to_string(), RuntimeValue::U32(7))]),
                acks: AckSet::empty(),
            },
            materialized_state: Arc::new(CorrelatorSideInputs::default()),
            held: None,
        };
        CORRELATOR_WHERE_VM_EXECUTIONS.with(|executions| executions.set(0));

        let executor = single_worker_executor();
        let (matched_left, _matched_right) = accepted_work_after_cpu_room(
            &executor,
            nervix_execution::CpuSemaphore::DataPath,
            correlate_incoming_message(
                ProgramRun {
                    executor: &executor,
                    now,
                    ack_timing: &SharedRemoteAckTiming::default(),
                },
                &program,
                CorrelatorSide::Right,
                nervix_models::CorrelatorMatchPolicy::Latest,
                &mut state,
                incoming,
            ),
        )
        .await
        .expect("batched WHERE evaluation should succeed")
        .expect("matching candidates should produce a correlation");

        assert_eq!(
            CORRELATOR_WHERE_VM_EXECUTIONS.with(std::cell::Cell::get),
            1,
            "all candidate pairs must share one WHERE VM execution"
        );
        assert_eq!(
            row_value(&matched_left.message.record, "marker"),
            Some(RuntimeValue::I64(3))
        );
        assert_eq!(state.pending_left.len(), 1023);
        assert!(
            state
                .pending_left
                .iter()
                .skip(1)
                .all(|pending| row_value(&pending.message.record, "marker")
                    == Some(RuntimeValue::I64(99)))
        );
        assert_eq!(
            row_value(&state.pending_left[0].message.record, "marker"),
            Some(RuntimeValue::I64(2))
        );

        let incoming_left = pending(7, 4);
        let right_candidate = |id| CorrelatorPendingMessage {
            received_at: now,
            message: RelayMessage {
                key: None,
                record: test_runtime_row([("id".to_string(), RuntimeValue::U32(id))]),
                acks: AckSet::empty(),
            },
            materialized_state: Arc::new(CorrelatorSideInputs::default()),
            held: None,
        };
        let mut right_candidates = vec![right_candidate(7), right_candidate(8), right_candidate(7)];
        right_candidates.extend((0..1022).map(|_| right_candidate(9)));
        CORRELATOR_WHERE_VM_EXECUTIONS.with(|executions| executions.set(0));

        let matching = accepted_work_after_cpu_room(
            &executor,
            nervix_execution::CpuSemaphore::DataPath,
            evaluate_correlator_where_matches(
                ProgramRun {
                    executor: &executor,
                    now,
                    ack_timing: &SharedRemoteAckTiming::default(),
                },
                &program,
                CorrelatorSide::Left,
                &incoming_left,
                &right_candidates,
            ),
        )
        .await
        .expect("left-side arrival should evaluate its right-side candidates");

        assert_eq!(matching.len(), 1025);
        assert_eq!(
            matching.iter().take(3).collect::<Vec<_>>(),
            [true, false, true]
        );
        assert!(!matching.iter().skip(3).any(|matched| matched));
        assert_eq!(
            CORRELATOR_WHERE_VM_EXECUTIONS.with(std::cell::Cell::get),
            1,
            "a left-side arrival must also batch all candidate pairs"
        );
    }

    /// `correlate_where` compiled for a left side of `left` fields and a right side of `right`
    /// fields.
    fn where_program(
        correlate_where: &str,
        left: &[(&str, ParseAsType)],
        right: &[(&str, ParseAsType)],
    ) -> CompiledCorrelatorWhereProgram {
        compile_correlator_where_program(
            &named("join_payments"),
            &expression(correlate_where),
            &[named("orders")],
            &test_schema(left),
            &[named("payments")],
            &test_schema(right),
            runtime_udf_compile_options(
                None,
                VmCompileOptions {
                    settings: offloaded_vm_settings(),
                    ..VmCompileOptions::default()
                },
            ),
        )
        .expect("the CORRELATE WHERE should compile")
    }

    /// A record of `fields` that waits for its partner, with the completion its source observes.
    fn observed_pending(
        received_at: Timestamp,
        fields: Vec<(&str, RuntimeValue)>,
    ) -> (CorrelatorPendingMessage, AckCompletion) {
        let (acks, completion) = AckSet::root();
        let pending = CorrelatorPendingMessage {
            received_at,
            message: RelayMessage {
                key: None,
                record: test_runtime_row(
                    fields
                        .into_iter()
                        .map(|(field, value)| (field.to_string(), value)),
                ),
                acks,
            },
            materialized_state: Arc::new(CorrelatorSideInputs::default()),
            held: None,
        };
        (pending, completion)
    }

    /// Whether the record behind `completion` has been answered, read without waiting: a record
    /// that still waits for its partner only reports that it is alive.
    fn answered(completion: &mut AckCompletion) -> bool {
        loop {
            match completion.wait_for_progress().now_or_never() {
                None => return false,
                Some(AckProgress::Alive) => {}
                Some(AckProgress::Complete(_)) => return true,
            }
        }
    }

    /// The `marker` of every record waiting on the left, in the order they wait.
    fn waiting_left_markers(state: &CorrelatorBranchState) -> Vec<Option<RuntimeValue>> {
        state
            .pending_left
            .iter()
            .map(|pending| row_value(&pending.message.record, "marker"))
            .collect()
    }

    /// What became of an incoming record, in words an assertion compares.
    fn described(outcome: &CorrelatorArrivalOutcome) -> String {
        match outcome {
            Ok(Some((left, _right))) => format!(
                "matched the waiting record {:?}",
                row_value(&left.message.record, "marker")
            ),
            Ok(None) => "waits for its partner".to_string(),
            Err(_) => "failed".to_string(),
        }
    }

    /// The failure of an arrival whose comparison failed.
    fn failure_of(outcome: CorrelatorArrivalOutcome) -> CorrelatorComparisonFailure {
        match outcome {
            Err(failure) => *failure,
            Ok(_) => panic!("the arriving record's comparison failed"),
        }
    }

    /// The fields the arriving record's `EVALUATION` error of the operation `correlate` names.
    fn evaluation_fields(cause: &CorrelatorComparisonCause) -> Vec<String> {
        let CorrelatorComparisonCause::Evaluation(error) = cause else {
            panic!(
                "a comparison that cannot be computed is its record's EVALUATION error: {cause:?}"
            );
        };
        assert_eq!(
            (error.class, error.operation),
            (
                MessageErrorClass::EVALUATION,
                MessageErrorOperation::Correlate
            ),
            "a comparison that cannot be computed is its record's EVALUATION error of the \
             operation correlate"
        );
        error
            .fields
            .iter()
            .map(|field| field.as_str().to_string())
            .collect()
    }

    /// Whether a comparison reaches the executor's workers, as running a CORRELATE WHERE program
    /// does, or fails before it needs one.
    #[derive(Clone, Copy)]
    enum ComparisonWork {
        OnWorkers,
        BeforeWorkers,
    }

    /// Compares `payment` with three waiting orders through `program`, the earliest match first,
    /// and returns what became of it with the orders still waiting and their completions.
    async fn correlate_payment_with_three_orders(
        program: &CompiledCorrelatorWhereProgram,
        work: ComparisonWork,
        orders: [Vec<(&str, RuntimeValue)>; 3],
        payment: Vec<(&str, RuntimeValue)>,
    ) -> (
        CorrelatorArrivalOutcome,
        CorrelatorBranchState,
        Vec<AckCompletion>,
    ) {
        let now = Timestamp::now();
        let mut state = CorrelatorBranchState::default();
        let mut completions = Vec::new();
        for order in orders {
            let (pending, completion) = observed_pending(now, order);
            state.wait_on(CorrelatorSide::Left, pending);
            completions.push(completion);
        }
        let (incoming, incoming_completion) = observed_pending(now, payment);
        completions.push(incoming_completion);
        let executor = single_worker_executor();
        let ack_timing = SharedRemoteAckTiming::default();
        let correlation = correlate_incoming_message(
            ProgramRun {
                executor: &executor,
                now,
                ack_timing: &ack_timing,
            },
            program,
            CorrelatorSide::Right,
            nervix_models::CorrelatorMatchPolicy::Earliest,
            &mut state,
            incoming,
        );
        let outcome = match work {
            ComparisonWork::OnWorkers => {
                accepted_work_after_cpu_room(
                    &executor,
                    nervix_execution::CpuSemaphore::DataPath,
                    correlation,
                )
                .await
            }
            ComparisonWork::BeforeWorkers => correlation.await,
        };
        (outcome, state, completions)
    }

    #[nervix_primitives::test]
    async fn a_comparison_the_incoming_record_cannot_complete_fails_it_alone_and_keeps_every_waiting_record()
     {
        // A payment of divisor zero cannot be compared with any waiting order.
        let program = where_program(
            "left.id = right.id / right.divisor",
            &[("id", ParseAsType::I64), ("marker", ParseAsType::I64)],
            &[("id", ParseAsType::I64), ("divisor", ParseAsType::I64)],
        );
        let order = |id, marker| {
            vec![
                ("id", RuntimeValue::I64(id)),
                ("marker", RuntimeValue::I64(marker)),
            ]
        };
        let (outcome, state, mut completions) = correlate_payment_with_three_orders(
            &program,
            ComparisonWork::OnWorkers,
            [order(1, 1), order(2, 2), order(1, 3)],
            vec![
                ("id", RuntimeValue::I64(1)),
                ("divisor", RuntimeValue::I64(0)),
            ],
        )
        .await;

        assert_eq!(
            (described(&outcome), waiting_left_markers(&state)),
            (
                "failed".to_string(),
                vec![
                    Some(RuntimeValue::I64(1)),
                    Some(RuntimeValue::I64(2)),
                    Some(RuntimeValue::I64(3))
                ]
            ),
            "a comparison the incoming record cannot complete fails that record alone, and every \
             waiting record stays, in the order it waits"
        );
        for (order, completion) in completions.iter_mut().take(3).enumerate() {
            assert!(
                !answered(completion),
                "waiting order {order} is still waiting for its partner"
            );
        }
        let failure = failure_of(outcome);
        assert_eq!(
            (
                row_value(&failure.incoming.message.record, "divisor"),
                evaluation_fields(&failure.cause),
            ),
            (
                Some(RuntimeValue::I64(0)),
                vec![
                    "left.id".to_string(),
                    "right.divisor".to_string(),
                    "right.id".to_string()
                ],
            ),
            "the payment fails, naming the fields CORRELATE WHERE reads"
        );
        assert!(
            !answered(&mut completions[3]),
            "the payment's node reports its failure, which resolves it"
        );
    }

    #[nervix_primitives::test]
    async fn a_comparison_that_fails_against_one_waiting_record_fails_the_incoming_record_and_keeps_every_waiting_record()
     {
        // The second order's zero divisor cannot be compared with any payment; the first order
        // matches the payment and the third does not.
        let program = where_program(
            "left.id / left.divisor = right.id",
            &[
                ("id", ParseAsType::I64),
                ("divisor", ParseAsType::I64),
                ("marker", ParseAsType::I64),
            ],
            &[("id", ParseAsType::I64)],
        );
        let order = |id, divisor, marker| {
            vec![
                ("id", RuntimeValue::I64(id)),
                ("divisor", RuntimeValue::I64(divisor)),
                ("marker", RuntimeValue::I64(marker)),
            ]
        };
        let (outcome, state, mut completions) = correlate_payment_with_three_orders(
            &program,
            ComparisonWork::OnWorkers,
            [order(1, 1, 1), order(5, 0, 2), order(3, 1, 3)],
            vec![("id", RuntimeValue::I64(1))],
        )
        .await;

        assert_eq!(
            (described(&outcome), waiting_left_markers(&state)),
            (
                "failed".to_string(),
                vec![
                    Some(RuntimeValue::I64(1)),
                    Some(RuntimeValue::I64(2)),
                    Some(RuntimeValue::I64(3))
                ]
            ),
            "a comparison that fails against one waiting record fails the incoming record, which \
             emits no pair even with the record it matched, and every waiting record stays"
        );
        for (order, completion) in completions.iter_mut().take(3).enumerate() {
            assert!(
                !answered(completion),
                "waiting order {order} is still waiting for its partner"
            );
        }
        let failure = failure_of(outcome);
        assert_eq!(
            (
                row_value(&failure.incoming.message.record, "id"),
                evaluation_fields(&failure.cause),
            ),
            (
                Some(RuntimeValue::I64(1)),
                vec![
                    "left.divisor".to_string(),
                    "left.id".to_string(),
                    "right.id".to_string()
                ],
            ),
            "the payment fails for the order it cannot be compared with, naming the fields \
             CORRELATE WHERE reads"
        );
    }

    #[nervix_primitives::test]
    async fn a_comparison_whose_input_cannot_be_built_fails_the_incoming_record_and_keeps_every_waiting_record()
     {
        let program = where_program(
            "left.id = right.id",
            &[("id", ParseAsType::I64), ("marker", ParseAsType::I64)],
            &[("id", ParseAsType::I64)],
        );
        let order = |id, marker| {
            vec![
                ("id", RuntimeValue::I64(id)),
                ("marker", RuntimeValue::I64(marker)),
            ]
        };
        // The second order carries a field its side's schema lacks, so the orders cannot form the
        // one batch the comparison runs over.
        let mut stray = order(2, 2);
        stray.push(("note", RuntimeValue::String("stray".to_string())));
        let (outcome, state, mut completions) = correlate_payment_with_three_orders(
            &program,
            ComparisonWork::BeforeWorkers,
            [order(1, 1), stray, order(1, 3)],
            vec![("id", RuntimeValue::I64(1))],
        )
        .await;

        assert_eq!(
            (described(&outcome), waiting_left_markers(&state)),
            (
                "failed".to_string(),
                vec![
                    Some(RuntimeValue::I64(1)),
                    Some(RuntimeValue::I64(2)),
                    Some(RuntimeValue::I64(3))
                ]
            ),
            "a comparison whose input cannot be built fails the incoming record, and every \
             waiting record stays, in the order it waits"
        );
        for (order, completion) in completions.iter_mut().take(3).enumerate() {
            assert!(
                !answered(completion),
                "waiting order {order} is still waiting for its partner"
            );
        }
        let failure = failure_of(outcome);
        let CorrelatorComparisonCause::Internal(error) = &failure.cause else {
            panic!(
                "a comparison whose input cannot be built is Nervix's own failure: {:?}",
                failure.cause
            );
        };
        assert!(
            matches!(
                error.current_context(),
                CorrelatorError::MatchInput {
                    side: CorrelatorSide::Left
                }
            ),
            "the waiting orders cannot form the left side's input: {error:?}"
        );
    }

    /// A branch of the correlator `join_payments` in the domain `settle`, over `routing`.
    fn correlator_branch(runtime: &Runtime, routing: DomainRoutingSnapshot) -> BranchRuntime {
        let domain = domain("settle");
        let processor = named::<ModelName>("join_payments");
        let root_relay = named::<RelayName>("orders");
        let source = runtime
            .inner
            .metrics
            .resolve_node_batch_metrics(NodeBatchMetricsSpec {
                unit: Unit::SINGLE,
                domain: &domain,
                kind: ModelKind::Correlator,
                node: &processor,
                relay: &root_relay,
                physical_node_id: None,
                direction: "sent",
                branch: None,
            });
        BranchRuntime {
            key: None,
            remote_ack_timing: runtime.remote_ack_timing().clone(),
            runtime: runtime.clone(),
            domain: domain.clone(),
            routing: None,
            routing_snapshot: Some(StdArc::new(routing)),
            domain_clock: test_domain_clock(&domain),
            owner: NodeUnitRef::new(
                NodeRef::new(ModelKind::Correlator, processor.clone()),
                Unit::SINGLE,
            ),
            root_relay,
            relays: HashMap::default(),
            materialized_states: HashMap::default(),
            relay_state_epoch: None,
            processors: HashMap::default(),
            metrics: BranchRuntimeMetrics {
                source_dirty: BranchMetricsMark::default(),
                processor_dirty: HashMap::default(),
                source,
                source_input: None,
                processor_inputs: HashMap::default(),
                processor_outputs: HashMap::default(),
            },
        }
    }

    #[nervix_primitives::test]
    async fn a_failed_comparison_resolves_only_the_arriving_record_by_its_cause() {
        let runtime = Runtime::default();
        let branch = correlator_branch(&runtime, DomainRoutingSnapshot::default());
        let processor = named::<ModelName>("join_payments");
        let now = Timestamp::now();
        let program = where_program(
            "left.id = right.id / right.divisor",
            &[("id", ParseAsType::I64)],
            &[("id", ParseAsType::I64), ("divisor", ParseAsType::I64)],
        );
        let (evaluation, evaluation_completion) =
            observed_pending(now, vec![("id", RuntimeValue::I64(1))]);
        let (internal, internal_completion) =
            observed_pending(now, vec![("id", RuntimeValue::I64(2))]);
        let failures = [
            CorrelatorComparisonFailure {
                incoming: evaluation,
                cause: CorrelatorComparisonCause::Evaluation(
                    program.comparison_error(now, "side error division_by_zero"),
                ),
            },
            CorrelatorComparisonFailure {
                incoming: internal,
                cause: CorrelatorComparisonCause::Internal(Report::new(
                    CorrelatorError::ProjectMatchInput,
                )),
            },
        ];

        for failure in failures {
            failure
                .report(CorrelatorComparisonContext {
                    branch: &branch,
                    node_kind: ModelKind::Correlator,
                    processor: &processor,
                    execution_now: now,
                })
                .await;
        }

        let AckOutcome::NoAck(evaluation_reason) = evaluation_completion.wait().await else {
            panic!("a record whose comparison cannot be computed is never acknowledged");
        };
        let AckOutcome::NoAck(internal_reason) = internal_completion.wait().await else {
            panic!("a record whose comparison Nervix cannot run is never acknowledged");
        };
        assert_eq!(
            evaluation_reason,
            "correlator 'join_payments' CORRELATE WHERE side error division_by_zero",
            "the record is refused with its own EVALUATION error, which no arm handles"
        );
        assert!(
            internal_reason
                .starts_with("correlator 'join_payments' internal error in domain 'settle'"),
            "a comparison Nervix cannot run is the correlator's internal error: {internal_reason}"
        );
    }

    #[nervix_primitives::test]
    async fn a_timed_out_record_whose_timeout_batch_cannot_be_built_fails_with_an_internal_error() {
        let runtime = Runtime::default();
        let processor = named::<ModelName>("join_payments");
        let unpaid = named::<RelayName>("unpaid_orders");
        // The timeout relay's schema holds none of the record's fields, so the one-row batch that
        // would carry the timed-out record there cannot be built.
        let routing = DomainRoutingSnapshot {
            relay_schemas: HashMap::from_iter([(
                unpaid.clone(),
                test_schema(&[("amount", ParseAsType::I64)]),
            )]),
            ..DomainRoutingSnapshot::default()
        };
        let mut branch = correlator_branch(&runtime, routing);
        let (acks, completion) = AckSet::root();
        let timed_out = RelayMessage {
            key: None,
            record: test_runtime_row([("id".to_string(), RuntimeValue::U32(7))]),
            acks,
        };

        handle_correlator_timeout_action(
            CorrelatorTimeoutContext {
                branch: &mut branch,
                node_kind: ModelKind::Correlator,
                processor: &processor,
                execution_now: Timestamp::now(),
            },
            &CorrelationTimeoutAction::SendTo { relay: unpaid },
            timed_out,
        )
        .await;

        let AckOutcome::NoAck(reason) = completion.wait().await else {
            panic!("a timed-out record whose timeout batch cannot be built is never acknowledged");
        };
        assert!(
            reason.starts_with("correlator 'join_payments' internal error in domain 'settle'"),
            "the timed-out record fails with the correlator's internal error instead of being \
             dropped: {reason}"
        );
    }

    /// How the comparison of an arriving record with the records waiting on the other side turns
    /// out, in an arrival sequence.
    #[derive(Debug, Clone, Copy)]
    enum ScriptedComparison {
        /// Computed: the waiting record at each position matches when its bit is set, the eight
        /// bits repeating along the waiting records.
        Computed(u8),
        /// `CORRELATE WHERE` could not be computed for the arriving record.
        Evaluation,
        /// Nervix could not run the comparison.
        Internal,
    }

    impl ScriptedComparison {
        fn of(script: u8, matches: u8) -> Self {
            match script >> 5 {
                0 => Self::Evaluation,
                1 => Self::Internal,
                _ => Self::Computed(matches),
            }
        }

        fn matches(self, position: usize) -> bool {
            match self {
                Self::Computed(bits) => bits & (1 << (position % 8)) != 0,
                Self::Evaluation | Self::Internal => false,
            }
        }

        /// The comparison's answer for `candidates` waiting records, of which there is at least
        /// one: a correlator compares nothing while nothing waits.
        fn answer(
            self,
            candidates: usize,
            now: Timestamp,
        ) -> Result<BooleanBuffer, CorrelatorComparisonCause> {
            match self {
                Self::Computed(_) => Ok((0..candidates)
                    .map(|position| self.matches(position))
                    .collect()),
                Self::Evaluation => {
                    Err(CorrelatorComparisonCause::Evaluation(raised_message_error(
                        now,
                        MessageErrorClass::EVALUATION,
                        "scripted".to_string(),
                        MessageErrorOperation::Correlate,
                        None,
                        std::iter::empty(),
                    )))
                }
                Self::Internal => Err(CorrelatorComparisonCause::Internal(Report::new(
                    CorrelatorError::ProjectMatchInput,
                ))),
            }
        }
    }

    /// What the reference expects of one arrival.
    #[derive(Debug, PartialEq, Eq)]
    enum ExpectedArrival {
        /// A pair of the left and right records, and the other matches it acknowledges.
        Paired {
            left: u32,
            right: u32,
            acknowledged: Vec<u32>,
        },
        Waiting,
        Failed,
    }

    /// The reference of a correlator's waiting records: their identities on each side, in the
    /// order they wait.
    #[derive(Debug, Default)]
    struct WaitingReference {
        left: Vec<u32>,
        right: Vec<u32>,
    }

    impl WaitingReference {
        fn arrive(
            &mut self,
            side: CorrelatorSide,
            policy: CorrelatorMatchPolicy,
            record: u32,
            comparison: ScriptedComparison,
        ) -> ExpectedArrival {
            let (same, opposite) = match side {
                CorrelatorSide::Left => (&mut self.left, &mut self.right),
                CorrelatorSide::Right => (&mut self.right, &mut self.left),
            };
            if opposite.is_empty() {
                same.push(record);
                return ExpectedArrival::Waiting;
            }
            if let ScriptedComparison::Evaluation | ScriptedComparison::Internal = comparison {
                return ExpectedArrival::Failed;
            }
            let mut matched = Vec::new();
            let mut remaining = Vec::new();
            for (position, waiting) in opposite.iter().enumerate() {
                if comparison.matches(position) {
                    matched.push(*waiting);
                } else {
                    remaining.push(*waiting);
                }
            }
            if matched.is_empty() {
                same.push(record);
                return ExpectedArrival::Waiting;
            }
            let chosen = match policy {
                CorrelatorMatchPolicy::Earliest => 0,
                CorrelatorMatchPolicy::Latest => matched.len() - 1,
            };
            let partner = matched.remove(chosen);
            *opposite = remaining;
            match side {
                CorrelatorSide::Left => ExpectedArrival::Paired {
                    left: record,
                    right: partner,
                    acknowledged: matched,
                },
                CorrelatorSide::Right => ExpectedArrival::Paired {
                    left: partner,
                    right: record,
                    acknowledged: matched,
                },
            }
        }
    }

    /// The identity a record of the property carries in its `id` field.
    fn record_identity(pending: &CorrelatorPendingMessage) -> u32 {
        let Some(RuntimeValue::U32(record)) = row_value(&pending.message.record, "id") else {
            panic!("every record of the property carries its identity");
        };
        record
    }

    fn waiting_identities(waiting: &[CorrelatorPendingMessage]) -> Vec<u32> {
        waiting.iter().map(record_identity).collect()
    }

    /// The outcome a record's source observes, read without waiting.
    fn observed_outcome(completion: AckCompletion) -> Option<AckOutcome> {
        completion.wait().now_or_never()
    }

    #[test]
    fn bolero_correlator_arrivals_keep_every_waiting_record_a_failed_comparison_meets() {
        bolero::check!()
            .with_iterations(256)
            .with_max_len(256)
            .for_each(|bytes: &[u8]| {
                let now = Timestamp::now();
                let mut state = CorrelatorBranchState::default();
                let mut reference = WaitingReference::default();
                let mut completions = BTreeMap::new();
                // Two bytes script one arrival; a last odd byte scripts nothing.
                let (steps, _) = bytes.as_chunks::<2>();
                for (record, step) in (0_u32..).zip(steps) {
                    let side = if step[0] & 1 == 0 {
                        CorrelatorSide::Left
                    } else {
                        CorrelatorSide::Right
                    };
                    let policy = if step[0] & 2 == 0 {
                        CorrelatorMatchPolicy::Earliest
                    } else {
                        CorrelatorMatchPolicy::Latest
                    };
                    let comparison = ScriptedComparison::of(step[0], step[1]);
                    let (incoming, completion) =
                        observed_pending(now, vec![("id", RuntimeValue::U32(record))]);
                    completions.insert(record, completion);

                    let expected = reference.arrive(side, policy, record, comparison);
                    let candidates = take_correlator_opposite_pending(&mut state, side);
                    let answer = if candidates.is_empty() {
                        Ok(BooleanBuffer::new_unset(0))
                    } else {
                        comparison.answer(candidates.len(), now)
                    };
                    let outcome =
                        state.settle_comparison(side, policy, incoming, candidates, answer);

                    match (outcome, expected) {
                        (
                            Ok(Some((left, right))),
                            ExpectedArrival::Paired {
                                left: expected_left,
                                right: expected_right,
                                acknowledged,
                            },
                        ) => {
                            assert_eq!(
                                (record_identity(&left), record_identity(&right)),
                                (expected_left, expected_right),
                                "record {record} pairs as its match policy {policy:?} chooses"
                            );
                            for paired in [&left, &right] {
                                let identity = record_identity(paired);
                                let Some(mut completion) = completions.remove(&identity) else {
                                    panic!("record {identity} paired once");
                                };
                                assert!(
                                    !answered(&mut completion),
                                    "a paired record {identity} waits for its pair's output"
                                );
                            }
                            for matched in acknowledged {
                                let Some(completion) = completions.remove(&matched) else {
                                    panic!("record {matched} left the waiting records once");
                                };
                                assert_eq!(
                                    observed_outcome(completion),
                                    Some(AckOutcome::Ack),
                                    "record {matched}, a match beside the chosen one, is \
                                     acknowledged"
                                );
                            }
                        }
                        (Ok(None), ExpectedArrival::Waiting) => {}
                        (Err(failure), ExpectedArrival::Failed) => {
                            assert_eq!(
                                record_identity(&failure.incoming),
                                record,
                                "the failure is the arriving record's own"
                            );
                            assert!(
                                matches!(
                                    (&failure.cause, comparison),
                                    (
                                        CorrelatorComparisonCause::Evaluation(_),
                                        ScriptedComparison::Evaluation
                                    ) | (
                                        CorrelatorComparisonCause::Internal(_),
                                        ScriptedComparison::Internal
                                    )
                                ),
                                "record {record} fails for its comparison's cause: {:?}",
                                failure.cause
                            );
                            let Some(mut completion) = completions.remove(&record) else {
                                panic!("record {record} arrived once");
                            };
                            assert!(
                                !answered(&mut completion),
                                "the failed record {record} is resolved by its node's report"
                            );
                        }
                        (outcome, expected) => {
                            panic!(
                                "record {record} on {side} under {comparison:?}: expected \
                                 {expected:?}, settled {}",
                                described(&outcome)
                            );
                        }
                    }

                    assert_eq!(
                        (
                            waiting_identities(&state.pending_left),
                            waiting_identities(&state.pending_right),
                        ),
                        (reference.left.clone(), reference.right.clone()),
                        "after record {record}, every record waits on its side in its order"
                    );
                    assert_eq!(
                        state.owes_an_answer(),
                        !reference.left.is_empty() || !reference.right.is_empty(),
                        "after record {record}, the branch owes an answer while a record waits"
                    );
                    for waiting in reference.left.iter().chain(&reference.right) {
                        let Some(completion) = completions.get_mut(waiting) else {
                            panic!("waiting record {waiting} has its completion");
                        };
                        assert!(
                            !answered(completion),
                            "waiting record {waiting} is still waiting for its partner"
                        );
                    }
                }
            });
    }

    #[test]
    fn an_answer_that_leaves_waiting_records_unanswered_fails_the_arriving_record_alone() {
        let now = Timestamp::now();
        let (first, mut first_completion) =
            observed_pending(now, vec![("id", RuntimeValue::U32(0))]);
        let (second, mut second_completion) =
            observed_pending(now, vec![("id", RuntimeValue::U32(1))]);
        let (incoming, mut incoming_completion) =
            observed_pending(now, vec![("id", RuntimeValue::U32(2))]);
        let mut state = CorrelatorBranchState::waiting_on(vec![first, second], Vec::new());
        let candidates = take_correlator_opposite_pending(&mut state, CorrelatorSide::Right);

        // One answer for two waiting records, which only Nervix breaking its contract gives.
        let outcome = state.settle_comparison(
            CorrelatorSide::Right,
            CorrelatorMatchPolicy::Earliest,
            incoming,
            candidates,
            Ok(BooleanBuffer::new_set(1)),
        );

        let failure = failure_of(outcome);
        let CorrelatorComparisonCause::Internal(error) = &failure.cause else {
            panic!(
                "an answer that misses a waiting record is Nervix's own failure: {:?}",
                failure.cause
            );
        };
        assert!(
            matches!(
                error.current_context(),
                CorrelatorError::MatchAnswerCount {
                    answers: 1,
                    candidates: 2
                }
            ),
            "the failure names the answers and the waiting records: {error:?}"
        );
        assert_eq!(
            (
                record_identity(&failure.incoming),
                waiting_identities(&state.pending_left)
            ),
            (2, vec![0, 1]),
            "the arriving record fails alone, and both waiting records stay in their order"
        );
        for (record, completion) in [
            (0, &mut first_completion),
            (1, &mut second_completion),
            (2, &mut incoming_completion),
        ] {
            assert!(
                !answered(completion),
                "record {record} is answered only by its pair, its timeout or its node's report"
            );
        }
    }

    #[nervix_primitives::test]
    async fn accepted_work_correlator_output_keeps_all_matched_pairs_while_waiting() {
        let left_schema = test_schema(&[("id", ParseAsType::U32)]);
        let right_schema = test_schema(&[("score", ParseAsType::I64)]);
        let output_schema = test_schema(&[
            ("tenant", ParseAsType::String),
            ("status", ParseAsType::String),
            ("score", ParseAsType::I64),
        ]);
        let parametrization = test_parametrization(&[("tenant", ParseAsType::String)]);
        let state_schema = test_schema(&[("status", ParseAsType::String)]);
        let materialized_specs = HashMap::from_iter([(
            named("profiles"),
            RuntimeMaterializedRelaySpec::new(
                state_schema.arrow_schema(),
                VmSchemaSensitivity::default(),
                parametrization.clone(),
            ),
        )]);
        let program = CorrelatorOutputCompileContext {
            processor: &named("join_profiles"),
            left_schema: left_schema.arrow_schema(),
            left_sensitivity: VmSchemaSensitivity::default(),
            right_schema: right_schema.arrow_schema(),
            right_sensitivity: VmSchemaSensitivity::default(),
            output_relay: &named("joined_profiles"),
            output_schema: output_schema.arrow_schema(),
            output_sensitivity: VmSchemaSensitivity::default(),
            construction: &construction(
                "SET tenant = branch.tenant, status = relay_state.profiles.status, score = \
                 right.score WHERE relay_state.profiles.status != \"blocked\"",
            ),
            runtime: RuntimeVmCompileContext {
                settings: offloaded_vm_settings(),
                available_materialized_streams: &materialized_specs,
                available_lookups: &HashMap::default(),
                current_parametrization: &parametrization,
                udfs: None,
            },
        }
        .compile()
        .expect("correlator output should compile");
        let left_batch = Arc::new(
            left_schema
                .batch_from_test_rows([
                    [("id".to_string(), RuntimeValue::U32(7))],
                    [("id".to_string(), RuntimeValue::U32(8))],
                ])
                .expect("left rows should build"),
        );
        let right_batch = Arc::new(
            right_schema
                .batch_from_test_rows([
                    [("score".to_string(), RuntimeValue::I64(41))],
                    [("score".to_string(), RuntimeValue::I64(42))],
                ])
                .expect("right rows should build"),
        );
        let now = Timestamp::now();
        let key = string_branch_key("tenant", "acme");
        let correlation = |row, status: &str| {
            let state = Arc::new(CorrelatorSideInputs {
                values: HashMap::from_iter([(
                    "relay_state.profiles.status".to_string(),
                    RuntimeValue::String(status.to_string()),
                )]),
                memory: None,
            });
            (
                CorrelatorPendingMessage {
                    received_at: now,
                    message: RelayMessage {
                        key: key.clone(),
                        record: RuntimeRow::new(
                            left_batch.clone(),
                            row,
                            RuntimeRecordMetadata::test(),
                        )
                        .expect("left row should exist"),
                        acks: AckSet::empty(),
                    },
                    materialized_state: Arc::new(CorrelatorSideInputs::default()),
                    held: None,
                },
                CorrelatorPendingMessage {
                    received_at: now,
                    message: RelayMessage {
                        key: key.clone(),
                        record: RuntimeRow::new(
                            right_batch.clone(),
                            row,
                            RuntimeRecordMetadata::test(),
                        )
                        .expect("right row should exist"),
                        acks: AckSet::empty(),
                    },
                    materialized_state: state,
                    held: None,
                },
            )
        };
        let correlations = (0..1025)
            .map(|row| correlation(row % 2, if row % 2 == 0 { "active" } else { "paused" }))
            .collect::<Vec<_>>();
        let matched = CorrelatorMatchedBatch::from_correlations(&correlations, &[&program])
            .expect("matched pairs should form one Arrow batch");
        CORRELATOR_OUTPUT_VM_EXECUTIONS.with(|executions| executions.set(0));

        let executor = single_worker_executor();
        let outcomes = accepted_work_after_cpu_room(
            &executor,
            nervix_execution::CpuSemaphore::DataPath,
            evaluate_correlator_output_batch(
                ProgramRun {
                    executor: &executor,
                    now,
                    ack_timing: &SharedRemoteAckTiming::default(),
                },
                &named("join_profiles"),
                &program,
                &matched,
                vec![AckSet::empty(); 1025],
            ),
        )
        .await
        .expect("batched correlator output should evaluate");
        let messages = outcomes
            .into_iter()
            .map(|outcome| match outcome {
                Ok(Some(message)) => message,
                Ok(None) => panic!("route WHERE must retain every eligible pair"),
                Err(error) => panic!("correlator output should succeed: {}", error.error.message),
            })
            .collect::<Vec<_>>();

        assert_eq!(
            CORRELATOR_OUTPUT_VM_EXECUTIONS.with(std::cell::Cell::get),
            1,
            "all matched pairs for one route must share one output VM execution"
        );
        assert_eq!(messages.len(), 1025);
        for (row, message) in messages.iter().enumerate() {
            assert_eq!(
                row_value(&message.record, "score"),
                Some(RuntimeValue::I64(if row % 2 == 0 { 41 } else { 42 }))
            );
        }
        assert_eq!(
            row_value(&messages[0].record, "status"),
            Some(RuntimeValue::String("active".to_string()))
        );
        assert_eq!(
            row_value(&messages[1].record, "status"),
            Some(RuntimeValue::String("paused".to_string()))
        );
        assert_eq!(
            row_value(&messages[0].record, "score"),
            Some(RuntimeValue::I64(41))
        );
        assert_eq!(
            row_value(&messages[1].record, "score"),
            Some(RuntimeValue::I64(42))
        );
        let output_batch = messages[0].record.batch().clone();
        let relay_batch = build_stream_record_batch_preserving_acks(output_schema, messages)
            .expect("batched correlator output should form one relay batch");
        assert!(
            Arc::ptr_eq(&relay_batch.batch, &output_batch),
            "relay batching must preserve the correlator's shared output allocation"
        );

        let (held, held_completion) = AckSet::root();
        let Err(shape) = evaluate_correlator_output_batch(
            ProgramRun {
                executor: &Executor::default(),
                now,
                ack_timing: &SharedRemoteAckTiming::default(),
            },
            &named("join_profiles"),
            &program,
            &matched,
            vec![held],
        )
        .await
        else {
            panic!("one acknowledgement set cannot answer for 1025 matched pairs");
        };
        assert_eq!(
            shape.error.current_context().to_string(),
            "correlator output has 1025 Arrow rows, 1025 branch keys, 1025 metadata rows, 1025 \
             materialized-state rows, and 1 ACK sets"
        );
        let reason = format!("{:#}", shape.error);
        for acks in shape.acks {
            acks.no_ack(reason.clone());
        }
        assert_eq!(held_completion.wait().await, AckOutcome::NoAck(reason));
    }

    /// The message a failed operation reports to the processor that called it.
    fn failure<T, C: error_stack::Context>(result: error_stack::Result<T, C>) -> String {
        let Err(error) = result else {
            panic!("the operation must fail");
        };
        error.current_context().to_string()
    }

    #[test]
    fn correlator_compilation_rejects_missing_sides_and_setless_outputs() {
        let schema = test_schema(&[("id", ParseAsType::U32)]);
        let processor = named("join_profiles");
        assert_eq!(
            failure(compile_correlator_where_program(
                &processor,
                &expression("left.id = right.id"),
                &[],
                &schema,
                &[named("right_profiles")],
                &schema,
                runtime_udf_compile_options(
                    None,
                    VmCompileOptions {
                        settings: nervix_vm::VmSettings::default(),
                        ..VmCompileOptions::default()
                    }
                ),
            )),
            "correlator 'join_profiles' requires both LEFT and RIGHT inputs"
        );

        let output_relay = named("joined_profiles");
        let where_only = construction("WHERE left.id = right.id");
        let lookups = HashMap::default();
        let materialized_streams = HashMap::default();
        let setless = CorrelatorOutputCompileContext {
            processor: &processor,
            left_schema: schema.arrow_schema(),
            left_sensitivity: VmSchemaSensitivity::default(),
            right_schema: schema.arrow_schema(),
            right_sensitivity: VmSchemaSensitivity::default(),
            output_relay: &output_relay,
            output_schema: schema.arrow_schema(),
            output_sensitivity: VmSchemaSensitivity::default(),
            construction: &where_only,
            runtime: RuntimeVmCompileContext {
                settings: nervix_vm::VmSettings::default(),
                available_materialized_streams: &materialized_streams,
                available_lookups: &lookups,
                current_parametrization: &ResolvedParametrization::unparametrized(),
                udfs: None,
            },
        };
        assert_eq!(
            failure(setless.compile()),
            "correlator 'join_profiles' TO output 'joined_profiles' must contain SET assignments \
             and may contain WHERE"
        );
    }

    #[test]
    fn correlator_batches_reject_empty_mixed_and_misaligned_matches() {
        assert_eq!(
            failure(CorrelatorMatchedBatch::from_correlations(&[], &[])),
            "cannot batch zero correlator matches"
        );

        let now = Timestamp::now();
        let pending = |tenant: &str| CorrelatorPendingMessage {
            received_at: now,
            message: RelayMessage {
                key: string_branch_key("tenant", tenant),
                record: test_runtime_row([("id".to_string(), RuntimeValue::U32(7))]),
                acks: AckSet::empty(),
            },
            materialized_state: Arc::new(CorrelatorSideInputs::default()),
            held: None,
        };
        let fingerprint = |tenant: &str| {
            string_branch_key("tenant", tenant)
                .assured("a tenant names a branch")
                .fingerprint()
        };
        assert_eq!(
            failure(CorrelatorMatchedBatch::from_correlations(
                &[(pending("acme"), pending("globex"))],
                &[],
            )),
            format!(
                "correlator match cannot combine branch {} with branch {}",
                fingerprint("acme"),
                fingerprint("globex")
            )
        );

        let row = test_runtime_row([("id".to_string(), RuntimeValue::U32(1))]);
        let one = RuntimeRecordBatch::from_rows(row.batch().schema(), std::iter::once(&row))
            .expect("one row should form a batch");
        let two = RuntimeRecordBatch::from_rows(row.batch().schema(), [&row, &row].into_iter())
            .expect("two rows should form a batch");
        assert_eq!(
            failure(correlator_input_batch(&one, &two, &[], &[])),
            "correlator input has 1 left rows, 2 right rows, and 0 materialized-state rows"
        );

        let matched = CorrelatorMatchedBatch {
            carrier: Arc::new(one),
            keys: Vec::new(),
            metadata: vec![RuntimeRecordMetadata::test()],
            materialized_state: Vec::new(),
        };
        assert_eq!(
            failure(matched.source_message(1, AckSet::empty())),
            "correlator output row 1 is outside 1 metadata rows"
        );
        assert_eq!(
            failure(matched.source_message(0, AckSet::empty())),
            "correlator output row 0 is outside 0 branch keys"
        );
    }
}
