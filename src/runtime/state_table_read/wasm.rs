//! Reading a WASM processor's built-in `header` table and guest-declared state tables.
//!
//! Layer: data plane.
//! - **Owns.** Reading one unit's WASM `header` rows from replicated checkpoints and recorded
//!   recoveries, and scanning one unit's guest-declared state tables on scratch instances restored
//!   from each branch's newest save in memory behind `CpuSemaphore::DataPath` within
//!   `MemoryClass::StateRead` allowances, validating each Arrow IPC batch against the declared
//!   schema, evaluating `WHERE` in the VM, and reporting per-branch guest failures without
//!   stopping other branches or touching any live guest.
//! - **Depends on.** Compiled WASM processors, replicated guest-state checkpoints, the domain
//!   clock, the state-table page driver, the Arrow IPC scanner and the state-table VM filter.
//! - **Must not know.** Plexus parsing, session frames, continuations or owner routing.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        observer,
        reason = "operators read WASM header and guest state tables on explicit request on \
                  scratch instances, never touching live branch instances"
    )
)]

use std::num::NonZeroU64;

use arrow_array::{
    Array, ArrayRef, BooleanArray, RecordBatch, UInt64Array, builder::StringBuilder,
};
use arrow_schema::Schema;
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
#[cfg(not(any(feature = "shuttle", feature = "turmoil")))]
use nervix_execution::CpuSemaphore;
use nervix_execution::{AdmissionError, Cancellation, ExecutionError, Executor, MemoryClass};
use nervix_models::{
    DomainName, FieldName, GuestBatchRow, GuestRowPosition, ModelKind, ModelName, NodeRef,
    ParseAsType, ResourceId, ResourceName, SchemaField, StateTableBranchFailure,
    StateTableBranchFailureReason, StateTableBranchPosition, StateTableBranchRows, StateTableReach,
    StateTableRowPosition, StateTableRowPositions, Timestamp, Unit, WasmProcessorLimits,
    WasmProcessorName, WasmRecoveryInspection,
};
use nervix_primitives::{
    sync::{Arc, StdArc},
    time::{Instant, timeout_at},
};
use nervix_vm::{RowSelection, TypedArray};
use nervix_wasm::{
    CompiledWasmProcessor, WasmBranchInit, WasmExecutionContext, WasmGuestCallError,
    WasmGuestError, WasmGuestOperation, WasmStateScanRequest,
};

use super::{
    OnlyRow, Opened, PageColumns, PageKey, ReadProgress, ReadResult, RowCharge, RowStep,
    StateTablePage, StateTableRead, StateTableRun, StateTableSource, StepLimits, TableBranches,
    keys::{BranchRow, NextBranch, PageBranches},
    read_page,
};
use crate::{
    runtime::{
        BranchKey, DomainClock, DomainRoutingError, DomainRoutingSnapshot, GuestSave,
        ObservedGuestState, ParametrizedProcessorOperationSpec, RelayName, Runtime,
        WasmBranchModule, WasmCompiledBranchProcessor,
        processor_state_inspection::{
            ProcessorStatePageError, ProcessorStateTableFilter, map_processor_filter_error,
            memory as page_memory,
        },
        relay_schema_for_routing,
        state_table_filter::{ChunkColumns, STATE_TABLE_FILTER_CHUNK_ROWS, typed_array_from_arrow},
    },
    runtime_schema::{IpcMessages, StreamEnding},
};

/// How many fixed `u64` columns the WASM `header` table carries.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "WASM header carries generation, published_revision, persisted_revision, \
                  confirmed_replicas, replica_count, state_bytes, and recovery_generation"
    )
)]
const WASM_HEADER_U64_COLUMNS: u64 = 7;

/// How many nullable columns the WASM `header` table carries (3 strings + 3 u64s).
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "WASM header has 6 nullable columns: branch_fingerprint, published_revision, \
                  persisted_revision, recovery_generation, recovery_rejection, recovery_outcome"
    )
)]
const WASM_HEADER_NULLABLE_COLUMNS: usize = 6;

/// How many string columns the WASM `header` table carries.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "WASM header has 3 string columns: branch_fingerprint, recovery_rejection, \
                  recovery_outcome"
    )
)]
const WASM_HEADER_TEXT_COLUMNS: usize = 3;

impl Runtime {
    /// Reads one page of a WASM processor unit's built-in read-only `header` table.
    pub(super) async fn read_wasm_header_table(
        &self,
        executor: &Executor,
        read: &StateTableRead<'_>,
        processor: &NodeRef,
        branches: &TableBranches,
        progress: &ReadProgress,
    ) -> ReadResult<StateTablePage> {
        let generations = read
            .placed
            .wasm_state_generations
            .clone()
            .ok_or_else(|| Report::new(ProcessorStatePageError::Unrestored))?;
        let unparametrized_recovery = unparametrized_wasm_recovery(read.placed);
        let replica_count = u64::try_from(read.placed.replica_nodes().len())
            .assured("a unit's assigned replica count fits u64");
        let source = WasmHeaderTable {
            runtime: self.clone(),
            domain: read.domain.clone(),
            processor: processor.identifier.clone(),
            unit: read.unit,
            unparametrized_recovery,
            generations,
            replica_count,
        };
        let branches = branches.published(self, read, processor)?;
        read_page(executor, source, branches, read, progress).await
    }

    /// Reads one page of a WASM processor unit's guest-declared state table by restoring each
    /// selected branch's newest saved state onto a scratch instance behind
    /// `CpuSemaphore::DataPath`.
    pub(super) async fn read_wasm_guest_table(
        &self,
        executor: &Executor,
        read: &StateTableRead<'_>,
        processor: &WasmProcessorName,
        table: &FieldName,
        branches: &TableBranches,
        progress: &ReadProgress,
    ) -> ReadResult<StateTablePage> {
        let processor_name = ModelName::from(processor.clone());
        let plan = self
            .wasm_scan_plan(read.domain, &processor_name)
            .ok_or_else(|| Report::new(ProcessorStatePageError::Unavailable))?;
        let declared_columns = declared_schema_fields(&read.layout)?;
        let entity = read.table.entity();
        let PageBranches {
            mut branches,
            after,
        } = branches.published(self, read, &entity)?;

        let mut resume = match after {
            Some(BranchRow { branch, row }) => match row {
                StateTableRowPosition::Guest(position) => Some((branch, position)),
                _ => return Err(Report::new(ProcessorStatePageError::Position)),
            },
            None => None,
        };

        let compiled = self
            .compile_wasm_processor_module(
                &plan.domain,
                &plan.processor,
                &plan.resource,
                plan.resource_version,
                &plan.file,
            )
            .await;

        let mut page = GuestScanPage::new(read.bounds.rows.get(), read.bounds.bytes);

        loop {
            nervix_primitives::task::consume_budget().await;
            if page.has_answer() && Instant::now() >= read.deadline {
                break;
            }
            let Some(next) = branches.next() else {
                page.finished_lane = true;
                break;
            };
            progress.come_to_branch();
            let key = match next {
                NextBranch::Listed(key) => key,
                NextBranch::Elsewhere(key) => {
                    resume = None;
                    page.finish_branch(&key);
                    continue;
                }
            };
            let branch_resume = match resume.take() {
                Some((branch, pos)) if branch == key.position() => Some(pos),
                _ => None,
            };
            if let Some(condition) = &read.condition
                && condition.filter.is_branch_only_invariant()
                && !read.names_every_branch
                && !judge_branch_key(executor, condition, &key).await?
            {
                page.finish_branch(&key);
                continue;
            }
            let fingerprint = key.key().map(BranchKey::fingerprint);
            let Some(observed) = self.observe_unit_wasm_checkpoint(
                read.domain,
                &processor_name,
                read.unit,
                key.key(),
            ) else {
                page.finish_branch(&key);
                continue;
            };
            let compiled = match &compiled {
                Ok(compiled) => compiled,
                Err(error) => {
                    page.record_failure(
                        &key,
                        StateTableBranchFailure::new(
                            fingerprint,
                            StateTableBranchFailureReason::ModuleCompilation,
                            format!("{error:#}"),
                        ),
                    );
                    continue;
                }
            };
            let stop = scan_one_branch(
                executor,
                BranchScanContext {
                    plan: &plan,
                    compiled,
                    table,
                    declared_columns: &declared_columns,
                    layout: &read.layout,
                    condition: read.condition.as_ref(),
                    names_every_branch: read.names_every_branch,
                    deadline: read.deadline,
                },
                &key,
                &observed,
                branch_resume,
                &mut page,
            )
            .await?;
            if stop {
                break;
            }
        }

        let reached = if page.finished_lane {
            StateTableReach::End
        } else {
            StateTableReach::Branch(page.reached.assured(
                "a guest scan page stops early only after reaching a branch or batch boundary",
            ))
        };
        StateTablePage::from_guest_scan(
            executor,
            read.bounds.reply,
            &read.layout,
            super::page::GuestScanPageParts {
                runs: page.runs,
                positions: StateTableRowPositions::GuestRows(page.positions),
                reached,
                batches: page.batches,
                branch_failures: page.branch_failures,
                row_bytes: page.row_bytes,
            },
        )
        .await
    }

    fn wasm_scan_plan(&self, domain: &DomainName, processor: &ModelName) -> Option<WasmScanPlan> {
        let execution = self.inner.executions.get(domain)?;
        let node = execution
            .revision
            .processors
            .processor(ModelKind::WasmProcessor, processor)?;
        let ParametrizedProcessorOperationSpec::WasmProcessor {
            output_routes,
            resource,
            resource_version,
            file,
            limits,
            ..
        } = &node.spec.operation
        else {
            return None;
        };
        let input_relay = node.spec.input_relays.first()?.clone();
        let mut output_relays = Vec::with_capacity(output_routes.routes.len());
        for route in output_routes.outputs() {
            output_relays.push(route.relay.clone());
        }
        Some(WasmScanPlan {
            domain: domain.clone(),
            processor: processor.clone(),
            resource: resource.clone(),
            resource_version: *resource_version,
            file: file.clone(),
            limits: *limits,
            input_relay,
            output_relays,
            routing: execution.routing.shared().load_full(),
            clock: execution.domain_clock.clone(),
        })
    }
}

/// Built-in read-only `header` table for a WASM processor unit.
struct WasmHeaderTable {
    runtime: Runtime,
    domain: DomainName,
    processor: ModelName,
    unit: Unit,
    unparametrized_recovery: Option<WasmRecoveryInspection>,
    generations: nervix_models::WasmStateGenerations,
    replica_count: u64,
}

fn unparametrized_wasm_recovery(
    placed: &nervix_models::ScheduledUnit,
) -> Option<WasmRecoveryInspection> {
    let attempt = placed.wasm_state_recovery.as_ref()?.attempt()?;
    Some(WasmRecoveryInspection {
        generation: attempt.generation(),
        rejection: attempt.rejection(),
        request: attempt.request().clone(),
        outcome: attempt.outcome(),
    })
}

fn opt_str_len(value: Option<&str>) -> usize {
    match value {
        Some(text) => text.len(),
        None => 0,
    }
}

#[derive(Clone)]
struct WasmHeaderRow {
    branch_fingerprint: Option<String>,
    generation: u64,
    published_revision: Option<u64>,
    persisted_revision: Option<u64>,
    confirmed_replicas: u64,
    replica_count: u64,
    latest_save_failed: bool,
    state_bytes: u64,
    recovery_generation: Option<u64>,
    recovery_rejection: Option<String>,
    recovery_outcome: Option<String>,
}

impl WasmHeaderRow {
    fn text_bytes(&self) -> usize {
        let fp = opt_str_len(self.branch_fingerprint.as_deref());
        let rej = opt_str_len(self.recovery_rejection.as_deref());
        let out = opt_str_len(self.recovery_outcome.as_deref());
        let first = fp
            .checked_add(rej)
            .assured("header text fields are short strings");
        first
            .checked_add(out)
            .assured("header text fields are short strings")
    }
}

fn wasm_header_column<'a>(
    index: usize,
    rows: impl ExactSizeIterator<Item = &'a WasmHeaderRow> + Clone,
) -> Option<ArrayRef> {
    let count = rows.len();
    match index {
        0 => {
            let cap = rows
                .clone()
                .map(|r| opt_str_len(r.branch_fingerprint.as_deref()))
                .sum();
            let mut builder = StringBuilder::with_capacity(count, cap);
            for row in rows {
                builder.append_option(row.branch_fingerprint.as_deref());
            }
            Some(StdArc::new(builder.finish()))
        }
        1 => Some(StdArc::new(UInt64Array::from_iter_values(
            rows.map(|r| r.generation),
        ))),
        2 => Some(StdArc::new(UInt64Array::from_iter(
            rows.map(|r| r.published_revision),
        ))),
        3 => Some(StdArc::new(UInt64Array::from_iter(
            rows.map(|r| r.persisted_revision),
        ))),
        4 => Some(StdArc::new(UInt64Array::from_iter_values(
            rows.map(|r| r.confirmed_replicas),
        ))),
        5 => Some(StdArc::new(UInt64Array::from_iter_values(
            rows.map(|r| r.replica_count),
        ))),
        6 => Some(StdArc::new(BooleanArray::from_iter(
            rows.map(|r| Some(r.latest_save_failed)),
        ))),
        7 => Some(StdArc::new(UInt64Array::from_iter_values(
            rows.map(|r| r.state_bytes),
        ))),
        8 => Some(StdArc::new(UInt64Array::from_iter(
            rows.map(|r| r.recovery_generation),
        ))),
        9 => {
            let cap = rows
                .clone()
                .map(|r| opt_str_len(r.recovery_rejection.as_deref()))
                .sum();
            let mut builder = StringBuilder::with_capacity(count, cap);
            for row in rows {
                builder.append_option(row.recovery_rejection.as_deref());
            }
            Some(StdArc::new(builder.finish()))
        }
        10 => {
            let cap = rows
                .clone()
                .map(|r| opt_str_len(r.recovery_outcome.as_deref()))
                .sum();
            let mut builder = StringBuilder::with_capacity(count, cap);
            for row in rows {
                builder.append_option(row.recovery_outcome.as_deref());
            }
            Some(StdArc::new(builder.finish()))
        }
        _ => None,
    }
}

impl StateTableSource for WasmHeaderTable {
    type Branch = WasmHeaderRow;
    type Row = WasmHeaderRow;
    type Position = OnlyRow;

    const OPENS_FREELY: bool = true;

    async fn open(
        &mut self,
        _executor: &Executor,
        key: &PageKey,
        _limits: StepLimits<'_>,
    ) -> ReadResult<Opened<WasmHeaderRow>> {
        let fp = key.key().map(BranchKey::fingerprint);
        let observed = self.runtime.observe_unit_wasm_checkpoint(
            &self.domain,
            &self.processor,
            self.unit,
            key.key(),
        );
        let recovery = match key.key() {
            Some(branch) => self.runtime.current_branch_wasm_recovery(
                &self.domain,
                &self.processor,
                self.unit,
                branch,
            ),
            None => self.unparametrized_recovery.clone(),
        };
        if observed.is_none() && recovery.is_none() {
            return Ok(Opened::Absent);
        }
        let generation = match &observed {
            Some(observed) => u64::from(observed.checkpoint.state.generation),
            None => match &recovery {
                Some(rec) => u64::from(rec.generation),
                None => u64::from(self.generations.default_generation()),
            },
        };
        let (
            published_revision,
            persisted_revision,
            confirmed_replicas,
            replica_count,
            latest_save_failed,
            state_bytes,
        ) = match &observed {
            Some(observed) => {
                let state = &observed.checkpoint.state;
                let confirmed = match state.published_revision {
                    Some(published) => state
                        .replicas
                        .iter()
                        .filter(|r| r.replicated_revision.is_some_and(|rev| rev >= published))
                        .count(),
                    None => 0,
                };
                let bytes = match observed.newest.as_ref() {
                    Some(save) => match save.saved_guest_bytes() {
                        Some(restorable) => restorable_bytes_len(
                            restorable.bytes,
                            "a guest save in memory fits u64",
                        ),
                        None => 0,
                    },
                    None => 0,
                };
                (
                    state.published_revision.map(NonZeroU64::get),
                    state.persisted_revision.map(NonZeroU64::get),
                    u64::try_from(confirmed).assured("confirmed replica count fits u64"),
                    u64::try_from(state.replicas.len()).assured("replica count fits u64"),
                    state.latest_save_failed,
                    bytes,
                )
            }
            None => (None, None, 0, self.replica_count, false, 0),
        };
        let (recovery_generation, recovery_rejection, recovery_outcome) = match &recovery {
            Some(rec) => (
                Some(u64::from(rec.generation)),
                Some(rec.rejection.to_string()),
                Some(rec.outcome.to_string()),
            ),
            None => (None, None, None),
        };
        Ok(Opened::Held(WasmHeaderRow {
            branch_fingerprint: fp.map(|fingerprint| fingerprint.to_string()),
            generation,
            published_revision,
            persisted_revision,
            confirmed_replicas,
            replica_count,
            latest_save_failed,
            state_bytes,
            recovery_generation,
            recovery_rejection,
            recovery_outcome,
        }))
    }

    fn rows<'a>(
        &'a self,
        header: &'a WasmHeaderRow,
        _after: Option<OnlyRow>,
    ) -> impl Iterator<Item = ReadResult<RowStep<OnlyRow, WasmHeaderRow>>> + Send + 'a {
        std::iter::once(Ok(RowStep::Row {
            position: OnlyRow,
            row: header.clone(),
        }))
    }

    fn bytes(&self, row: &WasmHeaderRow) -> ReadResult<u64> {
        let texts = page_memory::add(
            page_memory::slots::<u8>(row.text_bytes())?,
            page_memory::offset_slots(WASM_HEADER_TEXT_COLUMNS, false)?,
        )?;
        let counters = page_memory::slots::<u64>(1)?
            .checked_mul(WASM_HEADER_U64_COLUMNS)
            .assured("a header row has seven u64 columns");
        let bool_col = page_memory::bitmap(1, false)?;
        page_memory::add(page_memory::add(texts, counters)?, bool_col)
    }

    fn charge(&self, _row: &WasmHeaderRow, bytes: u64, first: bool) -> ReadResult<RowCharge> {
        let begun =
            page_memory::offset_slots(if first { WASM_HEADER_TEXT_COLUMNS } else { 0 }, false)?;
        let validity = page_memory::bitmap(WASM_HEADER_NULLABLE_COLUMNS, first)?;
        let bool_col = page_memory::bitmap(1, first)?;
        let values = page_memory::fixed_columns(bytes, WASM_HEADER_U64_COLUMNS, first)?;
        let columns = page_memory::add(
            page_memory::add(values, begun)?,
            page_memory::add(validity, bool_col)?,
        )?;
        let body = page_memory::add(
            bytes,
            page_memory::bitmap(WASM_HEADER_NULLABLE_COLUMNS, false)?,
        )?;
        Ok(RowCharge { columns, body })
    }

    fn state_column<'a>(
        &'a self,
        index: usize,
        rows: impl ExactSizeIterator<Item = &'a WasmHeaderRow> + Clone,
    ) -> ReadResult<TypedArray> {
        let column = wasm_header_column(index, rows)
            .ok_or_else(|| Report::new(ProcessorStatePageError::Filter))?;
        typed_array_from_arrow(column).map_err(map_processor_filter_error)
    }

    fn columns(
        self,
        rows: Vec<WasmHeaderRow>,
        _cancellation: &Cancellation,
    ) -> ReadResult<PageColumns> {
        let columns: Vec<_> = (0..)
            .map_while(|index| wasm_header_column(index, rows.iter()))
            .collect();
        Ok(columns.into())
    }
}

/// Shared execution details for scanning branches of one WASM processor on this node.
struct WasmScanPlan {
    domain: DomainName,
    processor: ModelName,
    resource: ResourceName,
    resource_version: u64,
    file: String,
    limits: WasmProcessorLimits,
    input_relay: RelayName,
    output_relays: Vec<RelayName>,
    routing: StdArc<DomainRoutingSnapshot>,
    clock: DomainClock,
}

impl WasmScanPlan {
    fn module(&self, branch: Option<BranchKey>) -> WasmBranchModule {
        WasmBranchModule {
            processor: self.processor.clone(),
            branch,
            lifetime: nervix_branches::BranchLifetime::new(None),
            resource: ResourceId::new(
                self.domain.clone(),
                self.resource.clone(),
                self.resource_version,
            ),
            file: self.file.clone(),
        }
    }

    fn branch_init(
        &self,
        module: &WasmBranchModule,
    ) -> Result<WasmBranchInit, Report<DomainRoutingError>> {
        let input_schema =
            relay_schema_for_routing(&self.routing, &self.domain, &self.input_relay)?;
        let mut output_schemas = Vec::with_capacity(self.output_relays.len());
        for relay in &self.output_relays {
            let schema = relay_schema_for_routing(&self.routing, &self.domain, relay)?;
            output_schemas.push((relay.clone(), schema));
        }
        Ok(module.branch_init(&self.input_relay, &input_schema, &output_schemas))
    }
}

struct BranchScanContext<'a> {
    plan: &'a WasmScanPlan,
    compiled: &'a WasmCompiledBranchProcessor,
    table: &'a FieldName,
    declared_columns: &'a [SchemaField],
    layout: &'a StdArc<Schema>,
    condition: Option<&'a ProcessorStateTableFilter>,
    names_every_branch: bool,
    deadline: Instant,
}

/// Accumulates batches, row positions and per-branch failures for one guest-table page read.
struct GuestScanPage {
    remaining_rows: usize,
    remaining_bytes: u64,
    row_bytes: u64,
    runs: Vec<StateTableRun>,
    positions: Vec<GuestBatchRow>,
    batches: Vec<RecordBatch>,
    branch_failures: Vec<StateTableBranchFailure>,
    reached: Option<StateTableBranchPosition>,
    finished_lane: bool,
}

impl GuestScanPage {
    fn new(max_rows: usize, max_bytes: u64) -> Self {
        Self {
            remaining_rows: max_rows,
            remaining_bytes: max_bytes,
            row_bytes: 0,
            runs: Vec::new(),
            positions: Vec::new(),
            batches: Vec::new(),
            branch_failures: Vec::new(),
            reached: None,
            finished_lane: false,
        }
    }

    fn has_answer(&self) -> bool {
        self.reached.is_some() || !self.batches.is_empty() || !self.branch_failures.is_empty()
    }

    fn finish_branch(&mut self, key: &PageKey) {
        self.reached = Some(StateTableBranchPosition {
            branch: key.position(),
            rows: StateTableBranchRows::All,
        });
    }

    fn record_failure(&mut self, key: &PageKey, failure: StateTableBranchFailure) {
        self.branch_failures.push(failure);
        self.finish_branch(key);
    }
}

struct BranchScanFailure {
    reason: StateTableBranchFailureReason,
    diagnostic: String,
}

struct BranchScanOutput {
    batches: Vec<RecordBatch>,
    positions: Vec<GuestBatchRow>,
    rows: usize,
    bytes: u64,
    reached: StateTableBranchRows,
    stopped_early: bool,
}

enum BranchScanOutcome {
    Scanned(BranchScanOutput),
    Failed(BranchScanFailure),
    TooLarge,
}

struct WasmScanJob {
    compiled: Arc<CompiledWasmProcessor>,
    executor: Executor,
    limits: WasmProcessorLimits,
    init: WasmBranchInit,
    execution_now: Timestamp,
    save: Option<GuestSave>,
    table: String,
    declared_columns: Vec<SchemaField>,
    layout: StdArc<Schema>,
    condition: Option<ProcessorStateTableFilter>,
    branch_key: Option<BranchKey>,
    start_step: u64,
    start_position: Option<Vec<u8>>,
    remaining_rows: usize,
    remaining_bytes: u64,
    page_already_has_answer: bool,
    deadline: Instant,
    module: WasmBranchModule,
    revision: Option<u64>,
}

fn restorable_bytes_len(bytes: Option<&[u8]>, message: &'static str) -> u64 {
    match bytes {
        Some(bytes) => u64::try_from(bytes.len()).assured(message),
        None => 0,
    }
}

async fn scan_one_branch(
    executor: &Executor,
    ctx: BranchScanContext<'_>,
    key: &PageKey,
    observed: &ObservedGuestState,
    resume: Option<GuestRowPosition>,
    page: &mut GuestScanPage,
) -> ReadResult<bool> {
    let fingerprint = key.key().map(BranchKey::fingerprint);
    let module = ctx.plan.module(key.state_key());
    let (revision, restored_bytes) = match observed.newest.as_ref() {
        Some(save) => match save.saved_guest_bytes() {
            Some(restorable) => (
                Some(restorable.revision),
                restorable_bytes_len(restorable.bytes, "saved state in memory fits u64"),
            ),
            None => (None, 1_u64),
        },
        None => (None, 1_u64),
    };
    let init = match ctx.plan.branch_init(&module) {
        Ok(init) => init,
        Err(error) => {
            page.record_failure(
                key,
                StateTableBranchFailure::new(
                    fingerprint,
                    StateTableBranchFailureReason::Instantiation,
                    format!("{error:#}"),
                ),
            );
            return Ok(false);
        }
    };
    let execution_now = match ctx.plan.clock.snapshot() {
        Ok(snapshot) => snapshot.now(),
        Err(error) => {
            page.record_failure(
                key,
                StateTableBranchFailure::new(
                    fingerprint,
                    StateTableBranchFailureReason::Instantiation,
                    format!("{error:#}"),
                ),
            );
            return Ok(false);
        }
    };
    let (start_step, start_position) = match resume {
        Some(pos) => (pos.step, Some(pos.as_bytes().to_vec())),
        None => (0, None),
    };
    let save_twice = nervix_primitives::expect_lint!(
        nervix::clamped_arithmetic,
        "a share past u64::MAX is impossible to reserve",
        restored_bytes.saturating_add(restored_bytes)
    );
    let mut share = nervix_primitives::expect_lint!(
        nervix::clamped_arithmetic,
        "a share past u64::MAX is impossible to reserve",
        save_twice.saturating_add(ctx.compiled.compiled.initial_guest_bytes())
    );
    let outcome = loop {
        nervix_primitives::task::consume_budget().await;
        let allowance = match executor
            .reserve_allowance(MemoryClass::StateRead, share)
            .await
        {
            Ok(allowance) => allowance,
            Err(error) => {
                break BranchScanOutcome::Failed(admission_branch_failure(&error));
            }
        };
        let reservation = match allowance
            .reserve(MemoryClass::StateRead, restored_bytes)
            .await
        {
            Ok(reservation) => reservation,
            Err(error) => {
                break BranchScanOutcome::Failed(admission_branch_failure(&error));
            }
        };
        let job = WasmScanJob {
            compiled: Arc::clone(&ctx.compiled.compiled),
            executor: allowance.clone(),
            limits: ctx.plan.limits,
            init: init.clone(),
            execution_now,
            save: observed.newest.clone(),
            table: ctx.table.as_str().to_string(),
            declared_columns: ctx.declared_columns.to_vec(),
            layout: ctx.layout.clone(),
            condition: ctx.condition.cloned(),
            branch_key: key.state_key(),
            start_step,
            start_position: start_position.clone(),
            remaining_rows: page.remaining_rows,
            remaining_bytes: page.remaining_bytes,
            page_already_has_answer: page.has_answer(),
            deadline: ctx.deadline,
            module: module.clone(),
            revision,
        };
        #[cfg(not(any(feature = "shuttle", feature = "turmoil")))]
        let run = allowance
            .run_behind(
                CpuSemaphore::DataPath,
                reservation,
                move |_reservation, cancellation| job.run(cancellation),
            )
            .await;
        #[cfg(any(feature = "shuttle", feature = "turmoil"))]
        let run: Result<BranchScanOutcome, Report<ExecutionError>> = {
            let _held_reservation = reservation;
            Ok(job.run_async().await)
        };
        if let Some(needed) = allowance.allowance_shortfall(MemoryClass::StateRead) {
            share = needed;
            continue;
        }
        break match run {
            Ok(outcome) => outcome,
            Err(error) => BranchScanOutcome::Failed(execution_branch_failure(&error)),
        };
    };

    match outcome {
        BranchScanOutcome::TooLarge => {
            if page.has_answer() {
                return Ok(true);
            }
            Err(Report::new(ProcessorStatePageError::TooLarge))
        }
        BranchScanOutcome::Failed(failure) => {
            page.record_failure(
                key,
                StateTableBranchFailure::new(fingerprint, failure.reason, failure.diagnostic),
            );
            Ok(false)
        }
        BranchScanOutcome::Scanned(output) => {
            if output.rows > 0 || ctx.names_every_branch {
                page.runs.push(StateTableRun {
                    branch: key.state_key(),
                    rows: output.rows,
                });
            }
            page.batches.extend(output.batches);
            page.positions.extend(output.positions);
            page.remaining_rows = page
                .remaining_rows
                .checked_sub(output.rows)
                .assured("branch scan respects remaining_rows");
            page.remaining_bytes = nervix_primitives::expect_lint!(
                nervix::clamped_arithmetic,
                "remaining page bytes saturate at zero",
                page.remaining_bytes.saturating_sub(output.bytes)
            );
            page.row_bytes = page
                .row_bytes
                .checked_add(output.bytes)
                .assured("resident page row bytes fit u64");
            page.reached = Some(StateTableBranchPosition {
                branch: key.position(),
                rows: output.reached,
            });
            Ok(output.stopped_early || page.remaining_rows == 0 || page.remaining_bytes == 0)
        }
    }
}

impl WasmScanJob {
    #[cfg(not(any(feature = "shuttle", feature = "turmoil")))]
    fn run(self, cancellation: &Cancellation) -> BranchScanOutcome {
        if cancellation.is_cancelled() {
            return BranchScanOutcome::Failed(BranchScanFailure {
                reason: StateTableBranchFailureReason::Deadline,
                diagnostic: "the state table read stopped waiting for the guest scan".to_string(),
            });
        }
        let scheduler = match nervix_primitives::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
        {
            Ok(scheduler) => scheduler,
            Err(error) => {
                return BranchScanOutcome::Failed(BranchScanFailure {
                    reason: StateTableBranchFailureReason::Instantiation,
                    diagnostic: format!("failed to start scratch scan scheduler: {error}"),
                });
            }
        };
        let deadline = self.deadline;
        let budget = deadline
            .checked_duration_since(Instant::now())
            .unwrap_or_default();
        let outcome = scheduler.block_on(nervix_primitives::declare_timer!(
            deadline,
            "Bounds one branch's scratch WASM state-table scan by the read's deadline",
            timeout_at(deadline, self.scan(cancellation)),
        ));
        match outcome {
            Ok(outcome) => outcome,
            Err(_) => BranchScanOutcome::Failed(BranchScanFailure {
                reason: StateTableBranchFailureReason::Deadline,
                diagnostic: format!(
                    "guest state scan did not finish within the {budget:?} left for this read"
                ),
            }),
        }
    }

    #[cfg(any(feature = "shuttle", feature = "turmoil"))]
    async fn run_async(self) -> BranchScanOutcome {
        let deadline = self.deadline;
        let budget = deadline
            .checked_duration_since(Instant::now())
            .unwrap_or_default();
        let cancellation = Cancellation::cooperative();
        let outcome = nervix_primitives::declare_timer!(
            deadline,
            "Bounds one branch's scratch WASM state-table scan by the read's deadline",
            timeout_at(deadline, self.scan(&cancellation)),
        )
        .await;
        match outcome {
            Ok(outcome) => outcome,
            Err(_) => BranchScanOutcome::Failed(BranchScanFailure {
                reason: StateTableBranchFailureReason::Deadline,
                diagnostic: format!(
                    "guest state scan did not finish within the {budget:?} left for this read"
                ),
            }),
        }
    }

    async fn instantiate_scratch(
        &self,
        context: WasmExecutionContext,
    ) -> Result<nervix_wasm::BranchWasmGuest, BranchScanFailure> {
        let restored = self.save.as_ref().and_then(GuestSave::saved_guest_bytes);
        let mut guest = self
            .compiled
            .instantiate_branch(
                &self.executor,
                self.limits,
                self.init.clone(),
                context,
                None,
            )
            .await
            .map_err(|failure| classify_guest_failure(&self.module, failure, self.revision))?;
        if let Some(restored) = restored
            && let Some(bytes) = restored.bytes
            && let Err(failure) = guest.load_state_in_context(bytes, context).await
        {
            drop(guest);
            return Err(classify_restore_failure(
                &self.module,
                failure,
                restored.revision,
            ));
        }
        Ok(guest)
    }

    async fn scan_and_filter_batch(
        &self,
        guest: &mut nervix_wasm::BranchWasmGuest,
        context: WasmExecutionContext,
        position: Option<&[u8]>,
        requested_rows: usize,
    ) -> Result<(RecordBatch, Option<Vec<u8>>), BranchScanFailure> {
        let requested_u32 = u32::try_from(requested_rows).unwrap_or(u32::MAX);
        let reply = guest
            .scan_state_table_in_context(
                &WasmStateScanRequest {
                    table: self.table.clone(),
                    position: position.map(<[u8]>::to_vec),
                    max_rows: requested_u32,
                },
                context,
            )
            .await
            .map_err(|failure| classify_guest_failure(&self.module, failure, self.revision))?;
        let batch = decode_and_validate_scan_batch(
            &self.table,
            &self.declared_columns,
            &self.layout,
            &reply.arrow_ipc_batch,
            requested_rows,
            position,
            reply.next_position.as_deref(),
        )
        .map_err(|error| BranchScanFailure {
            reason: StateTableBranchFailureReason::InvalidReply,
            diagnostic: format!("{error:#}"),
        })?;
        let filtered = filter_guest_batch(
            &self.executor,
            self.condition.as_ref(),
            self.branch_key.as_ref(),
            &batch,
        )
        .await
        .map_err(|error| BranchScanFailure {
            reason: StateTableBranchFailureReason::InvalidReply,
            diagnostic: format!("{error:#}"),
        })?;
        Ok((filtered, reply.next_position))
    }

    async fn scan(self, cancellation: &Cancellation) -> BranchScanOutcome {
        let context = WasmExecutionContext::new(self.execution_now);
        let mut guest = match self.instantiate_scratch(context).await {
            Ok(guest) => guest,
            Err(failure) => return BranchScanOutcome::Failed(failure),
        };

        let mut output = BranchScanOutput {
            batches: Vec::new(),
            positions: Vec::new(),
            rows: 0,
            bytes: 0,
            reached: StateTableBranchRows::All,
            stopped_early: false,
        };
        let mut step = self.start_step;
        let mut position = self.start_position.clone();
        let mut remaining_rows = self.remaining_rows;
        let mut remaining_bytes = self.remaining_bytes;
        let mut attempt_max_rows: Option<usize> = None;

        loop {
            if cancellation.is_cancelled() {
                drop(guest);
                return BranchScanOutcome::Failed(BranchScanFailure {
                    reason: StateTableBranchFailureReason::Deadline,
                    diagnostic: "state table scan was cancelled".to_string(),
                });
            }
            let has_progress =
                self.page_already_has_answer || output.rows > 0 || step > self.start_step;
            if has_progress && Instant::now() >= self.deadline {
                output.stopped_early = true;
                break;
            }
            let default_max = remaining_rows.clamp(1, STATE_TABLE_FILTER_CHUNK_ROWS);
            let requested_rows = match attempt_max_rows {
                Some(rows) => rows.clamp(1, default_max),
                None => default_max,
            };
            let (filtered, next_position) = match self
                .scan_and_filter_batch(&mut guest, context, position.as_deref(), requested_rows)
                .await
            {
                Ok(result) => result,
                Err(failure) => {
                    drop(guest);
                    return BranchScanOutcome::Failed(failure);
                }
            };

            let batch_bytes = estimate_batch_bytes(&filtered);
            if filtered.num_rows() > 0 && batch_bytes > remaining_bytes {
                if has_progress {
                    output.stopped_early = true;
                    break;
                }
                if requested_rows > 1 {
                    attempt_max_rows = Some((requested_rows / 2).max(1));
                    continue;
                }
                drop(guest);
                return BranchScanOutcome::TooLarge;
            }
            attempt_max_rows = None;

            step = step
                .checked_add(1)
                .assured("scan steps within one read never reach u64::MAX");
            let next_guest_pos = match next_position {
                Some(bytes) => match GuestRowPosition::new(step, bytes) {
                    Some(pos) => Some(pos),
                    None => {
                        drop(guest);
                        return BranchScanOutcome::Failed(BranchScanFailure {
                            reason: StateTableBranchFailureReason::InvalidReply,
                            diagnostic: "guest scan returned a next_position exceeding 1024 bytes"
                                .to_string(),
                        });
                    }
                },
                None => None,
            };

            let kept_rows = filtered.num_rows();
            if kept_rows > 0 {
                append_filtered_batch(&mut output, filtered, step, &next_guest_pos, batch_bytes);
                remaining_rows = remaining_rows
                    .checked_sub(kept_rows)
                    .assured("kept rows bounded by remaining_rows");
                remaining_bytes = nervix_primitives::expect_lint!(
                    nervix::clamped_arithmetic,
                    "remaining bytes saturate at zero",
                    remaining_bytes.saturating_sub(batch_bytes)
                );
            }

            match next_guest_pos {
                Some(next_pos) => {
                    output.reached = StateTableBranchRows::Through(StateTableRowPosition::Guest(
                        next_pos.clone(),
                    ));
                    position = Some(next_pos.as_bytes().to_vec());
                    if remaining_rows == 0 || remaining_bytes == 0 {
                        output.stopped_early = true;
                        break;
                    }
                }
                None => {
                    output.reached = StateTableBranchRows::All;
                    break;
                }
            }
        }

        drop(guest);
        BranchScanOutcome::Scanned(output)
    }
}

fn append_filtered_batch(
    output: &mut BranchScanOutput,
    filtered: RecordBatch,
    step: u64,
    next_guest_pos: &Option<GuestRowPosition>,
    batch_bytes: u64,
) {
    let kept_rows = filtered.num_rows();
    for row_idx in 0..kept_rows {
        let is_last = row_idx + 1 == kept_rows;
        output.positions.push(GuestBatchRow {
            step,
            row_in_batch: u32::try_from(row_idx).assured("batch row index fits u32"),
            batch_end: if is_last {
                next_guest_pos.clone()
            } else {
                None
            },
        });
    }
    output.batches.push(filtered);
    output.rows = output
        .rows
        .checked_add(kept_rows)
        .assured("kept rows fit usize");
    output.bytes = output
        .bytes
        .checked_add(batch_bytes)
        .assured("batch bytes fit u64");
}

#[derive(Debug, thiserror::Error)]
pub(in crate::runtime) enum GuestScanBatchError {
    #[error("table '{table}' scan batch is not valid Arrow IPC")]
    InvalidArrowIpc { table: String },
    #[error("table '{table}' scan batch carries trailing bytes after Arrow IPC stream")]
    TrailingBytes { table: String },
    #[error("table '{table}' scan reply must carry exactly 1 Arrow record batch, got {count}")]
    UnexpectedBatchCount { table: String, count: usize },
    #[error("table '{table}' scan batch reader failed")]
    ReaderFailed { table: String },
    #[error("table '{table}' scan batch has {actual} columns, expected {expected}")]
    ColumnCountMismatch {
        table: String,
        actual: usize,
        expected: usize,
    },
    #[error(
        "table '{table}' column '{column}' has type {actual_type:?} (nullable {actual_nullable}), \
         expected {expected_type:?} (nullable {expected_nullable})"
    )]
    ColumnSchemaMismatch {
        table: String,
        column: String,
        actual_type: arrow_schema::DataType,
        actual_nullable: bool,
        expected_type: arrow_schema::DataType,
        expected_nullable: bool,
    },
    #[error("table '{table}' scan batch decode failed")]
    BatchDecodeFailed { table: String },
    #[error("table '{table}' scan returned {actual} rows exceeding max_rows {requested}")]
    TooManyRows {
        table: String,
        actual: usize,
        requested: usize,
    },
    #[error("table '{table}' non-nullable column '{column}' contains nulls")]
    UnexpectedNulls { table: String, column: String },
    #[error("table '{table}' scan returned 0 rows with a non-empty next_position")]
    EmptyBatchWithNextPosition { table: String },
    #[error("table '{table}' scan returned the same position without advancing")]
    NonAdvancingPosition { table: String },
    #[error("table '{table}' batch schema alignment failed")]
    SchemaAlignmentFailed { table: String },
    #[error("branch filter projection failed")]
    BranchFilterProjection,
    #[error("missing state column {index} in guest batch")]
    MissingStateColumn { index: usize },
    #[error("state column projection failed")]
    StateColumnProjection,
    #[error("filter chunk assembly failed")]
    FilterChunkAssembly,
    #[error("filter memory reservation failed")]
    FilterMemoryReservation,
    #[error("WHERE evaluation failed")]
    WhereEvaluation,
    #[error("filtering guest batch failed")]
    FilterApply,
}

pub(in crate::runtime) fn decode_and_validate_wasm_scan_batch(
    table: &str,
    declared_columns: &[SchemaField],
    layout: &StdArc<Schema>,
    ipc: &[u8],
    requested_rows: usize,
    requested_position: Option<&[u8]>,
    next_position: Option<&[u8]>,
) -> error_stack::Result<RecordBatch, GuestScanBatchError> {
    decode_and_validate_scan_batch(
        table,
        declared_columns,
        layout,
        ipc,
        requested_rows,
        requested_position,
        next_position,
    )
}

/// Validates that `batch` matches `declared_columns` (column count, exact Arrow data types,
/// nullability, and non-null values for non-optional columns).
pub(in crate::runtime) fn validate_wasm_table_batch(
    table: &str,
    declared_columns: &[SchemaField],
    batch: &RecordBatch,
) -> error_stack::Result<(), GuestScanBatchError> {
    let schema = batch.schema();
    if schema.fields().len() != declared_columns.len() {
        return Err(Report::new(GuestScanBatchError::ColumnCountMismatch {
            table: table.to_owned(),
            actual: schema.fields().len(),
            expected: declared_columns.len(),
        }));
    }
    for ((col_field, col_array), declared) in schema
        .fields()
        .iter()
        .zip(batch.columns())
        .zip(declared_columns)
    {
        let expected_type = declared.ty.arrow_data_type();
        if col_field.data_type() != &expected_type || col_field.is_nullable() != declared.optional {
            return Err(Report::new(GuestScanBatchError::ColumnSchemaMismatch {
                table: table.to_owned(),
                column: declared.name.as_str().to_owned(),
                actual_type: col_field.data_type().clone(),
                actual_nullable: col_field.is_nullable(),
                expected_type,
                expected_nullable: declared.optional,
            }));
        }
        if !declared.optional && col_array.null_count() > 0 {
            return Err(Report::new(GuestScanBatchError::UnexpectedNulls {
                table: table.to_owned(),
                column: declared.name.as_str().to_owned(),
            }));
        }
    }
    Ok(())
}

fn decode_and_validate_scan_batch(
    table: &str,
    declared_columns: &[SchemaField],
    layout: &StdArc<Schema>,
    ipc: &[u8],
    requested_rows: usize,
    requested_position: Option<&[u8]>,
    next_position: Option<&[u8]>,
) -> error_stack::Result<RecordBatch, GuestScanBatchError> {
    let scanned = IpcMessages::ending(ipc, StreamEnding::MarkerOrEnd)
        .scan(None)
        .change_context_lazy(|| GuestScanBatchError::InvalidArrowIpc {
            table: table.to_owned(),
        })?;
    if scanned.trailing != 0 {
        return Err(Report::new(GuestScanBatchError::TrailingBytes {
            table: table.to_owned(),
        }));
    }
    if scanned.record_batches != 1 {
        return Err(Report::new(GuestScanBatchError::UnexpectedBatchCount {
            table: table.to_owned(),
            count: scanned.record_batches,
        }));
    }
    let reader = scanned
        .reader()
        .change_context_lazy(|| GuestScanBatchError::ReaderFailed {
            table: table.to_owned(),
        })?;
    let schema = reader.schema();
    if schema.fields().len() != declared_columns.len() {
        return Err(Report::new(GuestScanBatchError::ColumnCountMismatch {
            table: table.to_owned(),
            actual: schema.fields().len(),
            expected: declared_columns.len(),
        }));
    }
    for (col, declared) in schema.fields().iter().zip(declared_columns) {
        let expected_type = declared.ty.arrow_data_type();
        if col.data_type() != &expected_type || col.is_nullable() != declared.optional {
            return Err(Report::new(GuestScanBatchError::ColumnSchemaMismatch {
                table: table.to_owned(),
                column: declared.name.as_str().to_owned(),
                actual_type: col.data_type().clone(),
                actual_nullable: col.is_nullable(),
                expected_type,
                expected_nullable: declared.optional,
            }));
        }
    }
    let mut batches = reader
        .collect::<Result<Vec<_>, _>>()
        .change_context_lazy(|| GuestScanBatchError::BatchDecodeFailed {
            table: table.to_owned(),
        })?;
    if batches.len() != 1 {
        return Err(Report::new(GuestScanBatchError::UnexpectedBatchCount {
            table: table.to_owned(),
            count: batches.len(),
        }));
    }
    let batch = batches.pop().assured("length was checked to be 1");
    if batch.num_rows() > requested_rows {
        return Err(Report::new(GuestScanBatchError::TooManyRows {
            table: table.to_owned(),
            actual: batch.num_rows(),
            requested: requested_rows,
        }));
    }
    for (col_array, declared) in batch.columns().iter().zip(declared_columns) {
        if !declared.optional && col_array.null_count() > 0 {
            return Err(Report::new(GuestScanBatchError::UnexpectedNulls {
                table: table.to_owned(),
                column: declared.name.as_str().to_owned(),
            }));
        }
    }
    if let Some(next_pos) = next_position {
        if batch.num_rows() == 0 {
            return Err(Report::new(
                GuestScanBatchError::EmptyBatchWithNextPosition {
                    table: table.to_owned(),
                },
            ));
        }
        if requested_position == Some(next_pos) {
            return Err(Report::new(GuestScanBatchError::NonAdvancingPosition {
                table: table.to_owned(),
            }));
        }
    }
    RecordBatch::try_new(layout.clone(), batch.columns().to_vec()).change_context_lazy(|| {
        GuestScanBatchError::SchemaAlignmentFailed {
            table: table.to_owned(),
        }
    })
}

async fn filter_guest_batch(
    executor: &Executor,
    condition: Option<&ProcessorStateTableFilter>,
    branch_key: Option<&BranchKey>,
    batch: &RecordBatch,
) -> error_stack::Result<RecordBatch, GuestScanBatchError> {
    let Some(condition) = condition else {
        return Ok(batch.clone());
    };
    let rows = batch.num_rows();
    if rows == 0 {
        return Ok(batch.clone());
    }
    let filter = &condition.filter;
    let branch = filter
        .project_single_branch_columns(branch_key, rows)
        .change_context(GuestScanBatchError::BranchFilterProjection)?;
    let mut state = Vec::with_capacity(filter.state_columns().len());
    for &index in filter.state_columns() {
        let column = batch
            .columns()
            .get(index)
            .ok_or_else(|| Report::new(GuestScanBatchError::MissingStateColumn { index }))?;
        state.push(
            typed_array_from_arrow(column.clone())
                .change_context(GuestScanBatchError::StateColumnProjection)?,
        );
    }
    let chunk = filter
        .chunk(
            condition.partition,
            ChunkColumns {
                branch,
                state,
                key: Vec::new(),
            },
            rows,
        )
        .change_context(GuestScanBatchError::FilterChunkAssembly)?;
    let memory = executor
        .reserve(MemoryClass::Commands, chunk.bytes().max(1))
        .await
        .change_context(GuestScanBatchError::FilterMemoryReservation)?;
    let selection = chunk
        .judge(executor, memory, condition.now)
        .await
        .change_context(GuestScanBatchError::WhereEvaluation)?
        .into_matched();
    match selection {
        RowSelection::All(_) => Ok(batch.clone()),
        RowSelection::Selected(indices) if indices.is_empty() => {
            Ok(RecordBatch::new_empty(batch.schema()))
        }
        RowSelection::Selected(indices) => {
            let mut flags = vec![false; rows];
            for index in indices {
                if let Some(slot) = flags.get_mut(index) {
                    *slot = true;
                }
            }
            let mask = BooleanArray::from(flags);
            arrow_select::filter::filter_record_batch(batch, &mask)
                .change_context(GuestScanBatchError::FilterApply)
        }
    }
}

async fn judge_branch_key(
    executor: &Executor,
    condition: &ProcessorStateTableFilter,
    key: &PageKey,
) -> ReadResult<bool> {
    let branch = condition
        .filter
        .project_single_branch_columns(key.key(), 1)
        .map_err(map_processor_filter_error)?;
    let chunk = condition
        .filter
        .chunk(
            condition.partition,
            ChunkColumns {
                branch,
                state: Vec::new(),
                key: Vec::new(),
            },
            1,
        )
        .map_err(map_processor_filter_error)?;
    let memory = executor
        .reserve(MemoryClass::Commands, chunk.bytes().max(1))
        .await
        .change_context(ProcessorStatePageError::Admission)?;
    let matched = chunk
        .judge(executor, memory, condition.now)
        .await
        .map_err(map_processor_filter_error)?
        .into_matched();
    Ok(!matched.is_empty())
}

fn declared_schema_fields(layout: &Schema) -> ReadResult<Vec<SchemaField>> {
    let mut fields = Vec::with_capacity(layout.fields().len());
    for field in layout.fields() {
        let name =
            FieldName::parse(field.name()).change_context(ProcessorStatePageError::Columns)?;
        let ty = ParseAsType::of_arrow_data_type(field.data_type())
            .ok_or_else(|| Report::new(ProcessorStatePageError::Columns))?;
        fields.push(SchemaField {
            name,
            ty,
            optional: field.is_nullable(),
            sensitive: false,
        });
    }
    Ok(fields)
}

fn estimate_batch_bytes(batch: &RecordBatch) -> u64 {
    let mut total = 0_u64;
    for column in batch.columns() {
        let bytes =
            u64::try_from(column.get_array_memory_size()).assured("column memory size fits u64");
        total = nervix_primitives::expect_lint!(
            nervix::clamped_arithmetic,
            "batch byte size saturates at u64::MAX",
            total.saturating_add(bytes)
        );
    }
    total
}

fn classify_restore_failure(
    module: &WasmBranchModule,
    failure: Report<WasmGuestError>,
    revision: u64,
) -> BranchScanFailure {
    let report = module.guest_failure(failure, Some(revision));
    BranchScanFailure {
        reason: StateTableBranchFailureReason::StateRestore,
        diagnostic: format!("{report:#}"),
    }
}

fn classify_guest_failure(
    module: &WasmBranchModule,
    failure: Report<WasmGuestError>,
    revision: Option<u64>,
) -> BranchScanFailure {
    let operation = failure.current_context().operation();
    let call_error = failure.downcast_ref::<WasmGuestCallError>();
    let reason = match call_error {
        Some(
            WasmGuestCallError::FuelExhausted { .. }
            | WasmGuestCallError::MemoryLimitExceeded { .. }
            | WasmGuestCallError::TableLimitExceeded { .. }
            | WasmGuestCallError::MemoryRefused { .. }
            | WasmGuestCallError::GuestBufferTooLarge { .. },
        ) => StateTableBranchFailureReason::LimitExceeded,
        Some(WasmGuestCallError::Trap { .. }) => StateTableBranchFailureReason::Trap,
        Some(
            WasmGuestCallError::InvalidStateScanReply
            | WasmGuestCallError::InvalidStateTablesDeclaration
            | WasmGuestCallError::InvalidEmission
            | WasmGuestCallError::InvalidOffset(_)
            | WasmGuestCallError::InvalidSize(_)
            | WasmGuestCallError::InvalidBufferRange { .. }
            | WasmGuestCallError::InvalidGlobalErrorText(_),
        ) => StateTableBranchFailureReason::InvalidReply,
        Some(WasmGuestCallError::ErrorCode { .. } | WasmGuestCallError::GlobalError { .. }) => {
            match operation {
                WasmGuestOperation::Initialization => StateTableBranchFailureReason::Initialization,
                WasmGuestOperation::StateRestore => StateTableBranchFailureReason::StateRestore,
                _ => StateTableBranchFailureReason::GuestRefused,
            }
        }
        _ => match operation {
            WasmGuestOperation::Instantiation => StateTableBranchFailureReason::Instantiation,
            WasmGuestOperation::Initialization => StateTableBranchFailureReason::Initialization,
            WasmGuestOperation::StateRestore => StateTableBranchFailureReason::StateRestore,
            WasmGuestOperation::StateTableScan => StateTableBranchFailureReason::InvalidReply,
            _ => StateTableBranchFailureReason::GuestRefused,
        },
    };
    let report = module.guest_failure(failure, revision);
    BranchScanFailure {
        reason,
        diagnostic: format!("{report:#}"),
    }
}

fn admission_branch_failure(error: &Report<AdmissionError>) -> BranchScanFailure {
    BranchScanFailure {
        reason: StateTableBranchFailureReason::LimitExceeded,
        diagnostic: format!("scratch guest state-read memory admission failed: {error:#}"),
    }
}

fn execution_branch_failure(error: &Report<ExecutionError>) -> BranchScanFailure {
    BranchScanFailure {
        reason: StateTableBranchFailureReason::Deadline,
        diagnostic: format!(
            "scratch guest scan did not complete behind data-path semaphore: {error:#}"
        ),
    }
}

#[cfg(all(
    test,
    not(any(feature = "shuttle", feature = "turmoil", feature = "loom"))
))]
mod tests {
    use std::num::NonZeroU64;

    use arrow_array::{Int32Array, StringArray};
    use arrow_ipc::writer::StreamWriter;
    use arrow_schema::{DataType, Field};
    use nervix_wasm::{WasmEnvelope, WasmProcessorField, WasmProcessorSchema, WasmProcessorType};

    use super::*;

    fn test_columns() -> Vec<SchemaField> {
        vec![
            SchemaField {
                name: FieldName::parse("entry_id").assured("valid field name"),
                ty: ParseAsType::U64,
                optional: false,
                sensitive: false,
            },
            SchemaField {
                name: FieldName::parse("value").assured("valid field name"),
                ty: ParseAsType::I32,
                optional: false,
                sensitive: false,
            },
            SchemaField {
                name: FieldName::parse("secret_tag").assured("valid field name"),
                ty: ParseAsType::String,
                optional: true,
                sensitive: true,
            },
        ]
    }

    fn test_layout(columns: &[SchemaField]) -> StdArc<Schema> {
        StdArc::new(Schema::new(
            columns
                .iter()
                .map(|field| {
                    Field::new(
                        field.name.as_str(),
                        field.ty.arrow_data_type(),
                        field.optional,
                    )
                })
                .collect::<Vec<_>>(),
        ))
    }

    fn encode_batch(batch: &RecordBatch) -> Vec<u8> {
        let mut bytes = Vec::new();
        {
            let mut writer = StreamWriter::try_new(&mut bytes, &batch.schema())
                .assured("test batch IPC writer opens");
            writer.write(batch).assured("test batch writes");
            writer.finish().assured("test batch finishes");
        }
        bytes
    }

    #[test]
    fn checked_guest_batch_accepts_valid_and_refuses_schema_or_position_violations() {
        let columns = test_columns();
        let layout = test_layout(&columns);
        let valid = RecordBatch::try_new(
            layout.clone(),
            vec![
                StdArc::new(UInt64Array::from(vec![1_u64, 2_u64])),
                StdArc::new(Int32Array::from(vec![10, 20])),
                StdArc::new(StringArray::from(vec![Some("s1"), None])),
            ],
        )
        .assured("valid batch");
        let valid_ipc = encode_batch(&valid);

        let decoded = decode_and_validate_scan_batch(
            "entries",
            &columns,
            &layout,
            &valid_ipc,
            4,
            None,
            Some(&[0, 0, 0, 0, 0, 0, 0, 2]),
        )
        .assured("valid guest scan batch decodes");
        assert_eq!(decoded.num_rows(), 2);

        // Exceeds requested max_rows
        assert!(
            decode_and_validate_scan_batch("entries", &columns, &layout, &valid_ipc, 1, None, None)
                .is_err(),
            "batch exceeding max_rows must be refused"
        );

        // Non-advancing position
        let pos = [0_u8, 0, 0, 0, 0, 0, 0, 2];
        assert!(
            decode_and_validate_scan_batch(
                "entries",
                &columns,
                &layout,
                &valid_ipc,
                4,
                Some(&pos),
                Some(&pos),
            )
            .is_err(),
            "non-advancing next_position must be refused"
        );

        // Trailing bytes after IPC stream
        let mut trailing = valid_ipc.clone();
        trailing.extend_from_slice(&[0xff, 0xaa]);
        assert!(
            decode_and_validate_scan_batch("entries", &columns, &layout, &trailing, 4, None, None)
                .is_err(),
            "trailing bytes must be refused"
        );

        // Empty batch with non-empty next_position
        let empty = RecordBatch::new_empty(layout.clone());
        let empty_ipc = encode_batch(&empty);
        assert!(
            decode_and_validate_scan_batch(
                "entries",
                &columns,
                &layout,
                &empty_ipc,
                4,
                None,
                Some(&[1])
            )
            .is_err(),
            "0 rows with non-empty next_position must be refused"
        );
        assert!(
            decode_and_validate_scan_batch("entries", &columns, &layout, &empty_ipc, 4, None, None)
                .is_ok(),
            "0 rows with None next_position is valid end-of-table"
        );

        // Wrong column type (I64 instead of I32)
        let wrong_type_schema = StdArc::new(Schema::new(vec![
            Field::new("entry_id", DataType::UInt64, false),
            Field::new("value", DataType::Int64, false),
            Field::new("secret_tag", DataType::Utf8, true),
        ]));
        let wrong_type_batch = RecordBatch::try_new(
            wrong_type_schema,
            vec![
                StdArc::new(UInt64Array::from(vec![1_u64])),
                StdArc::new(arrow_array::Int64Array::from(vec![10_i64])),
                StdArc::new(StringArray::from(vec![Some("s1")])),
            ],
        )
        .assured("wrong type batch");
        assert!(
            decode_and_validate_scan_batch(
                "entries",
                &columns,
                &layout,
                &encode_batch(&wrong_type_batch),
                4,
                None,
                None,
            )
            .is_err(),
            "type mismatch must be refused"
        );

        // Wrong nullability (nullable=true for non-optional value column)
        let wrong_null_schema = StdArc::new(Schema::new(vec![
            Field::new("entry_id", DataType::UInt64, false),
            Field::new("value", DataType::Int32, true),
            Field::new("secret_tag", DataType::Utf8, true),
        ]));
        let wrong_null_batch = RecordBatch::try_new(
            wrong_null_schema,
            vec![
                StdArc::new(UInt64Array::from(vec![1_u64])),
                StdArc::new(Int32Array::from(vec![Some(10)])),
                StdArc::new(StringArray::from(vec![Some("s1")])),
            ],
        )
        .assured("wrong nullability batch");
        assert!(
            decode_and_validate_scan_batch(
                "entries",
                &columns,
                &layout,
                &encode_batch(&wrong_null_batch),
                4,
                None,
                None,
            )
            .is_err(),
            "nullability mismatch must be refused"
        );

        // Wrong column count
        let short_schema = StdArc::new(Schema::new(vec![Field::new(
            "entry_id",
            DataType::UInt64,
            false,
        )]));
        let short_batch = RecordBatch::try_new(
            short_schema,
            vec![StdArc::new(UInt64Array::from(vec![1_u64]))],
        )
        .assured("short batch");
        assert!(
            decode_and_validate_scan_batch(
                "entries",
                &columns,
                &layout,
                &encode_batch(&short_batch),
                4,
                None,
                None,
            )
            .is_err(),
            "column count mismatch must be refused"
        );
    }

    #[test]
    fn bolero_malformed_guest_scan_batches_fail_typed() {
        let columns = test_columns();
        let layout = test_layout(&columns);
        bolero::check!()
            .with_iterations(256)
            .with_max_len(4096)
            .for_each(|bytes: &[u8]| {
                for next_position in [None, Some(&[1_u8][..])] {
                    if let Ok(batch) = decode_and_validate_scan_batch(
                        "entries",
                        &columns,
                        &layout,
                        bytes,
                        16,
                        None,
                        next_position,
                    ) {
                        assert_eq!(batch.num_columns(), columns.len());
                        assert!(batch.num_rows() <= 16);
                        if next_position.is_some() {
                            assert!(batch.num_rows() > 0);
                        }
                        for (col, declared) in batch.columns().iter().zip(&columns) {
                            assert_eq!(col.data_type(), &declared.ty.arrow_data_type());
                            if !declared.optional {
                                assert_eq!(col.null_count(), 0);
                            }
                        }
                    }
                }
            });
    }

    /// Benchmarks guest state-table scanning cost per row for small (5 rows) and large (2,000
    /// rows) tables, and live `process_batch` callback latency with and without a concurrent
    /// scratch guest scan on another task.
    #[test]
    #[ignore = "explicit local benchmark for State Tables 07"]
    fn wasm_guest_state_table_scan_cost() {
        use nervix_primitives::sync::atomic::{AtomicBool, Ordering};

        let wasm_path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(
            "examples/wasm-processors/rust-guest/target/wasm32-unknown-unknown/release/\
             nervix_wasm_processor_rust_guest.wasm",
        );
        let wasm_bytes = std::fs::read(&wasm_path).assured("rust-guest wasm must be built first");
        let runtime = nervix_primitives::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .assured("benchmark runtime");
        runtime.block_on(async move {
            let executor = Executor::default();
            let engine = nervix_wasm::WasmRuntime::new(nervix_wasm::WasmRuntimeConfig::default())
                .assured("wasm engine initializes");
            let compiled = Arc::new(
                engine
                    .compile_processor(&executor, &wasm_bytes)
                    .await
                    .assured("rust-guest compiles"),
            );
            let limits = WasmProcessorLimits {
                max_fuel: NonZeroU64::new(500_000_000).assured("nonzero fuel"),
                max_memory_bytes: NonZeroU64::new(64 * 1024 * 1024).assured("nonzero mem"),
                max_table_elements: 4096,
            };
            let input_schema = WasmProcessorSchema {
                name: "in_schema".to_string(),
                fields: vec![
                    WasmProcessorField {
                        name: "value".to_string(),
                        ty: WasmProcessorType::I32,
                        optional: false,
                        sensitive: false,
                    },
                    WasmProcessorField {
                        name: "secret_tag".to_string(),
                        ty: WasmProcessorType::String,
                        optional: true,
                        sensitive: true,
                    },
                ],
            };
            let output_schema = WasmProcessorSchema {
                name: "out_relay".to_string(),
                fields: vec![WasmProcessorField {
                    name: "value".to_string(),
                    ty: WasmProcessorType::I32,
                    optional: false,
                    sensitive: false,
                }],
            };
            let init = WasmBranchInit {
                domain_name: "bench".to_string(),
                domain_type: "unpaced".to_string(),
                branch_key: None,
                input_schema,
                output_schemas: vec![output_schema],
            };
            let ctx = WasmExecutionContext::new(Timestamp::from_unix_nanos(1_000));
            let arrow_in_schema = StdArc::new(Schema::new(vec![
                Field::new("value", DataType::Int32, false),
                Field::new("secret_tag", DataType::Utf8, true),
            ]));

            let make_input_envelope = |values: &[i32]| -> WasmEnvelope {
                let tags: Vec<Option<&str>> = values.iter().map(|_| Some("secret")).collect();
                let batch = RecordBatch::try_new(
                    arrow_in_schema.clone(),
                    vec![
                        StdArc::new(Int32Array::from(values.to_vec())),
                        StdArc::new(StringArray::from(tags)),
                    ],
                )
                .assured("input batch");
                let ipc = encode_batch(&batch);
                let mut sidecar = nervix_wasm::WasmAckSidecar::default();
                for (i, _) in values.iter().enumerate() {
                    sidecar.rows.push(nervix_wasm::WasmOutputRow {
                        tokens: vec![nervix_wasm::WasmAckToken(
                            u64::try_from(i + 1).assured("row index fits u64"),
                        )],
                        source_token: None,
                    });
                }
                WasmEnvelope::input(ipc, sidecar)
            };

            let columns = test_columns();
            let layout = test_layout(&columns);

            // 1. Small table (5 rows) and Large table (2,000 rows) scan cost per row.
            for (label, row_count, iterations) in [
                ("small_5", 5_usize, 50_usize),
                ("large_2000", 2_000_usize, 10_usize),
            ] {
                let mut guest = compiled
                    .instantiate_branch(&executor, limits, init.clone(), ctx, None)
                    .await
                    .assured("live guest instantiates");
                let vals: Vec<i32> = (1..=i32::try_from(row_count).assured("fits i32")).collect();
                let env = make_input_envelope(&vals);
                let _emitted = guest
                    .process_envelope_in_context(&env, ctx)
                    .await
                    .assured("live guest processes rows");
                let saved = guest
                    .save_state_in_context(ctx)
                    .await
                    .assured("live guest saves state");

                let start = Instant::now();
                let mut total_rows_scanned = 0_usize;
                for _ in 0..iterations {
                    let mut scratch = compiled
                        .instantiate_branch(&executor, limits, init.clone(), ctx, Some(&saved))
                        .await
                        .assured("scratch instantiates");
                    let mut pos: Option<Vec<u8>> = None;
                    loop {
                        let reply = scratch
                            .scan_state_table_in_context(
                                &WasmStateScanRequest {
                                    table: "entries".to_string(),
                                    position: pos.clone(),
                                    max_rows: 256,
                                },
                                ctx,
                            )
                            .await
                            .assured("scan succeeds");
                        let batch = decode_and_validate_scan_batch(
                            "entries",
                            &columns,
                            &layout,
                            &reply.arrow_ipc_batch,
                            256,
                            pos.as_deref(),
                            reply.next_position.as_deref(),
                        )
                        .assured("batch validates");
                        total_rows_scanned += batch.num_rows();
                        match reply.next_position {
                            Some(next) => pos = Some(next),
                            None => break,
                        }
                    }
                }
                let elapsed = start.elapsed();
                let iterations_f64 = f64::from(u32::try_from(iterations).assured("fits u32"));
                let rows_f64 = f64::from(u32::try_from(total_rows_scanned).assured("fits u32"));
                let per_scan_us = elapsed.as_secs_f64() * 1e6 / iterations_f64;
                let per_row_ns = elapsed.as_secs_f64() * 1e9 / rows_f64;
                eprintln!(
                    "BENCH scan {label}: iterations={iterations} rows_per_scan={row_count} \
                     total_rows={total_rows_scanned} avg_scan_us={per_scan_us:.1} \
                     avg_ns_per_row={per_row_ns:.1}"
                );
            }

            // 2. Callback latency with and without a concurrent scratch scan.
            let mut live = compiled
                .instantiate_branch(&executor, limits, init.clone(), ctx, None)
                .await
                .assured("live guest instantiates");
            let seed_vals: Vec<i32> = (1..=500).collect();
            let _emitted = live
                .process_envelope_in_context(&make_input_envelope(&seed_vals), ctx)
                .await
                .assured("seed batch");
            let saved = Arc::new(live.save_state_in_context(ctx).await.assured("seed save"));
            let single_env = make_input_envelope(&[42]);
            let callbacks = 200_usize;

            let baseline_start = Instant::now();
            for _ in 0..callbacks {
                let _emitted = live
                    .process_envelope_in_context(&single_env, ctx)
                    .await
                    .assured("baseline callback");
            }
            let callbacks_f64 = f64::from(u32::try_from(callbacks).assured("fits u32"));
            let baseline_us = baseline_start.elapsed().as_secs_f64() * 1e6 / callbacks_f64;

            let stop = Arc::new(AtomicBool::new(false));
            let stop_reader = Arc::clone(&stop);
            let compiled_reader = Arc::clone(&compiled);
            let executor_reader = executor.clone();
            let init_reader = init.clone();
            let saved_reader = Arc::clone(&saved);
            let reader_task = nervix_primitives::task::spawn(async move {
                let mut scans = 0_usize;
                while !stop_reader.load(Ordering::Relaxed) {
                    let mut scratch = compiled_reader
                        .instantiate_branch(
                            &executor_reader,
                            limits,
                            init_reader.clone(),
                            ctx,
                            Some(saved_reader.as_slice()),
                        )
                        .await
                        .assured("concurrent scratch instantiates");
                    let mut pos: Option<Vec<u8>> = None;
                    loop {
                        let reply = scratch
                            .scan_state_table_in_context(
                                &WasmStateScanRequest {
                                    table: "entries".to_string(),
                                    position: pos.clone(),
                                    max_rows: 128,
                                },
                                ctx,
                            )
                            .await
                            .assured("concurrent scan succeeds");
                        match reply.next_position {
                            Some(next) => pos = Some(next),
                            None => break,
                        }
                    }
                    scans += 1;
                }
                scans
            });

            let concurrent_start = Instant::now();
            for _ in 0..callbacks {
                let _emitted = live
                    .process_envelope_in_context(&single_env, ctx)
                    .await
                    .assured("concurrent callback");
            }
            let concurrent_us = concurrent_start.elapsed().as_secs_f64() * 1e6 / callbacks_f64;
            stop.store(true, Ordering::Relaxed);
            let completed_scans = reader_task.await.assured("reader task joins");
            eprintln!(
                "BENCH callback_latency: callbacks={callbacks} baseline_us={baseline_us:.1} \
                 concurrent_us={concurrent_us:.1} concurrent_scans_completed={completed_scans}"
            );
        });
    }
}
