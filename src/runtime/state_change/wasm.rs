//! One page of a change of a WASM processor's guest-declared state table, and the uninterrupted
//! scan-filter-change-save step run on each live branch instance between callbacks.
//!
//! Layer: data plane.
//! - **Owns.** Locating a page's WASM processor branches, handing each branch its state-table
//!   change command, and executing the uninterrupted scan -> VM filter -> (`SET` + schema
//!   validation) -> guest change export -> save/publish sequence on the live branch instance
//!   behind `CpuSemaphore::DataPath` without refusing input or discarding `REQUIRED WAIT` work.
//! - **Depends on.** The unit's supervisor and branch tasks through their commands, the condition's
//!   judgement, the compiled `SET` list, the WASM host exports, and the live guest save/trap path.
//! - **Must not know.** How the page's branches were chosen, who asked for the change, or how the
//!   report travels.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::ops::Range;

use arrow_array::{BooleanArray, RecordBatch};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::Schema;
use error_stack::Report;
use futures_util::{StreamExt as _, stream::FuturesUnordered};
use meticulous::ResultExt as _;
use nervix_branches::BranchLifetime;
#[cfg(not(any(feature = "shuttle", feature = "turmoil")))]
use nervix_execution::{CpuSemaphore, DataKind};
use nervix_execution::{Executor, MemoryClass};
use nervix_models::{
    FieldName, MessageErrorClass, ModelKind, ModelName, RelayName, ResourceName, SchemaField,
    StateChangeFailure, Timestamp, WasmProcessorLimits, WasmRejectedStatePolicy,
};
use nervix_primitives::sync::{Arc, CancellationToken, StdArc, mpsc, oneshot};
use nervix_vm::{RowSelection, TypedArray};
use nervix_wasm::{
    WasmExecutionContext, WasmGuestCallError, WasmGuestError, WasmGuestReportExt as _,
    WasmStateChangeReply, WasmStateDeleteRequest, WasmStateScanReply, WasmStateScanRequest,
    WasmStateUpdateRequest,
};

use super::{
    RecordChange, StateChangeUnit,
    branch::{BranchStateChange, ChangeEnd, WasmBranchStateChange, change_ticket},
    judge::{BranchVerdict, NumberedRows, RowsToJudge, UnitCondition},
    lookup::{BranchLookup, StatePlace, UnitBranch},
    moves::VisitedKeys,
    page::{ChangePage, PageCut},
    record_update::RecordUpdate,
};
use crate::runtime::{
    BranchKey, BranchRuntime, ProcessorUnitRead, RelayProcessorOutputsNode,
    ReplicatedWasmProcessorState, WasmAckMap, WasmCompiledBranchProcessor,
    WasmGuestStateResetFence, WasmLiveInstance,
    entity_gate::NodeQuiesceWorkGuard,
    processor_branch_task::ProcessorBranchCommand,
    processor_partition_moves::ProcessorBranchSlot,
    state_row_update::ReadColumns,
    state_table_filter::{
        ChunkColumns, CompiledStateTableFilter, STATE_TABLE_FILTER_CHUNK_ROWS,
        StateTableFilterError, project_single_branch_columns, typed_array_from_arrow,
    },
    state_table_read::wasm::{decode_and_validate_wasm_scan_batch, validate_wasm_table_batch},
    wasm_checkpoint::{WasmCallbackReporting, save_wasm_callback},
    wasm_processor::{WasmInstanceContext, ensure_wasm_processor_instance},
};

/// A change of one guest-declared state table across one unit of a WASM processor.
pub(super) struct WasmStateChange<'a> {
    pub(super) unit: &'a StateChangeUnit,
    pub(super) visited: VisitedKeys,
    pub(super) reads: &'a mpsc::Sender<ProcessorUnitRead>,
    pub(super) table: &'a FieldName,
    pub(super) columns: &'a Arc<Vec<SchemaField>>,
    pub(super) condition: Option<&'a UnitCondition>,
    pub(super) change: &'a RecordChange,
    pub(super) stop: &'a CancellationToken,
}

struct FoundBranch {
    position: usize,
    slot: Arc<ProcessorBranchSlot>,
    lifetime: BranchLifetime,
}

struct ChangedBranch {
    found: FoundBranch,
    end: ChangeEnd<Result<u64, StateChangeFailure>>,
}

struct BranchesAsRows<'a> {
    page: &'a ChangePage,
    positions: Vec<usize>,
    numbered: NumberedRows,
}

impl RowsToJudge for BranchesAsRows<'_> {
    fn numbered(&self) -> &NumberedRows {
        &self.numbered
    }

    fn key(&self, branch: usize) -> Option<&BranchKey> {
        self.page.key(self.positions[branch]).as_ref()
    }

    fn state_columns(
        &self,
        _filter: &CompiledStateTableFilter,
        _rows: Range<usize>,
    ) -> error_stack::Result<Vec<TypedArray>, StateTableFilterError> {
        Ok(Vec::new())
    }
}

impl WasmStateChange<'_> {
    /// Changes every open branch of `page`, each of them once.
    pub(super) async fn change(&self, page: &mut ChangePage) -> Result<(), PageCut> {
        let condition = match self.condition {
            Some(condition) if condition.reads_only_the_branch() => {
                self.settle_unselected_branches(condition, page).await?;
                None
            }
            condition => condition,
        };
        let positions = page.open().collect::<Vec<_>>();
        let places = self.locate(page, &positions).await?;
        let mut found = Vec::with_capacity(positions.len());
        for (position, place) in positions.into_iter().zip(places) {
            match place {
                StatePlace::Here {
                    state: UnitBranch::Running { slot, lifetime },
                    own,
                } => {
                    if own {
                        page.has_own_rows(position);
                    }
                    found.push(FoundBranch {
                        position,
                        slot,
                        lifetime,
                    });
                }
                StatePlace::Here {
                    state: UnitBranch::Unattended,
                    ..
                } => {
                    page.failed(position, StateChangeFailure::Interrupted);
                }
                StatePlace::Absent => page.absent(position),
                StatePlace::Elsewhere => page.elsewhere(position),
            }
        }
        let mut missed = Vec::new();
        self.apply_branches(found, condition, page, &mut missed)
            .await?;
        self.settle_missed(missed, page).await
    }

    async fn settle_unselected_branches(
        &self,
        condition: &UnitCondition,
        page: &mut ChangePage,
    ) -> Result<(), PageCut> {
        let positions = page.open().collect::<Vec<_>>();
        let rows = BranchesAsRows {
            page,
            numbered: NumberedRows::of(positions.iter().map(|_| 1)),
            positions,
        };
        let judged = self.unit.judge(condition, &rows, self.stop).await?;
        let BranchesAsRows {
            positions,
            numbered,
            ..
        } = rows;
        for (branch, position) in positions.into_iter().enumerate() {
            let verdict = judged.of_branch(&numbered, branch);
            if let BranchVerdict::Decided { matched, .. } = &verdict
                && matched.count_set_bits() > 0
            {
                continue;
            }
            if self.visited.counted(page.key(position)) {
                page.elsewhere(position);
                continue;
            }
            match verdict {
                BranchVerdict::Decided { .. } => page.changed(position, 0),
                BranchVerdict::Failed(failure) => page.failed(position, failure),
            }
        }
        Ok(())
    }

    async fn locate(
        &self,
        page: &ChangePage,
        positions: &[usize],
    ) -> Result<Vec<StatePlace<UnitBranch>>, PageCut> {
        if positions.is_empty() {
            return Ok(Vec::new());
        }
        let (response, located) = oneshot::channel();
        let keys = positions.iter().map(|position| page.key(*position).clone());
        let lookup = BranchLookup::new(self.visited.clone(), keys, response);
        let answered = async {
            if self
                .reads
                .send(ProcessorUnitRead::LocateBranches(lookup))
                .await
                .is_err()
            {
                return None;
            }
            located.await.ok()
        };
        match self.unit.until(answered, self.stop).await? {
            Some(located) => Ok(located),
            None => Err(self.unit.cut(self.stop).await),
        }
    }

    async fn apply_branches(
        &self,
        branches: Vec<FoundBranch>,
        condition: Option<&UnitCondition>,
        page: &mut ChangePage,
        missed: &mut Vec<FoundBranch>,
    ) -> Result<(), PageCut> {
        if branches.is_empty() {
            return Ok(());
        }
        let work = self.unit.admit(self.stop).await?;
        let mut waiting = branches
            .into_iter()
            .map(|found| self.change_one(found, condition, Arc::clone(&work)))
            .collect::<FuturesUnordered<_>>();
        drop(work);
        let mut cut = false;
        while let Some(ChangedBranch { found, end }) = waiting.next().await {
            nervix_primitives::task::consume_budget().await;
            match end {
                ChangeEnd::Applied(Ok(rows)) => page.changed(found.position, rows),
                ChangeEnd::Applied(Err(failure)) => page.failed(found.position, failure),
                ChangeEnd::Withdrawn => cut = true,
                ChangeEnd::NotBegun => missed.push(found),
                ChangeEnd::Interrupted => {
                    page.failed(found.position, StateChangeFailure::Interrupted);
                }
            }
        }
        if cut {
            return Err(self.unit.cut(self.stop).await);
        }
        Ok(())
    }

    async fn change_one(
        &self,
        found: FoundBranch,
        condition: Option<&UnitCondition>,
        work: Arc<NodeQuiesceWorkGuard>,
    ) -> ChangedBranch {
        let (ticket, awaited) = change_ticket();
        let request = WasmBranchStateChange {
            table: self.table.clone(),
            columns: Arc::clone(self.columns),
            condition: condition.cloned(),
            change: self.change.clone(),
        };
        self.ask(
            &found,
            BranchStateChange::ChangeWasmTable {
                work,
                request,
                ticket,
            },
        )
        .await;
        ChangedBranch {
            found,
            end: awaited.end(self.stop).await,
        }
    }

    async fn ask(&self, found: &FoundBranch, change: BranchStateChange) {
        let Some(task) = found.slot.live() else {
            return;
        };
        let change = ProcessorBranchCommand::ChangeState(Box::new(change));
        nervix_primitives::select! {
            biased;
            () = self.stop.cancelled() => {}
            _sent = task.commands.send(change) => {}
        }
    }

    async fn settle_missed(
        &self,
        missed: Vec<FoundBranch>,
        page: &mut ChangePage,
    ) -> Result<(), PageCut> {
        if missed.is_empty() {
            return Ok(());
        }
        let positions = missed
            .iter()
            .map(|found| found.position)
            .collect::<Vec<_>>();
        let places = self.locate(page, &positions).await?;
        for (found, place) in missed.into_iter().zip(places) {
            match place {
                StatePlace::Here {
                    state: UnitBranch::Running { lifetime, .. },
                    ..
                } if lifetime == found.lifetime => {
                    page.failed(found.position, StateChangeFailure::Interrupted);
                }
                StatePlace::Here {
                    state: UnitBranch::Unattended,
                    ..
                } => {
                    page.failed(found.position, StateChangeFailure::Interrupted);
                }
                StatePlace::Here {
                    state: UnitBranch::Running { .. },
                    ..
                }
                | StatePlace::Absent => page.absent(found.position),
                StatePlace::Elsewhere => page.elsewhere(found.position),
            }
        }
        Ok(())
    }
}

/// Everything the live WASM processor branch passes to [`apply_wasm_state_change`].
pub(in crate::runtime) struct WasmBranchChangeContext<'a> {
    pub(in crate::runtime) branch: &'a mut BranchRuntime,
    pub(in crate::runtime) node_kind: ModelKind,
    pub(in crate::runtime) processor: &'a ModelName,
    pub(in crate::runtime) input_relays: &'a [RelayName],
    pub(in crate::runtime) output_routes: &'a RelayProcessorOutputsNode,
    pub(in crate::runtime) resource: &'a ResourceName,
    pub(in crate::runtime) resource_version: u64,
    pub(in crate::runtime) file: &'a str,
    pub(in crate::runtime) limits: WasmProcessorLimits,
    pub(in crate::runtime) rejected_state_policy: WasmRejectedStatePolicy,
    pub(in crate::runtime) replicated_state: &'a ReplicatedWasmProcessorState,
    pub(in crate::runtime) lifetime: BranchLifetime,
    pub(in crate::runtime) state_reset: &'a WasmGuestStateResetFence,
    pub(in crate::runtime) now: Timestamp,
}

/// Executes one uninterrupted guest state-table change on the live WASM branch instance between
/// two callbacks: scan -> VM filter -> (for UPDATE: `SET` + schema validation) -> guest change
/// export -> save and publish.
pub(in crate::runtime) async fn apply_wasm_state_change(
    context: WasmBranchChangeContext<'_>,
    compiled: &mut Option<WasmCompiledBranchProcessor>,
    instance: &mut Option<Box<WasmLiveInstance>>,
    ack_map: &mut WasmAckMap,
    request: WasmBranchStateChange,
) -> Result<u64, StateChangeFailure> {
    if !matches!(context.state_reset, WasmGuestStateResetFence::Open) {
        return Err(StateChangeFailure::Interrupted);
    }
    if let Err(error) = context.branch.refresh_domain_routing() {
        tracing::warn!(
            processor = %context.processor,
            error = %format_args!("{error:#}"),
            "failed to refresh domain routing before WASM guest state change"
        );
        return Err(StateChangeFailure::GuestFailed);
    }
    ensure_live_instance(&context, compiled, instance).await?;

    let layout = StdArc::new(SchemaField::arrow_schema(&request.columns));
    let matched = scan_and_filter_live(&context, instance, ack_map, &request, &layout).await?;
    if matched.is_empty() {
        return Ok(0);
    }
    let current_batch = concat_matched_batches(&layout, &matched)?;
    if current_batch.num_rows() == 0 {
        return Ok(0);
    }

    let reply = invoke_guest_change(
        &context,
        instance,
        ack_map,
        &request,
        &layout,
        &current_batch,
    )
    .await?;

    match reply {
        WasmStateChangeReply::Refused { .. } => Err(StateChangeFailure::GuestRefused),
        WasmStateChangeReply::Changed { rows_changed } => {
            save_after_change(&context, instance, ack_map).await?;
            Ok(rows_changed)
        }
    }
}

async fn ensure_live_instance(
    context: &WasmBranchChangeContext<'_>,
    compiled: &mut Option<WasmCompiledBranchProcessor>,
    instance: &mut Option<Box<WasmLiveInstance>>,
) -> Result<(), StateChangeFailure> {
    if instance.is_some() {
        return Ok(());
    }
    let Some(guest_input_relay) = context.input_relays.first() else {
        return Err(StateChangeFailure::GuestFailed);
    };
    let input_schema = match context.branch.relay_schema(guest_input_relay) {
        Ok(schema) => schema,
        Err(error) => {
            tracing::warn!(
                processor = %context.processor,
                relay = %guest_input_relay,
                error = %format_args!("{error:#}"),
                "failed to resolve input relay schema for WASM guest state change"
            );
            return Err(StateChangeFailure::GuestFailed);
        }
    };
    let mut output_schemas = Vec::with_capacity(context.output_routes.routes.len());
    for route in &context.output_routes.routes {
        let schema = match context.branch.relay_schema(&route.relay) {
            Ok(schema) => schema,
            Err(error) => {
                tracing::warn!(
                    processor = %context.processor,
                    relay = %route.relay,
                    error = %format_args!("{error:#}"),
                    "failed to resolve output relay schema for WASM guest state change"
                );
                return Err(StateChangeFailure::GuestFailed);
            }
        };
        output_schemas.push((route.relay.clone(), schema));
    }
    let ensured = ensure_wasm_processor_instance(
        WasmInstanceContext {
            branch: context.branch,
            processor: context.processor,
            resource: context.resource,
            resource_version: context.resource_version,
            file: context.file,
            limits: context.limits,
            rejected_state_policy: context.rejected_state_policy,
            guest_input_relay,
            input_schema: &input_schema,
            output_schemas: &output_schemas,
            replicated_state: context.replicated_state,
            lifetime: context.lifetime,
            execution_now: context.now,
        },
        compiled,
        instance,
    )
    .await;
    match ensured {
        Ok(()) => Ok(()),
        Err(error) => {
            let limit_exceeded = matches!(
                error.downcast_ref::<WasmGuestCallError>(),
                Some(
                    WasmGuestCallError::FuelExhausted { .. }
                        | WasmGuestCallError::MemoryLimitExceeded { .. }
                        | WasmGuestCallError::TableLimitExceeded { .. }
                        | WasmGuestCallError::MemoryRefused { .. }
                )
            );
            if limit_exceeded {
                Err(StateChangeFailure::GuestLimitExceeded)
            } else {
                Err(StateChangeFailure::GuestFailed)
            }
        }
    }
}

async fn scan_and_filter_live(
    context: &WasmBranchChangeContext<'_>,
    instance: &mut Option<Box<WasmLiveInstance>>,
    ack_map: &mut WasmAckMap,
    request: &WasmBranchStateChange,
    layout: &StdArc<Schema>,
) -> Result<Vec<RecordBatch>, StateChangeFailure> {
    let max_rows =
        u32::try_from(STATE_TABLE_FILTER_CHUNK_ROWS).assured("filter chunk size fits u32");
    let mut position: Option<Vec<u8>> = None;
    let mut matched = Vec::new();
    let table = request.table.as_str().to_owned();
    let execution_context = WasmExecutionContext::new(context.now);

    loop {
        nervix_primitives::task::consume_budget().await;
        let scan_request = WasmStateScanRequest {
            table: table.clone(),
            position: position.clone(),
            max_rows,
        };
        let reply = run_guest_behind_data_path(
            &context.branch.executor,
            instance,
            GuestStep::Scan(scan_request),
            execution_context,
        )
        .await;
        let reply: WasmStateScanReply = match reply {
            Ok(GuestStepReply::Scan(reply)) => reply,
            Ok(GuestStepReply::Change(_)) => return Err(StateChangeFailure::GuestFailed),
            Err(error) => {
                let failure = handle_live_guest_fault(context, instance, ack_map, error).await;
                return Err(failure);
            }
        };
        let batch = decode_and_validate_wasm_scan_batch(
            &table,
            &request.columns,
            layout,
            &reply.arrow_ipc_batch,
            STATE_TABLE_FILTER_CHUNK_ROWS,
            position.as_deref(),
            reply.next_position.as_deref(),
        )
        .map_err(|_| StateChangeFailure::GuestInvalidReply)?;
        let filtered = filter_scanned_batch(
            &context.branch.executor,
            request.condition.as_ref(),
            context.branch.key.as_ref(),
            &batch,
        )
        .await?;
        if filtered.num_rows() > 0 {
            matched.push(filtered);
        }
        match reply.next_position {
            Some(next) => position = Some(next),
            None => break,
        }
    }
    Ok(matched)
}

async fn filter_scanned_batch(
    executor: &Executor,
    condition: Option<&UnitCondition>,
    branch_key: Option<&BranchKey>,
    batch: &RecordBatch,
) -> Result<RecordBatch, StateChangeFailure> {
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
        .map_err(|_| StateChangeFailure::ConditionFailed)?;
    let mut state = Vec::with_capacity(filter.state_columns().len());
    for &index in filter.state_columns() {
        let column = batch
            .columns()
            .get(index)
            .ok_or(StateChangeFailure::ConditionFailed)?;
        state.push(
            typed_array_from_arrow(column.clone())
                .map_err(|_| StateChangeFailure::ConditionFailed)?,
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
        .map_err(|_| StateChangeFailure::ConditionFailed)?;
    let memory = executor
        .reserve(MemoryClass::Commands, chunk.bytes().max(1))
        .await
        .map_err(|_| StateChangeFailure::RowsTooLarge)?;
    let judged = chunk
        .judge(executor, memory, condition.now)
        .await
        .map_err(|_| StateChangeFailure::ConditionFailed)?;
    if judged.failed().next().is_some() {
        return Err(StateChangeFailure::ConditionFailed);
    }
    match judged.into_matched() {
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
                .map_err(|_| StateChangeFailure::ConditionFailed)
        }
    }
}

fn concat_matched_batches(
    layout: &StdArc<Schema>,
    batches: &[RecordBatch],
) -> Result<RecordBatch, StateChangeFailure> {
    if batches.len() == 1 {
        return Ok(batches[0].clone());
    }
    arrow_select::concat::concat_batches(layout, batches)
        .map_err(|_| StateChangeFailure::GuestInvalidReply)
}

async fn invoke_guest_change(
    context: &WasmBranchChangeContext<'_>,
    instance: &mut Option<Box<WasmLiveInstance>>,
    ack_map: &mut WasmAckMap,
    request: &WasmBranchStateChange,
    layout: &StdArc<Schema>,
    current_batch: &RecordBatch,
) -> Result<WasmStateChangeReply, StateChangeFailure> {
    let table = request.table.as_str().to_owned();
    let current_ipc = encode_record_batch_ipc(current_batch)?;
    let execution_context = WasmExecutionContext::new(context.now);
    let result = match &request.change {
        RecordChange::Drop => {
            let delete_request = WasmStateDeleteRequest {
                table,
                arrow_ipc_batch: current_ipc,
            };
            run_guest_behind_data_path(
                &context.branch.executor,
                instance,
                GuestStep::Delete(delete_request),
                execution_context,
            )
            .await
        }
        RecordChange::Update(update) => {
            let new_batch = build_updated_batch(
                &context.branch.executor,
                context.branch.key.as_ref(),
                update,
                &request.columns,
                layout,
                &table,
                current_batch,
            )
            .await?;
            let new_ipc = encode_record_batch_ipc(&new_batch)?;
            let update_request = WasmStateUpdateRequest {
                table,
                current_arrow_ipc_batch: current_ipc,
                new_arrow_ipc_batch: new_ipc,
            };
            run_guest_behind_data_path(
                &context.branch.executor,
                instance,
                GuestStep::Update(update_request),
                execution_context,
            )
            .await
        }
    };
    match result {
        Ok(GuestStepReply::Change(reply)) => Ok(reply),
        Ok(GuestStepReply::Scan(_)) => Err(StateChangeFailure::GuestFailed),
        Err(error) => {
            let failure = handle_live_guest_fault(context, instance, ack_map, error).await;
            Err(failure)
        }
    }
}

async fn build_updated_batch(
    executor: &Executor,
    branch_key: Option<&BranchKey>,
    update: &RecordUpdate,
    declared_columns: &[SchemaField],
    layout: &StdArc<Schema>,
    table: &str,
    current_batch: &RecordBatch,
) -> Result<RecordBatch, StateChangeFailure> {
    let rows = current_batch.num_rows();
    let mut state = Vec::with_capacity(update.assignments.state_columns().len());
    for &index in update.assignments.state_columns() {
        let column = current_batch
            .columns()
            .get(index)
            .ok_or(StateChangeFailure::AssignmentFailed)?;
        state.push(
            typed_array_from_arrow(column.clone())
                .map_err(|_| StateChangeFailure::AssignmentFailed)?,
        );
    }
    let branch = if update.assignments.branch_fields().is_empty() {
        Vec::new()
    } else {
        project_single_branch_columns(update.assignments.branch_fields(), branch_key, rows)
            .map_err(|_| StateChangeFailure::AssignmentFailed)?
    };
    let computed = update
        .assignments
        .compute(executor, ReadColumns { state, branch }, rows, update.now)
        .await
        .map_err(|_| StateChangeFailure::AssignmentFailed)?;
    let replacements = computed
        .into_replaced_columns()
        .ok_or(StateChangeFailure::AssignmentFailed)?;
    let mut columns = current_batch.columns().to_vec();
    for replaced in replacements {
        let slot = columns
            .get_mut(replaced.column)
            .ok_or(StateChangeFailure::AssignmentFailed)?;
        *slot = replaced.values;
    }
    let new_batch = RecordBatch::try_new(layout.clone(), columns)
        .map_err(|_| StateChangeFailure::AssignmentFailed)?;
    validate_wasm_table_batch(table, declared_columns, &new_batch)
        .map_err(|_| StateChangeFailure::AssignmentFailed)?;
    Ok(new_batch)
}

fn encode_record_batch_ipc(batch: &RecordBatch) -> Result<Vec<u8>, StateChangeFailure> {
    let schema = batch.schema();
    let mut bytes = Vec::new();
    let mut writer =
        StreamWriter::try_new(&mut bytes, &schema).map_err(|_| StateChangeFailure::GuestFailed)?;
    writer
        .write(batch)
        .map_err(|_| StateChangeFailure::GuestFailed)?;
    writer
        .finish()
        .map_err(|_| StateChangeFailure::GuestFailed)?;
    Ok(bytes)
}

async fn save_after_change(
    context: &WasmBranchChangeContext<'_>,
    instance: &mut Option<Box<WasmLiveInstance>>,
    ack_map: &mut WasmAckMap,
) -> Result<(), StateChangeFailure> {
    let Some(mut live) = instance.take() else {
        return Err(StateChangeFailure::GuestFailed);
    };
    match save_wasm_callback(
        context.branch,
        context.replicated_state,
        &mut live,
        context.now,
    )
    .await
    {
        Ok(()) => {
            *instance = Some(live);
            Ok(())
        }
        Err(failure) => {
            drop(live);
            if !ack_map.is_empty() {
                WasmCallbackReporting::of(
                    context.branch,
                    context.node_kind,
                    context.processor,
                    context.now,
                )
                .fail_held_inputs(ack_map, MessageErrorClass::INTERNAL, &failure)
                .await;
            }
            Err(StateChangeFailure::GuestFailed)
        }
    }
}

/// Drops the faulted live instance so the branch's next callback restores from the newest save,
/// reports any held inputs to the processor's error arms like a callback trap, and returns the
/// typed [`StateChangeFailure`] for the branch.
async fn handle_live_guest_fault(
    context: &WasmBranchChangeContext<'_>,
    instance: &mut Option<Box<WasmLiveInstance>>,
    ack_map: &mut WasmAckMap,
    error: GuestStepError,
) -> StateChangeFailure {
    let live = instance.take();
    let (failure_reason, class, instance_error) = match error {
        GuestStepError::Guest(guest_err) => {
            let reason = classify_guest_error(&guest_err);
            let class = if guest_err.is_resource_limit_exceeded() {
                MessageErrorClass::LIMIT
            } else {
                MessageErrorClass::INTERNAL
            };
            let wrapped = live.map(|live| live.module.guest_failure(guest_err, None));
            (reason, class, wrapped)
        }
        GuestStepError::MissingInstance => (
            StateChangeFailure::GuestFailed,
            MessageErrorClass::INTERNAL,
            None,
        ),
        #[cfg(not(any(feature = "shuttle", feature = "turmoil")))]
        GuestStepError::RuntimeStart(error) => {
            tracing::warn!(
                processor = %context.processor,
                error = %error,
                "failed to start worker runtime for WASM guest state change"
            );
            (
                StateChangeFailure::GuestFailed,
                MessageErrorClass::INTERNAL,
                None,
            )
        }
        #[cfg(not(any(feature = "shuttle", feature = "turmoil")))]
        GuestStepError::Execution(error) => {
            tracing::warn!(
                processor = %context.processor,
                error = ?error,
                "WASM guest state change data-path execution failed"
            );
            (
                StateChangeFailure::GuestFailed,
                MessageErrorClass::INTERNAL,
                None,
            )
        }
    };
    if !ack_map.is_empty()
        && let Some(wrapped) = instance_error
    {
        WasmCallbackReporting::of(
            context.branch,
            context.node_kind,
            context.processor,
            context.now,
        )
        .fail_held_inputs(ack_map, class, &wrapped)
        .await;
    }
    failure_reason
}

fn classify_guest_error(error: &Report<WasmGuestError>) -> StateChangeFailure {
    if error.is_resource_limit_exceeded() {
        return StateChangeFailure::GuestLimitExceeded;
    }
    if matches!(
        error.downcast_ref::<WasmGuestCallError>(),
        Some(
            WasmGuestCallError::InvalidStateScanReply | WasmGuestCallError::InvalidStateChangeReply
        )
    ) {
        return StateChangeFailure::GuestInvalidReply;
    }
    StateChangeFailure::GuestTrapped
}

enum GuestStep {
    Scan(WasmStateScanRequest),
    Delete(WasmStateDeleteRequest),
    Update(WasmStateUpdateRequest),
}

enum GuestStepReply {
    Scan(WasmStateScanReply),
    Change(WasmStateChangeReply),
}

enum GuestStepError {
    Guest(Report<WasmGuestError>),
    MissingInstance,
    #[cfg(not(any(feature = "shuttle", feature = "turmoil")))]
    RuntimeStart(std::io::Error),
    #[cfg(not(any(feature = "shuttle", feature = "turmoil")))]
    Execution(Report<nervix_execution::ExecutionError>),
}

async fn execute_guest_step(
    live: &mut WasmLiveInstance,
    step: GuestStep,
    execution_context: WasmExecutionContext,
) -> Result<GuestStepReply, Report<WasmGuestError>> {
    match step {
        GuestStep::Scan(request) => live
            .guest
            .scan_state_table_in_context(&request, execution_context)
            .await
            .map(GuestStepReply::Scan),
        GuestStep::Delete(request) => live
            .guest
            .delete_state_rows_in_context(&request, execution_context)
            .await
            .map(GuestStepReply::Change),
        GuestStep::Update(request) => live
            .guest
            .update_state_rows_in_context(&request, execution_context)
            .await
            .map(GuestStepReply::Change),
    }
}

/// Runs one async WASM guest call behind [`CpuSemaphore::DataPath`] on a blocking worker (or
/// directly on the simulated runtime in Shuttle/Turmoil builds), returning `instance` intact to
/// its slot afterwards.
async fn run_guest_behind_data_path(
    executor: &Executor,
    instance: &mut Option<Box<WasmLiveInstance>>,
    step: GuestStep,
    execution_context: WasmExecutionContext,
) -> Result<GuestStepReply, GuestStepError> {
    let Some(live) = instance.take() else {
        return Err(GuestStepError::MissingInstance);
    };
    #[cfg(not(any(feature = "shuttle", feature = "turmoil")))]
    {
        let reservation = executor.charge_nothing(DataKind::Completion);
        let outcome = executor
            .run_behind_carrying(
                CpuSemaphore::DataPath,
                reservation,
                live,
                instance,
                move |mut live, _reservation, _cancellation| {
                    let runtime = match nervix_primitives::runtime::Builder::new_current_thread()
                        .enable_time()
                        .build()
                    {
                        Ok(runtime) => runtime,
                        Err(error) => return (live, Err(GuestStepError::RuntimeStart(error))),
                    };
                    let result =
                        runtime.block_on(execute_guest_step(&mut live, step, execution_context));
                    (live, result.map_err(GuestStepError::Guest))
                },
            )
            .await;
        match outcome {
            Ok(result) => result,
            Err(error) => Err(GuestStepError::Execution(error)),
        }
    }
    #[cfg(any(feature = "shuttle", feature = "turmoil"))]
    {
        let _ = executor;
        let mut live = live;
        let result = execute_guest_step(&mut live, step, execution_context).await;
        *instance = Some(live);
        result.map_err(GuestStepError::Guest)
    }
}
