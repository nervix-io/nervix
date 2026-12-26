//! One page of a change of the state an inferencer's branches carry.
//!
//! Layer: data plane.
//! - **Owns.** The order in which a page's inferencer branches are found, asked for their carried
//!   generations, judged, computed into updated native generations with exact `F32` bits and fixed
//!   shapes, and then cleared or replaced between model calls; and what becomes of a branch whose
//!   task ended before the change finished.
//! - **Depends on.** The unit's supervisor and branch tasks through their commands, the condition's
//!   judgement, the compiled `SET` list, the inferencer state plan and column builders, and the
//!   page's record of what became of each branch.
//! - **Must not know.** How the page's branches were chosen, who asked for the change, or how an
//!   inferencer runs its model or snapshots its generations.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::ops::Range;

use arch_into::ArchInto as _;
use arrow_array::{Array, ArrayRef, FixedSizeListArray, Float32Array};
use error_stack::{Report, ResultExt as _};
use futures_util::{StreamExt as _, stream::FuturesUnordered};
use nervix_branches::BranchLifetime;
use nervix_execution::{COOPERATIVE_UNIT_BYTES, Executor, HeldLine};
use nervix_models::{HeldMemoryHolder, InferencerTensorDimension, StateChangeFailure};
use nervix_primitives::sync::{Arc, CancellationToken, mpsc, oneshot};
use nervix_vm::TypedArray;
use ort::value::Tensor;
use tracing::debug;

use super::{
    RecordChange, StateChangeUnit,
    branch::{BranchStateChange, ChangeEnd, change_ticket},
    judge::{
        BranchVerdict, ChunkRefusal, ExecutorClosed, NumberedRows, RowsToJudge, UnitCondition,
    },
    lookup::{BranchLookup, StatePlace, UnitBranch},
    moves::VisitedKeys,
    page::{ChangePage, PageCut},
    record_update::RecordUpdate,
};
use crate::{
    registry::{InferencerStatePlan, InferencerStatePortPlan},
    runtime::{
        BranchKey, ProcessorUnitRead,
        entity_gate::NodeQuiesceWorkGuard,
        inferencer::NativeGeneration,
        inferencer_state_inspection::columns::{field_column, tensor_values},
        processor_branch_task::ProcessorBranchCommand,
        processor_partition_moves::ProcessorBranchSlot,
        state_row_update::{ReadColumns, StateRowUpdateError},
        state_table_filter::{
            CompiledStateTableFilter, STATE_TABLE_FILTER_CHUNK_ROWS, StateTableFilterError,
            project_branch_columns, typed_array_from_arrow,
        },
    },
    runtime_schema::ReplacedColumn,
};

/// Why a branch's updated carried generation could not be built from the values a `SET` list
/// computed for it.
#[derive(Debug, thiserror::Error)]
enum InferencerTensorUpdateError {
    #[error("a computed column did not match the inferencer state field's declared shape or type")]
    ShapeOrType,
    #[error("failed to read an unchanged tensor from the inferencer's carried generation")]
    ReadCarried,
    #[error("failed to construct the updated native tensor")]
    TensorBuild,
}

/// A change of the carried state one unit of a stateful inferencer keeps.
pub(super) struct InferencerStateChange<'a> {
    pub(super) unit: &'a StateChangeUnit,
    /// Which branch keys of the unit the page visits.
    pub(super) visited: VisitedKeys,
    /// Where the unit's supervisor takes its reads.
    pub(super) reads: &'a mpsc::Sender<ProcessorUnitRead>,
    pub(super) plan: &'a InferencerStatePlan,
    /// Which branches change, or nothing when every branch does.
    pub(super) condition: Option<&'a UnitCondition>,
    /// What becomes of each selected branch's carried record.
    pub(super) change: &'a RecordChange,
    pub(super) stop: &'a CancellationToken,
}

/// A branch of the page in the slot it was found in.
struct FoundBranch {
    position: usize,
    slot: Arc<ProcessorBranchSlot>,
    lifetime: BranchLifetime,
}

/// A branch of the page with the carried generation its task held when asked.
struct CapturedBranch {
    found: FoundBranch,
    generation: Arc<NativeGeneration>,
}

/// What asking a branch for its carried generation came to.
enum Capture {
    Taken(CapturedBranch),
    /// The branch currently holds no carried record.
    Empty(usize),
    /// The branch's task ended, or the statement was called off, before the branch answered.
    Missed(FoundBranch),
}

/// How changing one branch's carried state ended.
struct ChangedBranch {
    found: FoundBranch,
    end: ChangeEnd<u64>,
}

/// The open branches of a page as rows, for a condition that reads only the branch key.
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

/// The captured carried generations of a page's branches as rows of the `state` table, one per
/// branch.
struct GenerationsAsRows<'a> {
    page: &'a ChangePage,
    plan: &'a InferencerStatePlan,
    branches: &'a [CapturedBranch],
    numbered: NumberedRows,
}

impl RowsToJudge for GenerationsAsRows<'_> {
    fn numbered(&self) -> &NumberedRows {
        &self.numbered
    }

    fn key(&self, branch: usize) -> Option<&BranchKey> {
        self.page.key(self.branches[branch].found.position).as_ref()
    }

    fn state_columns(
        &self,
        filter: &CompiledStateTableFilter,
        rows: Range<usize>,
    ) -> error_stack::Result<Vec<TypedArray>, StateTableFilterError> {
        project_generation_columns(self.plan, filter.state_columns(), &self.branches[rows])
    }
}

impl InferencerStateChange<'_> {
    /// Changes every branch of `page`, each of them once.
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
        if let RecordChange::Drop = self.change
            && condition.is_none()
        {
            let requests = found
                .into_iter()
                .map(|found| (found, None))
                .collect::<Vec<_>>();
            self.clear_branches(requests, page, &mut missed).await?;
            return self.settle_missed(missed, page).await;
        }
        let captured = self.capture_branches(found, page, &mut missed).await?;
        let selected = match condition {
            Some(condition) => self.select(condition, captured, page).await?,
            None => captured,
        };
        match self.change {
            RecordChange::Drop => {
                let requests = selected
                    .into_iter()
                    .map(|branch| (branch.found, Some(branch.generation)))
                    .collect::<Vec<_>>();
                self.clear_branches(requests, page, &mut missed).await?;
            }
            RecordChange::Update(update) => {
                self.update_branches(update, selected, page, &mut missed)
                    .await?;
            }
        }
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

    async fn capture_branches(
        &self,
        found: Vec<FoundBranch>,
        page: &mut ChangePage,
        missed: &mut Vec<FoundBranch>,
    ) -> Result<Vec<CapturedBranch>, PageCut> {
        if found.is_empty() {
            return Ok(Vec::new());
        }
        let work = self.unit.admit(self.stop).await?;
        let mut captures = found
            .into_iter()
            .map(|branch| self.capture_one(branch, work.clone()))
            .collect::<FuturesUnordered<_>>();
        drop(work);
        let mut captured = Vec::with_capacity(captures.len());
        while let Some(result) = captures.next().await {
            nervix_primitives::task::consume_budget().await;
            match result {
                Capture::Taken(branch) => captured.push(branch),
                Capture::Empty(position) => page.changed(position, 0),
                Capture::Missed(branch) => missed.push(branch),
            }
        }
        Ok(captured)
    }

    async fn capture_one(&self, found: FoundBranch, work: Arc<NodeQuiesceWorkGuard>) -> Capture {
        let (response, captured) = oneshot::channel();
        self.ask(
            &found,
            BranchStateChange::CaptureInferencer { work, response },
        )
        .await;
        let received = nervix_primitives::select! {
            biased;
            () = self.stop.cancelled() => None,
            generation = captured => generation.ok(),
        };
        match received {
            Some(Some(generation)) => Capture::Taken(CapturedBranch { found, generation }),
            Some(None) => Capture::Empty(found.position),
            None => Capture::Missed(found),
        }
    }

    async fn select(
        &self,
        condition: &UnitCondition,
        captured: Vec<CapturedBranch>,
        page: &mut ChangePage,
    ) -> Result<Vec<CapturedBranch>, PageCut> {
        if captured.is_empty() {
            return Ok(Vec::new());
        }
        let rows = GenerationsAsRows {
            page,
            plan: self.plan,
            numbered: NumberedRows::of(captured.iter().map(|_| 1)),
            branches: &captured,
        };
        let judged = self.unit.judge(condition, &rows, self.stop).await?;
        let GenerationsAsRows { numbered, .. } = rows;
        let mut selected = Vec::new();
        for (index, branch) in captured.into_iter().enumerate() {
            match judged.of_branch(&numbered, index) {
                BranchVerdict::Decided { matched, .. } => {
                    if matched.count_set_bits() > 0 {
                        selected.push(branch);
                    } else {
                        page.changed(branch.found.position, 0);
                    }
                }
                BranchVerdict::Failed(failure) => page.failed(branch.found.position, failure),
            }
        }
        Ok(selected)
    }

    async fn clear_branches(
        &self,
        requests: Vec<(FoundBranch, Option<Arc<NativeGeneration>>)>,
        page: &mut ChangePage,
        missed: &mut Vec<FoundBranch>,
    ) -> Result<(), PageCut> {
        if requests.is_empty() {
            return Ok(());
        }
        let work = self.unit.admit(self.stop).await?;
        let mut changes = requests
            .into_iter()
            .map(|(found, expected)| self.clear_one(found, expected, work.clone()))
            .collect::<FuturesUnordered<_>>();
        drop(work);
        while let Some(ChangedBranch { found, end }) = changes.next().await {
            nervix_primitives::task::consume_budget().await;
            match end {
                ChangeEnd::Applied(rows) => page.changed(found.position, rows),
                ChangeEnd::Withdrawn | ChangeEnd::NotBegun | ChangeEnd::Interrupted => {
                    missed.push(found);
                }
            }
        }
        Ok(())
    }

    async fn clear_one(
        &self,
        found: FoundBranch,
        expected: Option<Arc<NativeGeneration>>,
        work: Arc<NodeQuiesceWorkGuard>,
    ) -> ChangedBranch {
        let (ticket, change) = change_ticket();
        self.ask(
            &found,
            BranchStateChange::ClearInferencer {
                work,
                expected,
                ticket,
            },
        )
        .await;
        ChangedBranch {
            found,
            end: change.end(self.stop).await,
        }
    }

    async fn update_branches(
        &self,
        update: &RecordUpdate,
        mut selected: Vec<CapturedBranch>,
        page: &mut ChangePage,
        missed: &mut Vec<FoundBranch>,
    ) -> Result<(), PageCut> {
        while !selected.is_empty() {
            nervix_primitives::task::consume_budget().await;
            let executor = self.unit.runtime.executor();
            let computed =
                compute_first_inferencer_updates(update, executor, self.plan, page, &selected);
            let generations = match self.unit.until(computed, self.stop).await? {
                Ok(generations) => generations,
                Err(ExecutorClosed) => return Err(self.unit.cut(self.stop).await),
            };
            let following = selected.split_off(generations.len());
            let mut replacements = Vec::with_capacity(generations.len());
            for (branch, replacement) in selected.into_iter().zip(generations) {
                match replacement {
                    Some(replacement) => replacements.push((branch, replacement)),
                    None => {
                        page.failed(branch.found.position, StateChangeFailure::AssignmentFailed)
                    }
                }
            }
            self.replace_branches(replacements, page, missed).await?;
            selected = following;
        }
        Ok(())
    }

    async fn replace_branches(
        &self,
        replacements: Vec<(CapturedBranch, Arc<NativeGeneration>)>,
        page: &mut ChangePage,
        missed: &mut Vec<FoundBranch>,
    ) -> Result<(), PageCut> {
        if replacements.is_empty() {
            return Ok(());
        }
        let work = self.unit.admit(self.stop).await?;
        let mut changes = replacements
            .into_iter()
            .map(|(branch, replacement)| self.replace_one(branch, replacement, work.clone()))
            .collect::<FuturesUnordered<_>>();
        drop(work);
        while let Some(ChangedBranch { found, end }) = changes.next().await {
            nervix_primitives::task::consume_budget().await;
            match end {
                ChangeEnd::Applied(rows) => page.changed(found.position, rows),
                ChangeEnd::Withdrawn | ChangeEnd::NotBegun | ChangeEnd::Interrupted => {
                    missed.push(found);
                }
            }
        }
        Ok(())
    }

    async fn replace_one(
        &self,
        branch: CapturedBranch,
        replacement: Arc<NativeGeneration>,
        work: Arc<NodeQuiesceWorkGuard>,
    ) -> ChangedBranch {
        let CapturedBranch { found, generation } = branch;
        let (ticket, change) = change_ticket();
        self.ask(
            &found,
            BranchStateChange::ReplaceInferencer {
                work,
                expected: generation,
                replacement,
                ticket,
            },
        )
        .await;
        ChangedBranch {
            found,
            end: change.end(self.stop).await,
        }
    }

    async fn settle_missed(
        &self,
        missed: Vec<FoundBranch>,
        page: &mut ChangePage,
    ) -> Result<(), PageCut> {
        let positions = missed
            .iter()
            .map(|missed| missed.position)
            .collect::<Vec<_>>();
        let places = match self.locate(page, &positions).await {
            Ok(places) => places,
            Err(PageCut::UnitEnded) => {
                for position in positions {
                    page.failed(position, StateChangeFailure::Interrupted);
                }
                return Err(PageCut::UnitEnded);
            }
            Err(PageCut::Stopped) => return Err(PageCut::Stopped),
        };
        for (missed, place) in missed.into_iter().zip(places) {
            let position = missed.position;
            match place {
                StatePlace::Here {
                    state: UnitBranch::Running { lifetime, .. },
                    ..
                } if lifetime == missed.lifetime => {
                    page.failed(position, StateChangeFailure::Interrupted);
                }
                StatePlace::Here {
                    state: UnitBranch::Unattended,
                    ..
                } => {
                    page.failed(position, StateChangeFailure::Interrupted);
                }
                StatePlace::Here {
                    state: UnitBranch::Running { .. },
                    ..
                }
                | StatePlace::Absent => page.absent(position),
                StatePlace::Elsewhere => page.elsewhere(position),
            }
        }
        Ok(())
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
}

/// Projects the requested `state_columns` of `branches` from their captured `NativeGeneration`s.
fn project_generation_columns(
    plan: &InferencerStatePlan,
    state_columns: &[usize],
    branches: &[CapturedBranch],
) -> error_stack::Result<Vec<TypedArray>, StateTableFilterError> {
    let mut columns = Vec::with_capacity(state_columns.len());
    for &index in state_columns {
        let binding = plan
            .bindings
            .get(index)
            .ok_or_else(|| Report::new(StateTableFilterError::Projection))?;
        let total = branches
            .len()
            .checked_mul(binding.elements)
            .ok_or_else(|| Report::new(StateTableFilterError::Projection))?;
        let mut flat = Vec::with_capacity(total);
        for branch in branches {
            let values = tensor_values(&branch.generation, index, binding)
                .change_context(StateTableFilterError::Projection)?;
            flat.extend_from_slice(values);
        }
        let array = field_column(binding, Float32Array::from(flat))
            .change_context(StateTableFilterError::Projection)?;
        let typed =
            typed_array_from_arrow(array).change_context(StateTableFilterError::Projection)?;
        columns.push(typed);
    }
    Ok(columns)
}

/// Computes updated `NativeGeneration`s for the first chunk of `selected` branches, dividing the
/// chunk on failure down to one branch.
async fn compute_first_inferencer_updates(
    update: &RecordUpdate,
    executor: &Executor,
    plan: &InferencerStatePlan,
    page: &ChangePage,
    selected: &[CapturedBranch],
) -> Result<Vec<Option<Arc<NativeGeneration>>>, ExecutorClosed> {
    let per_branch = plan.bytes_per_branch.max(1);
    let max_by_bytes: usize = usize::try_from(COOPERATIVE_UNIT_BYTES / per_branch)
        .unwrap_or(usize::MAX)
        .max(1);
    let mut chunk = selected
        .len()
        .min(STATE_TABLE_FILTER_CHUNK_ROWS)
        .min(max_by_bytes);
    loop {
        nervix_primitives::task::consume_budget().await;
        match compute_inferencer_chunk(update, executor, plan, page, &selected[..chunk]).await {
            Ok(generations) => return Ok(generations),
            Err(error) => {
                if let ChunkRefusal::Closed = ChunkRefusal::of(&error) {
                    return Err(ExecutorClosed);
                }
                debug!(
                    branches = chunk,
                    error = %format_args!("{error:#}"),
                    "a state change could not compute its SET list over a chunk of inferencer branches"
                );
                if chunk <= 1 {
                    return Ok(vec![None]);
                }
                chunk /= 2;
            }
        }
    }
}

async fn compute_inferencer_chunk(
    update: &RecordUpdate,
    executor: &Executor,
    plan: &InferencerStatePlan,
    page: &ChangePage,
    chunk: &[CapturedBranch],
) -> error_stack::Result<Vec<Option<Arc<NativeGeneration>>>, StateRowUpdateError> {
    let state = project_generation_columns(plan, update.assignments.state_columns(), chunk)
        .change_context(StateRowUpdateError::Projection)?;
    let branch_keys = chunk
        .iter()
        .map(|branch| page.key(branch.found.position).as_ref());
    let branch =
        project_branch_columns(update.assignments.branch_fields(), branch_keys, chunk.len())
            .change_context(StateRowUpdateError::Projection)?;
    let computed = update
        .assignments
        .compute(
            executor,
            ReadColumns { state, branch },
            chunk.len(),
            update.now,
        )
        .await?;
    let originals = chunk
        .iter()
        .map(|branch| branch.generation.clone())
        .collect::<Vec<_>>();
    let plan = plan.clone();
    let held = executor.held_memory().line(HeldMemoryHolder::State);
    computed
        .into_rows(executor, move |row, replaced| {
            build_updated_generation(&originals[row], &plan, &replaced, &held)
        })
        .await
}

fn build_updated_generation(
    original: &NativeGeneration,
    plan: &InferencerStatePlan,
    replaced: &[ReplacedColumn],
    held: &HeldLine,
) -> error_stack::Result<Arc<NativeGeneration>, InferencerTensorUpdateError> {
    let mut tensors = Vec::with_capacity(plan.bindings.len());
    for (index, binding) in plan.bindings.iter().enumerate() {
        let shape = fixed_shape(binding)?;
        let values = match replaced.iter().find(|col| col.column == index) {
            Some(col) => extract_tensor_values(&col.values, binding)?,
            None => tensor_values(original, index, binding)
                .change_context(InferencerTensorUpdateError::ReadCarried)?
                .to_vec(),
        };
        let tensor = Tensor::<f32>::from_array((shape, values))
            .change_context(InferencerTensorUpdateError::TensorBuild)?;
        tensors.push(tensor.into_dyn());
    }
    let generation =
        NativeGeneration::from_successors(tensors).account(held, plan.bytes_per_branch);
    Ok(Arc::new(generation))
}

fn fixed_shape(
    binding: &InferencerStatePortPlan,
) -> error_stack::Result<Vec<usize>, InferencerTensorUpdateError> {
    let mut shape = Vec::with_capacity(binding.schema.dimensions.len());
    for axis in &binding.schema.dimensions {
        let InferencerTensorDimension::Fixed(size) = axis else {
            return Err(Report::new(InferencerTensorUpdateError::ShapeOrType));
        };
        let size: usize = size.get().arch_into();
        shape.push(size);
    }
    Ok(shape)
}

fn extract_tensor_values(
    array: &ArrayRef,
    binding: &InferencerStatePortPlan,
) -> error_stack::Result<Vec<f32>, InferencerTensorUpdateError> {
    let mut current: ArrayRef = array.clone();
    let mut expected_len: usize = 1;
    for axis in &binding.schema.dimensions {
        let InferencerTensorDimension::Fixed(size) = axis else {
            return Err(Report::new(InferencerTensorUpdateError::ShapeOrType));
        };
        let list = current
            .as_any()
            .downcast_ref::<FixedSizeListArray>()
            .ok_or_else(|| Report::new(InferencerTensorUpdateError::ShapeOrType))?;
        let axis_len: usize = size.get().arch_into();
        if list.null_count() > 0
            || list.len() != expected_len
            || u32::try_from(list.value_length()).ok() != Some(size.get())
        {
            return Err(Report::new(InferencerTensorUpdateError::ShapeOrType));
        }
        let child_offset = list
            .offset()
            .checked_mul(axis_len)
            .ok_or_else(|| Report::new(InferencerTensorUpdateError::ShapeOrType))?;
        let child_len = list
            .len()
            .checked_mul(axis_len)
            .ok_or_else(|| Report::new(InferencerTensorUpdateError::ShapeOrType))?;
        current = list.values().slice(child_offset, child_len);
        expected_len = child_len;
    }
    let values = current
        .as_any()
        .downcast_ref::<Float32Array>()
        .ok_or_else(|| Report::new(InferencerTensorUpdateError::ShapeOrType))?;
    if values.null_count() > 0 || values.len() != binding.elements {
        return Err(Report::new(InferencerTensorUpdateError::ShapeOrType));
    }
    Ok(values.values().to_vec())
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;

    use arrow_array::{ArrayRef, FixedSizeListArray, Float32Array};
    use arrow_schema::{DataType, Field};
    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_execution::Executor;
    use nervix_models::{
        FieldName, HeldMemoryHolder, InferencerStateInitial, InferencerTensorDimension,
        InferencerTensorElementType, InferencerTensorRepresentation, InferencerTensorSchema,
    };
    use nervix_primitives::sync::StdArc;
    use ort::value::Tensor;

    use super::*;
    use crate::registry::InferencerStatePortPlan;

    fn port(name: &str, dims: &[u32]) -> InferencerStatePortPlan {
        let elements = dims
            .iter()
            .map(|d| {
                let axis: usize = (*d).arch_into();
                axis
            })
            .product::<usize>()
            .max(1);
        InferencerStatePortPlan {
            field: FieldName::parse(name).assured("valid test field"),
            sensitive: false,
            input: format!("{name}_in"),
            output: format!("{name}_out"),
            schema: InferencerTensorSchema {
                representation: InferencerTensorRepresentation::Dense,
                element_type: InferencerTensorElementType::F32,
                dimensions: dims
                    .iter()
                    .map(|d| {
                        InferencerTensorDimension::Fixed(
                            NonZeroU32::new(*d).assured("non-zero test axis"),
                        )
                    })
                    .collect(),
            },
            elements,
            initial: InferencerStateInitial::Zeros,
        }
    }

    #[test]
    fn build_updated_generation_preserves_exact_f32_bits_shapes_and_untouched_fields() {
        let plan = InferencerStatePlan {
            bytes_per_branch: 28,
            bindings: vec![
                port("scalar", &[]),
                port("pair", &[2]),
                port("grid", &[2, 2]),
            ],
        };
        let neg_zero = f32::from_bits(0x8000_0000);
        let qnan = f32::from_bits(0x7fc1_2345);
        let subnormal = f32::from_bits(0x0000_0007);
        let ulp_above_one = f32::from_bits(0x3f80_0001);

        let original = NativeGeneration::from_successors(vec![
            Tensor::<f32>::from_array((Vec::<usize>::new(), vec![neg_zero]))
                .assured("scalar")
                .into_dyn(),
            Tensor::<f32>::from_array(([2], vec![1.0, 2.0]))
                .assured("pair")
                .into_dyn(),
            Tensor::<f32>::from_array(([2, 2], vec![10.0, 20.0, 30.0, 40.0]))
                .assured("grid")
                .into_dyn(),
        ]);

        // Replace `pair` (column 1) and `grid` (column 2), leaving `scalar` (column 0) untouched.
        let pair_array: ArrayRef = StdArc::new(
            FixedSizeListArray::try_new(
                StdArc::new(Field::new("item", DataType::Float32, false)),
                2,
                StdArc::new(Float32Array::from(vec![qnan, ulp_above_one])),
                None,
            )
            .assured("1D fixed list"),
        );
        let grid_inner: ArrayRef = StdArc::new(
            FixedSizeListArray::try_new(
                StdArc::new(Field::new("item", DataType::Float32, false)),
                2,
                StdArc::new(Float32Array::from(vec![neg_zero, subnormal, 3.25, -4.5])),
                None,
            )
            .assured("inner 2D fixed list"),
        );
        let grid_array: ArrayRef = StdArc::new(
            FixedSizeListArray::try_new(
                StdArc::new(Field::new("item", grid_inner.data_type().clone(), false)),
                2,
                grid_inner,
                None,
            )
            .assured("outer 2D fixed list"),
        );

        let executor = Executor::default();
        let held = executor.held_memory().line(HeldMemoryHolder::State);
        let updated = build_updated_generation(
            &original,
            &plan,
            &[
                ReplacedColumn {
                    column: 1,
                    values: pair_array,
                },
                ReplacedColumn {
                    column: 2,
                    values: grid_array,
                },
            ],
            &held,
        )
        .assured("updated generation builds");

        let (s_shape, s_vals) = updated.tensor(0).assured("scalar tensor");
        assert!(s_shape.is_empty());
        assert_eq!(s_vals[0].to_bits(), neg_zero.to_bits());

        let (p_shape, p_vals) = updated.tensor(1).assured("pair tensor");
        assert_eq!(p_shape, &[2]);
        assert_eq!(
            p_vals.iter().map(|v| v.to_bits()).collect::<Vec<_>>(),
            vec![qnan.to_bits(), ulp_above_one.to_bits()]
        );

        let (g_shape, g_vals) = updated.tensor(2).assured("grid tensor");
        assert_eq!(g_shape, &[2, 2]);
        assert_eq!(
            g_vals.iter().map(|v| v.to_bits()).collect::<Vec<_>>(),
            vec![
                neg_zero.to_bits(),
                subnormal.to_bits(),
                3.25_f32.to_bits(),
                (-4.5_f32).to_bits()
            ]
        );
    }
}
