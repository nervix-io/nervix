//! Prepared processor programs and branch execution.
//!
//! Layer: data plane.
//! - **Owns.** Shared compiled processor artifacts and the state of one processor branch.
//! - **Depends on.** Typed processor plans, execution units, Arrow and the execution engines.
//! - **Must not know.** Semantic Models, Plexus parsing or control-plane placement decisions.

use std::{collections::VecDeque, num::NonZeroUsize, time::Duration};

use ahash::HashMap;
use arch_into::ArchInto as _;
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    Assignment, AssignmentTarget, CorrelationTimeoutAction, CorrelationTimeoutPolicy,
    CorrelatorMatchPolicy, FieldName, InferencerExecutionMode, InferencerTensorDeclaration,
    MessageErrorClass, MessageErrorOperation, ModelKind, ModelName, NodeUnitRef, ParametrizerName,
    PartitionEpochNumber, RaisedMessageError, RelayName, ResourceName, RouteConstruction,
    Timestamp, UnitKind, i256,
};
use nervix_primitives::sync::{Arc, StdArc};
use nervix_roto::UdfExecutor;
use nervix_vm::{
    CompileBinding as VmCompileBinding, CompileOptions as VmCompileOptions,
    CompiledProgram as VmCompiledProgram, OutputMode as VmOutputMode,
    SchemaSensitivity as VmSchemaSensitivity, SemanticScopePolicy,
    compile_program_with_options_for_bindings_with_sensitivity as compile_vm_program,
    lower_declared_route_construction,
    window::{CompiledWindowRoute, WindowAggregateProgram, WindowRouteSchemas},
};
use nervix_wasm::CompiledWasmProcessor;
use ordered_float::OrderedFloat;

use super::{
    BranchBufferDeadline, BranchBufferTimer, BranchBufferTimingResult, BranchHold, BranchKey,
    BranchRuntime, BranchScope, BranchWork, CompiledDeduplicatorKeyProgram,
    CompiledProgramWithMaterializedInterest, CorrelatorBranchState, CorrelatorStateLayout,
    DeduplicatorKeyspace, DomainClock, DomainExecutionSnapshot, HeldReordererBatch, HeldRowSchemas,
    HeldRowsCopy, HeldRowsJournal, HeldRowsSnapshot, KeyPartErrors, PendingMaterializedBatch,
    RelayBoundaryServices, RelayMessage, RelayRecordBatch, ReplicatedWasmProcessorState,
    ReplicatedWindowProcessorState, RowAcks, RuntimeFlushPolicy, RuntimeInputCollectPolicy,
    RuntimeInputCollector, SharedRemoteAckTiming, StoredTransition, UnitCourse,
    WaitingRecordsPublisher, WasmGuestStateResetFence, WasmLiveInstance, WindowAccumulatorPlan,
    WindowProcessorState, WorkOrigin,
    inferencer::{InferenceSession, PreparedInference},
};
use crate::{
    registry::{BranchAckBoundary, ParametrizedProcessorNodeSpec},
    runtime_ack::{AckRootTracker, AckSet},
    runtime_schema::{CompiledSchema, RuntimeRecordBatch, RuntimeRecordMetadata, RuntimeValue},
};

pub(super) type WasmAckMap = HashMap<u64, WasmAckContext>;

/// Identity of one bound processor configuration. Cloning preserves the identity; binding any
/// changed specification creates a new identity. Branch tasks compare only this typed token and
/// never reopen the semantic graph to decide whether their configuration changed.
#[derive(Clone)]
pub(super) struct ProcessorPlanRevision(StdArc<()>);

impl std::fmt::Debug for ProcessorPlanRevision {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_tuple("ProcessorPlanRevision")
            .field(&StdArc::as_ptr(&self.0))
            .finish()
    }
}

impl ProcessorPlanRevision {
    pub(super) fn new() -> Self {
        Self(StdArc::new(()))
    }

    pub(super) fn is_same_as(&self, other: &Self) -> bool {
        StdArc::ptr_eq(&self.0, &other.0)
    }
}

/// One fully bound node plan published as part of a complete domain routing revision.
#[derive(Debug, Clone)]
pub(super) struct PublishedProcessorPlan {
    pub(super) source: Arc<ParametrizedProcessorNodeSpec>,
    pub(super) unit_revision: ProcessorUnitRevision,
    pub(super) template: StdArc<BranchTemplate>,
}

/// The state lifetime of one unit, independent of the programs its logical node shares.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum ProcessorUnitRevision {
    Stateless,
    Wasm {
        generations: nervix_models::WasmStateGenerations,
        reset: Option<nervix_models::WasmStateReset>,
    },
}

impl ProcessorUnitRevision {
    pub(super) fn of(
        node: &crate::registry::ExecutionNode,
        unit: nervix_models::Unit,
    ) -> error_stack::Result<Self, super::planning::PlanningError> {
        let owner = NodeUnitRef::new(node.identity(), unit);
        let scheduled = node.units.get(&unit).ok_or_else(|| {
            Report::new(super::planning::PlanningError::MissingProcessorUnit {
                owner: owner.clone(),
            })
        })?;
        if node.kind() != ModelKind::WasmProcessor {
            return Ok(Self::Stateless);
        }
        let generations = scheduled.wasm_state_generations.clone().ok_or_else(|| {
            Report::new(super::planning::PlanningError::MissingWasmUnitGenerations { owner })
        })?;
        Ok(Self::Wasm {
            generations,
            reset: scheduled.wasm_state_reset.clone(),
        })
    }

    pub(super) fn reset(&self) -> Option<&nervix_models::WasmStateReset> {
        match self {
            Self::Stateless => None,
            Self::Wasm { reset, .. } => reset.as_ref(),
        }
    }
}

#[derive(Debug, Clone)]
pub(super) struct WasmAckContext {
    pub(super) acks: AckSet,
    pub(super) metadata: RuntimeRecordMetadata,
    pub(super) input_batch: Arc<RuntimeRecordBatch>,
    pub(super) input_row: usize,
}

/// Where a branch's new rows start their acknowledgement roots: the domain's root tracker, which
/// the branch resolves once, when it is created, and never per row.
///
/// A new row carries no share of the rows it was computed from, as a window's result carries none
/// of the rows the window answered as it took them in. Its root counts on the domain's tracker
/// while the row is in motion, so a drain waits for it, and nobody waits for its outcome, as
/// nobody waits for a generator's row. Its branch counts it too, until it is answered.
#[derive(Debug, Clone)]
pub(super) struct NewRowRoots {
    tracker: Arc<AckRootTracker>,
    /// What the branch has in motion on this node. A branch no parametrizer made has no count.
    work: Option<BranchWork>,
    /// Counts a result that is due and has to wait, because the unit rests or a move holds it, or
    /// because the branch has only just come back with it. Such a result is in motion like a
    /// message: the branch isn't drained before it left, and sends it even if it drains meanwhile.
    owed: Option<BranchHold>,
}

impl NewRowRoots {
    pub(super) fn new(tracker: Arc<AckRootTracker>, work: Option<BranchWork>) -> Self {
        Self {
            tracker,
            work,
            owed: None,
        }
    }

    /// Count what the branch is about to make at a time of its own, with no input at hand, for as
    /// long as it is at it.
    pub(super) fn begin(&self, origin: WorkOrigin) -> OwnOutput {
        let Some(work) = &self.work else {
            return OwnOutput::Begun(None);
        };
        if self.owed.is_some() {
            return OwnOutput::Begun(None);
        }
        match work.start(origin) {
            Some(making) => OwnOutput::Begun(Some(making)),
            None => OwnOutput::Refused,
        }
    }

    /// Whether [`Self::begin`] would let the branch make something now.
    pub(super) fn may_begin(&self) -> bool {
        self.owed.is_some() || self.work.as_ref().is_none_or(BranchWork::is_living)
    }

    /// Counts a result the branch owes, made of what `result` names, until it owes none any more.
    /// A branch that drains already makes nothing new, so it owes nothing either.
    pub(super) fn owe(&mut self, result: Option<WorkOrigin>) {
        match (result, &self.work) {
            (Some(origin), Some(work)) if self.owed.is_none() => self.owed = work.start(origin),
            (Some(_), _) => {}
            (None, _) => self.owed = None,
        }
    }

    /// The acknowledgement set of one new row, made of what `origin` names.
    pub(super) fn start(&self, origin: WorkOrigin) -> AckSet {
        let mut acks = AckSet::new_row(&self.tracker);
        if let Some(work) = &self.work {
            acks.hold(work.carry_on(origin));
        }
        acks
    }
}

/// Whether a branch may make something new at a time of its own: a window that closes by its
/// duration, or a guest that asked for a timeout.
pub(super) enum OwnOutput {
    /// It may, and is counted for as long as this hold exists. A branch no parametrizer made has
    /// no count.
    Begun(Option<BranchHold>),
    /// The branch is draining or removed, so it makes nothing new.
    Refused,
}

/// Why a WASM branch answered an input its guest still held as not processed: the branch ended,
/// and with it the guest instance that alone could decide the input.
#[derive(Debug, Clone, thiserror::Error)]
#[error(
    "wasm processor '{}' {branch} ended while its guest still held the input",
    .processor.as_str()
)]
pub(super) struct WasmBranchEnded {
    processor: ModelName,
    branch: BranchScope,
}

/// The inputs a WASM branch's guest holds, by the token the host handed the guest with each:
/// every input the guest received and has not decided yet.
///
/// The guest decides an input by carrying it into an output row, listing it as acknowledged or
/// refused, or reporting an error for it, and a failed callback or checkpoint or the guest's request
/// for a new state lifetime decides every input the branch holds. Until then only the branch's guest
/// instance can decide an input, and that instance ends with the branch: once the branch is
/// evicted, stopped, handed to another node, rebuilt or replaced, nothing will ever decide an input
/// still held here. Dropping the held inputs therefore answers each one as not processed, at once
/// and with the reason, so its source sends it again rather than hearing so only when the last copy
/// of its acknowledgement happens to go away. A branch that keeps running, paused or refreshed,
/// keeps them.
#[derive(Debug)]
pub(super) struct WasmHeldInputs {
    inputs: WasmAckMap,
    ending: WasmBranchEnded,
}

impl WasmHeldInputs {
    pub(super) fn new(processor: ModelName, branch: BranchScope) -> Self {
        Self {
            inputs: WasmAckMap::default(),
            ending: WasmBranchEnded { processor, branch },
        }
    }

    /// Whether one of the held inputs still owes its source an answer. An input that a `DETACHED`
    /// consumer took in owes none. This goes through every input the guest holds.
    pub(super) fn owe_an_answer(&self) -> bool {
        self.inputs.values().any(|input| !input.acks.is_empty())
    }
}

impl std::ops::Deref for WasmHeldInputs {
    type Target = WasmAckMap;

    fn deref(&self) -> &Self::Target {
        &self.inputs
    }
}

impl std::ops::DerefMut for WasmHeldInputs {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.inputs
    }
}

impl Drop for WasmHeldInputs {
    fn drop(&mut self) {
        if self.inputs.is_empty() {
            return;
        }
        let reason = self.ending.to_string();
        for (_, held) in self.inputs.drain() {
            held.acks.no_ack(reason.clone());
        }
    }
}

#[derive(Debug, Clone)]
pub(super) struct BranchTemplate {
    pub(super) revision: ProcessorPlanRevision,
    pub(super) owner: NodeUnitRef,
    pub(super) root_relay: RelayName,
    pub(super) parametrizer: Option<ParametrizerName>,
    pub(super) branch_ttl: Option<Duration>,
    /// The resolved branch share carried by a processor plan. The scheduled parametrizer
    /// partition owns the limit decision; a processor uses this only to refresh its plan.
    pub(super) branch_max_branches: Option<NonZeroUsize>,
    pub(super) relays: HashMap<RelayName, RelayProcessorRelayTemplate>,
    pub(super) processors: HashMap<ModelName, RelayProcessorTemplate>,
    pub(super) wasm_state_reset: Option<nervix_models::WasmStateReset>,
    /// The partition transition this unit's parametrizer is in while keys placed under its previous
    /// count may lie outside their partition; absent for an entity without state per key.
    pub(super) partition_transition: Option<super::partition_claims::UnitPartitionTransition>,
}

impl BranchTemplate {
    /// What the lifecycle that names the branches of `instances`, the unit's own, says about the
    /// partition transition the unit takes part in.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "reads the claimed copy of each branch in one unit's \
                                   lifecycle once per stored lifecycle; it waits for nothing")
    )]
    pub(super) fn stored_transition(
        &self,
        instances: &impl super::branch_lru_state::BranchLifecycle,
    ) -> Option<StoredTransition> {
        let transition = self.partition_transition.as_ref()?;
        Some(instances.stored_transition(transition.epoch))
    }

    /// Whether another unit has the newest state of `key`, so that a lifecycle this processor unit
    /// stored which names the key is outdated. `stored_during` is the partition transition the unit
    /// took part in as it stored that lifecycle.
    ///
    /// The unit stored a lifecycle without a moved key before it confirmed that it forgot the key,
    /// but it can start from an older one: the copy of a replica that was promoted before it had
    /// fetched the newest, or the one a host kept that lost power. A partition transition ends only
    /// once no unit holds a key its partition count places in another one. Outside a transition
    /// such a key therefore goes on in that unit, or has ended there. During a transition that
    /// moves the key back to this unit, it lies in the unit that has to give it up, unless this one
    /// has claimed it by then. An inherited parametrizer's keys are placed by their external
    /// producer, so its partition count tells nothing about them.
    pub(super) fn has_moved_away(
        &self,
        key: &Option<BranchKey>,
        stored_during: Option<PartitionEpochNumber>,
    ) -> bool {
        if let Some(transition) = &self.partition_transition {
            return transition.is_listed_before_its_claim(key, stored_during);
        }
        // Every relay the processor feeds has its exact parametrizer, and the unit's plan binds the
        // services of those relays under the partition count the unit runs with.
        let Some(relay) = self.relays.values().next() else {
            return false;
        };
        relay
            .services
            .partitioning
            .declares_outside(self.owner.unit, key)
    }

    /// Whether other units of the processor may have had this one forget keys, during the partition
    /// transition its parametrizer is in or during an earlier one.
    ///
    /// A single unit has given none away: it is the only one, or it takes keys over from the units
    /// of a previous count, unless a transition is under way.
    pub(super) fn may_have_given_keys_away(&self) -> bool {
        if self.partition_transition.is_some() {
            return true;
        }
        match self.owner.unit.kind() {
            UnitKind::Partition(_) => true,
            UnitKind::Single | UnitKind::Instance(_) => false,
        }
    }
}

#[derive(Debug, Clone)]
pub(super) struct IngestorRouteTemplate {
    pub(super) branch: BranchTemplate,
    pub(super) ack_boundary: BranchAckBoundary,
    pub(super) flush_policy: RuntimeFlushPolicy,
}

#[derive(Debug, Clone)]
pub(super) struct RelayProcessorRelayTemplate {
    pub(super) services: Arc<RelayBoundaryServices>,
}

#[derive(Debug, Clone)]
pub(super) struct RelayProcessorTemplate {
    pub(super) kind: ModelKind,
    pub(super) processor: ModelName,
    pub(super) input_relays: Vec<RelayName>,
    pub(super) input_collect_policies: HashMap<RelayName, RuntimeInputCollectPolicy>,
    pub(super) from_where: HashMap<RelayName, nervix_models::Expression>,
    pub(super) compiled_from_where: HashMap<RelayName, CompiledProgramWithMaterializedInterest>,
    pub(super) filter_where: Option<nervix_models::Expression>,
    pub(super) compiled_filter_where: HashMap<RelayName, CompiledProgramWithMaterializedInterest>,
    pub(super) materialized_state: Vec<nervix_models::MaterializedStateDependency>,
    pub(super) operation: RelayProcessorOperationTemplate,
}

#[derive(Debug, Clone)]
pub(super) enum RelayProcessorOperationTemplate {
    Deduplicator {
        output_routes: RelayProcessorOutputsTemplate,
        deduplicate_on: crate::registry::ProcessorKeyPlan,
        max_time: Duration,
        compiled_key_program: Option<CompiledDeduplicatorKeyProgram>,
    },
    WindowProcessor {
        output_routes: RelayProcessorOutputsTemplate,
        /// The schema every input relay of the processor shares. The aggregates are compiled
        /// against it, and a branch restores the rows its open window retains under it.
        input_schema: Arc<CompiledSchema>,
        width_messages: Option<usize>,
        step_messages: Option<usize>,
        width_duration: Option<Duration>,
        step_duration: Option<Duration>,
        /// The routes' combined aggregate program, which decides whether a changed processor can
        /// keep its live window.
        aggregate: WindowAggregateProgram,
        plan: WindowAccumulatorPlan,
        compiled_aggregates: Vec<CompiledWindowAggregateProgram>,
    },
    Reorderer {
        output_routes: RelayProcessorOutputsTemplate,
        order_by: crate::registry::ProcessorKeyPlan,
        /// What the rows a branch holds are, for the copy it keeps of them.
        held_schemas: Arc<HeldRowSchemas>,
        max_time: Duration,
        compiled_program: Option<CompiledReordererProgram>,
    },
    Correlator {
        output_routes: RelayProcessorOutputsTemplate,
        left_relays: Vec<RelayName>,
        right_relays: Vec<RelayName>,
        correlate_by: crate::registry::CorrelationKeyPlan,
        match_policy: CorrelatorMatchPolicy,
        max_time: Duration,
        timeout_policy: CorrelationTimeoutPolicy,
        compiled_key_programs: Option<CompiledCorrelatorKeyPrograms>,
        compiled_output_programs: Vec<Option<CompiledCorrelatorOutputProgram>>,
        /// The tables every branch saves its waiting records in.
        state_layout: Option<Arc<CorrelatorStateLayout>>,
    },
    Junction {
        output_routes: RelayProcessorOutputsTemplate,
    },
    /// Every inferencer, with or without `STATE`: its model runs once for each admitted batch,
    /// before any route.
    Inferencer {
        output_routes: RelayProcessorOutputsTemplate,
        resource: ResourceName,
        resource_version: u64,
        file: String,
        /// The model inputs the VM evaluates for every message; a state field reaches the model
        /// through `state`.
        inputs: Vec<crate::registry::InferencerMessageInputPlan>,
        output_schema: Vec<InferencerTensorDeclaration>,
        mode: InferencerExecutionMode,
        /// What every branch's session keeps of a model run's working memory for its next run.
        working_memory: nervix_models::InferencerWorkingMemory,
        state: Option<crate::registry::InferencerStatePlan>,
        compiled_input_program: Box<CompiledInferencerInputProgram>,
        /// Prepared once the template's programs are bound, before the revision is published.
        prepared: Option<Arc<PreparedInference>>,
    },
    WasmProcessor {
        output_routes: RelayProcessorOutputsTemplate,
        resource: ResourceName,
        resource_version: u64,
        file: String,
        limits: nervix_models::WasmProcessorLimits,
        rejected_state_policy: nervix_models::WasmRejectedStatePolicy,
        compiled: Option<WasmCompiledBranchProcessor>,
    },
}

#[derive(Debug, Clone)]
pub(super) struct RelayProcessorOutputsTemplate {
    pub(super) routes: Vec<RelayProcessorOutputTemplate>,
}

#[derive(Debug, Clone)]
pub(super) struct RelayProcessorOutputTemplate {
    pub(super) output_relay: RelayName,
    pub(super) construction: nervix_models::RouteConstruction,
    pub(super) flush_policy: Option<RuntimeFlushPolicy>,
    pub(super) compiled_program: Option<CompiledProgramWithMaterializedInterest>,
}

#[derive(Debug)]
pub(super) struct RelayProcessorNode {
    pub(super) unit: nervix_models::Unit,
    pub(super) kind: ModelKind,
    pub(super) processor: ModelName,
    pub(super) input_relays: Vec<RelayName>,
    pub(super) input_collectors: HashMap<RelayName, RuntimeInputCollector>,
    pub(super) from_where: HashMap<RelayName, nervix_models::Expression>,
    pub(super) compiled_from_where: HashMap<RelayName, CompiledProgramWithMaterializedInterest>,
    pub(super) filter_where: Option<nervix_models::Expression>,
    pub(super) materialized_state: Vec<nervix_models::MaterializedStateDependency>,
    pub(super) pending_materialized: VecDeque<PendingMaterializedBatch>,
    pub(super) compiled_filter_where: HashMap<RelayName, CompiledProgramWithMaterializedInterest>,
    pub(super) operation: RelayProcessorOperationNode,
    pub(super) applied_revision: ProcessorPlanRevision,
    /// The node's installed remote acknowledgement timing, kept from the branch's creation. The
    /// processor reads its committed alive interval here once work it holds waits. It is the
    /// processor's own handle because its correlator dispatch borrows the whole branch meanwhile.
    pub(super) remote_ack_timing: SharedRemoteAckTiming,
    /// The node's line for route and collect buffers, resolved when the processor was bound, which
    /// its input collectors and output routes report what they hold to.
    pub(super) held_buffers: nervix_execution::HeldLine,
}

#[derive(Debug)]
pub(super) enum RelayProcessorOperationNode {
    Deduplicator {
        output_routes: RelayProcessorOutputsNode,
        deduplicate_on: crate::registry::ProcessorKeyPlan,
        max_time: Duration,
        compiled_key_program: Option<Box<CompiledDeduplicatorKeyProgram>>,
        keyspace: DeduplicatorKeyspace,
    },
    WindowProcessor {
        output_routes: RelayProcessorOutputsNode,
        width_messages: Option<usize>,
        step_messages: Option<usize>,
        width_duration: Option<Duration>,
        step_duration: Option<Duration>,
        aggregate: WindowAggregateProgram,
        plan: WindowAccumulatorPlan,
        compiled_aggregates: Vec<CompiledWindowAggregateProgram>,
        state: WindowProcessorState,
        replicated_state: Arc<ReplicatedWindowProcessorState>,
        result_roots: NewRowRoots,
        /// When the branch continued from a running copy, the domain time it was published at,
        /// until the restore that built the branch takes it to report the recovery.
        continued_from: Option<Timestamp>,
    },
    Reorderer {
        output_routes: RelayProcessorOutputsNode,
        order_by: crate::registry::ProcessorKeyPlan,
        max_time: Duration,
        compiled_program: Option<Box<CompiledReordererProgram>>,
        /// What each route holds. Every batch the branch takes reaches every route, and a route
        /// releases everything it holds at once, so each route holds the newest batches of the
        /// route that holds the most.
        output_buffers: Vec<ReordererOutputBuffer>,
        arrival_sequence: u64,
        /// The copy of what the routes hold that outlives this branch task.
        held_copy: HeldRowsCopy,
    },
    Correlator {
        output_routes: RelayProcessorOutputsNode,
        left_relays: Vec<RelayName>,
        right_relays: Vec<RelayName>,
        correlate_by: crate::registry::CorrelationKeyPlan,
        match_policy: CorrelatorMatchPolicy,
        max_time: Duration,
        timeout_policy: CorrelationTimeoutPolicy,
        compiled_key_programs: Option<Box<CompiledCorrelatorKeyPrograms>>,
        compiled_output_programs: Vec<Option<Box<CompiledCorrelatorOutputProgram>>>,
        /// Behind its own allocation, as the index of waiting records by key is much larger than
        /// what any other kind keeps inline.
        state: Box<CorrelatorBranchState>,
        /// Publishes the waiting records for the branch's saved copies.
        publisher: WaitingRecordsPublisher,
    },
    Junction {
        output_routes: RelayProcessorOutputsNode,
    },
    Inferencer {
        output_routes: RelayProcessorOutputsNode,
        resource: ResourceName,
        resource_version: u64,
        file: String,
        compiled_input_program: Box<CompiledInferencerInputProgram>,
        prepared: Arc<PreparedInference>,
        /// The branch's one native session, and the tensors it carries when the inferencer
        /// declares `STATE`.
        session: Box<InferenceSession>,
    },
    WasmProcessor {
        output_routes: RelayProcessorOutputsNode,
        resource: ResourceName,
        resource_version: u64,
        file: String,
        limits: nervix_models::WasmProcessorLimits,
        rejected_state_policy: nervix_models::WasmRejectedStatePolicy,
        compiled: Option<WasmCompiledBranchProcessor>,
        instance: Option<Box<WasmLiveInstance>>,
        replicated_state: Arc<ReplicatedWasmProcessorState>,
        /// The lifetime of this branch, which every save of its guest names. Unparametrized work
        /// names none.
        lifetime: nervix_branches::BranchLifetime,
        /// The inputs the guest holds undecided, which the branch's end answers as not processed.
        ack_map: WasmHeldInputs,
        next_ack_token: u64,
        pending: Vec<RelayRecordBatch>,
        /// Where the rows the guest builds without carrying any input start their roots.
        result_roots: NewRowRoots,
        /// Closed once this branch's guest asks for a new state lifetime, and open for as long as
        /// the branch runs in the one it has.
        state_reset: WasmGuestStateResetFence,
        /// The saved revision whose lazy guest instantiation failed when a restored timeout fell
        /// due, preventing a tight retry loop until a newer save or input arrives.
        failed_timeout_revision: Option<nervix_models::CheckpointRevision>,
    },
}

/// Every way compiling the VM programs a stateful processor runs fails. The programs belong to the
/// processor family rather than to one processor, so every processor's compilation reports here.
#[derive(Debug, thiserror::Error)]
pub(super) enum ProcessorCompileError {
    #[error("inferencer '{}' tensor name '{tensor}' is not a valid field", .processor.as_str())]
    InferencerTensorField {
        processor: ModelName,
        tensor: String,
    },
    #[error("inferencer '{}' INPUTS mapping is invalid", .processor.as_str())]
    InferencerInputsMapping { processor: ModelName },
    #[error("inferencer '{}' INPUTS compile failed", .processor.as_str())]
    InferencerInputsCompile { processor: ModelName },
    #[error("window aggregate output relay '{}' has no runtime schema", .relay.as_str())]
    WindowOutputSchema { relay: RelayName },
    #[error("window aggregate requires at least one input relay")]
    WindowWithoutInput,
    #[error("window aggregate input relay '{}' has no runtime schema", .relay.as_str())]
    WindowInputSchema { relay: RelayName },
    #[error("window aggregate route to '{}' failed to compile", .relay.as_str())]
    WindowRoute { relay: RelayName },
    #[error(
        "deduplicator '{}' requires at least one field in its key schema",
        .processor.as_str()
    )]
    DeduplicatorWithoutKeys { processor: ModelName },
    #[error("deduplicator '{}' DEDUPLICATE ON program is invalid", .processor.as_str())]
    DeduplicatorKeyProgram { processor: ModelName },
    #[error("correlator '{}' CORRELATE BY {side} program is invalid", .processor.as_str())]
    CorrelatorKeyProgram {
        processor: ModelName,
        side: nervix_models::CorrelatorSide,
    },
    #[error(
        "correlator '{}' TO output '{}' is invalid",
        .processor.as_str(),
        .relay.as_str()
    )]
    CorrelatorOutputInvalid {
        processor: ModelName,
        relay: RelayName,
    },
    #[error(
        "correlator '{}' TO output '{}' must contain SET assignments and may contain WHERE",
        .processor.as_str(),
        .relay.as_str()
    )]
    CorrelatorOutputShape {
        processor: ModelName,
        relay: RelayName,
    },
    #[error(
        "correlator '{}' TO output '{}' compile failed",
        .processor.as_str(),
        .relay.as_str()
    )]
    CorrelatorOutputCompile {
        processor: ModelName,
        relay: RelayName,
    },
}

/// Every way resolving a stateful processor's materialized dependencies for one branch fails.
#[derive(Debug, thiserror::Error)]
pub(super) enum ProcessorMaterializedError {
    #[error("failed to read the domain routing ({branch})")]
    DomainRouting { branch: BranchScope },
    #[error("failed to resolve materialized dependencies ({branch})")]
    Resolve { branch: BranchScope },
    #[error(
        "materialized state a REQUIRED SKIP dependency needs was evicted after the batch was \
         admitted ({branch})"
    )]
    EvictedRequiredSkip { branch: BranchScope },
    #[error(
        "materialized state a REQUIRED WAIT dependency awaits was evicted after the batch was \
         admitted ({branch})"
    )]
    EvictedRequiredWait { branch: BranchScope },
}

/// A stateful processor failed to publish the live state its branch task owns.
#[derive(Debug, thiserror::Error)]
#[error("failed to publish processor live state ({branch})")]
pub(super) struct ProcessorLiveStateError {
    pub(super) branch: BranchScope,
}

/// An inferencer's `INPUTS`, compiled once into the program that maps an admitted batch to the
/// model's message input tensors, one column per tensor in declaration order. A row the program
/// refuses carries the structured error of its failing mapping.
#[derive(Debug, Clone)]
pub(super) struct CompiledInferencerInputProgram {
    pub(super) program: CompiledProgramWithMaterializedInterest,
}

impl CompiledInferencerInputProgram {
    pub(super) fn compile(
        processor: &ModelName,
        mappings: &[crate::registry::InferencerMessageInputPlan],
        input_schema: &CompiledSchema,
        udfs: Option<&UdfExecutor>,
        vm_settings: nervix_vm::VmSettings,
    ) -> error_stack::Result<Self, ProcessorCompileError> {
        let mut assignments = Vec::with_capacity(mappings.len());
        for mapping in mappings {
            let target = FieldName::parse(&mapping.tensor).change_context_lazy(|| {
                ProcessorCompileError::InferencerTensorField {
                    processor: processor.clone(),
                    tensor: mapping.tensor.clone(),
                }
            })?;
            assignments.push(Assignment {
                target: AssignmentTarget::bare(target),
                value: mapping.expression.clone(),
            });
        }
        let output_schema = StdArc::new(arrow_schema::Schema::new(
            mappings
                .iter()
                .map(|mapping| {
                    arrow_schema::Field::new(
                        &mapping.tensor,
                        mapping.schema.message_type().arrow_data_type(),
                        false,
                    )
                })
                .collect::<Vec<_>>(),
        ));
        let parsed = lower_declared_route_construction(
            &RouteConstruction {
                assignments,
                ..RouteConstruction::default()
            },
            SemanticScopePolicy::read_write("input", "mapped_input"),
            &output_schema,
        )
        .change_context_lazy(|| ProcessorCompileError::InferencerInputsMapping {
            processor: processor.clone(),
        })?;
        let input_sensitivity = input_schema.vm_sensitivity();
        let output_sensitivity = VmSchemaSensitivity::from_sensitive_fields(
            mappings
                .iter()
                .filter(|mapping| {
                    super::expression_reads_sensitive_source(
                        &mapping.expression,
                        &input_sensitivity,
                    )
                })
                .map(|mapping| mapping.tensor.clone()),
        );
        let program = compile_vm_program(
            &parsed,
            output_schema.clone(),
            output_sensitivity.clone(),
            [
                VmCompileBinding::readonly("input", input_schema.arrow_schema())
                    .with_sensitivity(input_sensitivity),
                VmCompileBinding::writeonly("mapped_input", output_schema)
                    .with_sensitivity(output_sensitivity),
            ],
            super::runtime_udf_compile_options(
                udfs,
                VmCompileOptions {
                    settings: vm_settings,
                    output_mode: VmOutputMode::ExplicitOnly,
                    ..VmCompileOptions::default()
                },
            ),
        )
        .change_context_lazy(|| ProcessorCompileError::InferencerInputsCompile {
            processor: processor.clone(),
        })?;
        let error_sites = super::vm_compile::compiled_message_error_sites(
            &parsed,
            &vec![MessageErrorOperation::Inferencer; mappings.len()],
            None,
        )
        .change_context_lazy(|| ProcessorCompileError::InferencerInputsCompile {
            processor: processor.clone(),
        })?;
        Ok(Self {
            program: CompiledProgramWithMaterializedInterest {
                compiled: Arc::new(program),
                materialized_interest: super::MaterializedProgramInterest::default(),
                output_namespace_input: super::vm_compile::OutputNamespaceInput::Uninitialized,
                lookup_hash_maps: Vec::new(),
                error_sites,
            },
        })
    }
}

impl RelayProcessorOperationNode {
    /// Rows a reorderer holds until their release time, or records a correlator holds until their
    /// partner arrives; other operations hold none this way. A window's rows are state it
    /// confirmed as it took them in.
    pub(super) fn held_rows(&self) -> usize {
        match self {
            Self::Reorderer { output_buffers, .. } => {
                let mut rows = 0_usize;
                for buffer in output_buffers {
                    let buffer_rows = usize::try_from(buffer.held_rows())
                        .assured("rows a node holds in memory fit its address space");
                    rows = rows
                        .checked_add(buffer_rows)
                        .assured("rows a node holds in memory are fewer than usize::MAX");
                }
                rows
            }
            Self::Correlator { state, .. } => state.waiting_records(),
            Self::Deduplicator { .. }
            | Self::WindowProcessor { .. }
            | Self::Junction { .. }
            | Self::Inferencer { .. }
            | Self::WasmProcessor { .. } => 0,
        }
    }

    /// Whether the operation holds a record that waits for what only other input brings, while its
    /// source waits for the answer: a correlator until the partner arrives, or a WASM guest that has
    /// not decided its input. A resting unit can have left that other input, so a paused domain's
    /// drain needs to know. What a reorderer holds leaves at its own time, whatever else arrives.
    ///
    /// A guest is only looked at on the courses its unit can be on while a paused domain drains,
    /// because that goes through every input it holds.
    pub(super) fn holds_waiting_record(&self, course: UnitCourse) -> bool {
        match self {
            Self::Correlator { state, .. } => state.owes_an_answer(),
            Self::WasmProcessor { ack_map, .. } => match course {
                UnitCourse::Rests | UnitCourse::Ends => ack_map.owe_an_answer(),
                UnitCourse::RunsOn
                | UnitCourse::Replaced
                | UnitCourse::HandedOver
                | UnitCourse::Dropped => false,
            },
            Self::Deduplicator { .. }
            | Self::WindowProcessor { .. }
            | Self::Junction { .. }
            | Self::Reorderer { .. }
            | Self::Inferencer { .. } => false,
        }
    }

    /// Whether the operation's WASM guest took input in since it was last asked to flush, so it can
    /// hold rows that nothing else of the operation shows.
    pub(super) fn has_unflushed_guest(&self) -> bool {
        match self.live_guest() {
            Some(live) => live.took_input_since_its_flush(),
            None => false,
        }
    }

    /// Whether anything ran the operation's WASM guest since it was last asked to flush, so a flush
    /// can release something.
    pub(super) fn guest_ran_since_its_flush(&self) -> bool {
        match self.live_guest() {
            Some(live) => live.ran_since_its_flush(),
            None => false,
        }
    }

    fn live_guest(&self) -> Option<&WasmLiveInstance> {
        match self {
            Self::WasmProcessor { instance, .. } => instance.as_deref(),
            Self::Deduplicator { .. }
            | Self::WindowProcessor { .. }
            | Self::Junction { .. }
            | Self::Reorderer { .. }
            | Self::Correlator { .. }
            | Self::Inferencer { .. } => None,
        }
    }

    pub(super) fn output_routes(&self) -> &RelayProcessorOutputsNode {
        match self {
            Self::Deduplicator { output_routes, .. }
            | Self::WindowProcessor { output_routes, .. }
            | Self::Reorderer { output_routes, .. }
            | Self::Correlator { output_routes, .. }
            | Self::Junction { output_routes, .. }
            | Self::Inferencer { output_routes, .. }
            | Self::WasmProcessor { output_routes, .. } => output_routes,
        }
    }

    /// Every relay the operation sends records to: each route's relay and, for a correlator, each
    /// side's `SEND TO` timeout relay, which receives that side's records that time out
    /// unmatched. The registry plans a timeout relay beside the routes, never as one of them.
    pub(super) fn sent_relays(&self) -> Vec<&RelayName> {
        let mut relays = Vec::new();
        for output in &self.output_routes().routes {
            relays.push(&output.relay);
        }
        if let Self::Correlator { timeout_policy, .. } = self {
            for action in [&timeout_policy.left, &timeout_policy.right] {
                if let CorrelationTimeoutAction::SendTo { relay } = action {
                    relays.push(relay);
                }
            }
        }
        relays
    }

    pub(super) fn output_routes_mut(&mut self) -> &mut RelayProcessorOutputsNode {
        match self {
            Self::Deduplicator { output_routes, .. }
            | Self::WindowProcessor { output_routes, .. }
            | Self::Reorderer { output_routes, .. }
            | Self::Correlator { output_routes, .. }
            | Self::Junction { output_routes, .. }
            | Self::Inferencer { output_routes, .. }
            | Self::WasmProcessor { output_routes, .. } => output_routes,
        }
    }
}

/// One window route's aggregate program compiled for its relays, placed among the window's
/// demands.
#[derive(Debug, Clone)]
pub(super) struct CompiledWindowAggregateProgram {
    pub(super) route: CompiledWindowRoute,
    /// For each field of the route's output schema, in schema order, the index of the route
    /// assignment that initializes it.
    pub(super) field_assignments: Vec<Option<usize>>,
    /// How many demands the routes written before this one declared.
    pub(super) demand_offset: usize,
}

impl CompiledWindowAggregateProgram {
    pub(super) fn output_schema<'a>(
        relay: &RelayName,
        schemas: &'a HashMap<RelayName, Arc<CompiledSchema>>,
    ) -> error_stack::Result<&'a CompiledSchema, ProcessorCompileError> {
        let schema = schemas.get(relay).ok_or_else(|| {
            Report::new(ProcessorCompileError::WindowOutputSchema {
                relay: relay.clone(),
            })
        })?;
        Ok(schema)
    }

    #[cfg(any(test, feature = "benchmarks"))]
    pub(super) fn compile(
        aggregate: &WindowAggregateProgram,
        input_relays: &[RelayName],
        output_relay: &RelayName,
        relay_schemas: &HashMap<RelayName, Arc<CompiledSchema>>,
        udfs: Option<&UdfExecutor>,
        vm_options: VmCompileOptions,
    ) -> error_stack::Result<Self, ProcessorCompileError> {
        let output_schema = Self::output_schema(output_relay, relay_schemas)?;
        Self::compile_for_output(
            aggregate,
            input_relays,
            output_relay,
            output_schema,
            relay_schemas,
            udfs,
            vm_options,
        )
    }

    pub(super) fn compile_for_output(
        aggregate: &WindowAggregateProgram,
        input_relays: &[RelayName],
        output_relay: &RelayName,
        output_schema: &CompiledSchema,
        relay_schemas: &HashMap<RelayName, Arc<CompiledSchema>>,
        udfs: Option<&UdfExecutor>,
        vm_options: VmCompileOptions,
    ) -> error_stack::Result<Self, ProcessorCompileError> {
        let input_relay = input_relays
            .first()
            .ok_or_else(|| Report::new(ProcessorCompileError::WindowWithoutInput))?;
        let input_schema = relay_schemas.get(input_relay).ok_or_else(|| {
            Report::new(ProcessorCompileError::WindowInputSchema {
                relay: input_relay.clone(),
            })
        })?;
        let input_arrow_schema = input_schema.arrow_schema();
        let input_sensitivity = input_schema.vm_sensitivity();
        let output_arrow_schema = output_schema.arrow_schema();
        let output_sensitivity = output_schema.vm_sensitivity();
        let route = CompiledWindowRoute::compile(
            aggregate,
            WindowRouteSchemas {
                input: &input_arrow_schema,
                input_sensitivity: &input_sensitivity,
                readable: &[],
                output: &output_arrow_schema,
                output_sensitivity: &output_sensitivity,
            },
            &super::runtime_udf_compile_options(udfs, vm_options),
        )
        .change_context_lazy(|| ProcessorCompileError::WindowRoute {
            relay: output_relay.clone(),
        })?;
        let mut assignment_by_field = HashMap::default();
        for (index, assignment) in route.assignments.iter().enumerate() {
            assignment_by_field.insert(assignment.field.as_str(), index);
        }
        let field_assignments = output_arrow_schema
            .fields()
            .iter()
            .map(|field| assignment_by_field.get(field.name().as_str()).copied())
            .collect();
        Ok(Self {
            route,
            field_assignments,
            demand_offset: 0,
        })
    }

    pub(super) fn with_demand_offset(mut self, demand_offset: usize) -> Self {
        self.demand_offset = demand_offset;
        self
    }
}

#[derive(Debug, Clone)]
pub(super) struct RelayProcessorOutputsNode {
    pub(super) routes: Vec<RelayProcessorOutputNode>,
}

impl RelayProcessorOutputsNode {
    pub(super) fn buffer_deadlines(&self) -> Vec<BranchBufferDeadline> {
        self.routes
            .iter()
            .filter_map(|output| output.flush_timer.deadline())
            .collect()
    }
}

#[derive(Debug, Clone)]
pub(super) struct RelayProcessorOutputNode {
    pub(super) relay: RelayName,
    pub(super) construction: nervix_models::RouteConstruction,
    pub(super) flush_policy: Option<RuntimeFlushPolicy>,
    pub(super) pending: Vec<RelayRecordBatch>,
    pub(super) flush_timer: BranchBufferTimer,
    pub(super) compiled_program: Option<CompiledProgramWithMaterializedInterest>,
    /// What `pending` carries, in the node's line for route and collect buffers.
    pub(super) held: super::held_batches::HeldBatches,
}

impl RelayProcessorOutputNode {
    pub(super) fn schedule_input_flush(
        &mut self,
        clock: &DomainClock,
        snapshot: &DomainExecutionSnapshot,
        pending_bytes: u64,
    ) -> BranchBufferTimingResult<Option<bool>> {
        let Some(policy) = self.flush_policy else {
            return Ok(None);
        };
        self.flush_timer.arm_flush(policy, clock, snapshot)?;
        Ok(Some(
            self.flush_timer.is_due(clock, snapshot)?
                || policy.size_boundary_reached(pending_bytes),
        ))
    }

    pub(super) fn flush_deadline_due(
        &self,
        clock: &DomainClock,
        snapshot: &DomainExecutionSnapshot,
    ) -> BranchBufferTimingResult<bool> {
        self.flush_timer.is_due(clock, snapshot)
    }

    pub(super) fn clear_flush_timer(&mut self) {
        self.flush_timer.clear();
    }

    pub(super) fn enqueue(
        &mut self,
        mut batch: RelayRecordBatch,
        clock: &DomainClock,
        snapshot: &DomainExecutionSnapshot,
    ) -> BranchBufferTimingResult<bool> {
        // The route's output is new: its buffers count in the node's total from here, and its
        // bytes in the buffers' line until the route flushes it.
        self.held.take(&mut batch);
        self.pending.push(batch);
        let Some(policy) = self.flush_policy else {
            return Ok(true);
        };
        self.flush_timer.arm_flush(policy, clock, snapshot)?;
        Ok(self.flush_timer.is_due(clock, snapshot)?
            || policy.size_boundary_reached(
                self.pending
                    .iter()
                    .map(RelayRecordBatch::estimated_bytes)
                    .sum::<u64>(),
            ))
    }

    pub(super) fn flush_due(
        &self,
        clock: &DomainClock,
        snapshot: &DomainExecutionSnapshot,
    ) -> BranchBufferTimingResult<bool> {
        if self.pending.is_empty() {
            return Ok(false);
        }
        self.flush_timer.is_due(clock, snapshot)
    }

    pub(super) fn take_pending(&mut self) -> Vec<RelayRecordBatch> {
        self.flush_timer.clear();
        self.held.release_all();
        std::mem::take(&mut self.pending)
    }
}

#[derive(Debug, Clone)]
pub(super) struct CompiledReordererProgram {
    pub(super) program: Arc<VmCompiledProgram>,
    pub(super) key_column_offset: usize,
    pub(super) key_count: usize,
    /// What each `SET` assignment of the key reports when it cannot be computed for a row.
    pub(super) part_errors: KeyPartErrors,
}

/// The key one side of a correlator constructs for the records that arrive on it: the program that
/// computes the key's fields in schema order, and what each written assignment reports when it
/// cannot be computed for a record.
#[derive(Debug, Clone)]
pub(super) struct CompiledCorrelatorKeyProgram {
    pub(super) program: Arc<VmCompiledProgram>,
    pub(super) key_count: usize,
    pub(super) part_errors: KeyPartErrors,
}

/// A correlator's compiled `CORRELATE BY`: the key program of each side.
#[derive(Debug, Clone)]
pub(super) struct CompiledCorrelatorKeyPrograms {
    pub(super) left: CompiledCorrelatorKeyProgram,
    pub(super) right: CompiledCorrelatorKeyProgram,
}

impl CompiledCorrelatorKeyPrograms {
    pub(super) fn side(
        &self,
        side: nervix_models::CorrelatorSide,
    ) -> &CompiledCorrelatorKeyProgram {
        match side {
            nervix_models::CorrelatorSide::Left => &self.left,
            nervix_models::CorrelatorSide::Right => &self.right,
        }
    }
}

#[derive(Debug, Clone)]
pub(super) struct CompiledCorrelatorOutputProgram {
    pub(super) program: CompiledProgramWithMaterializedInterest,
}

#[derive(Debug)]
pub(super) struct ReordererRowOrder {
    pub(super) key: Vec<ReorderKeyPart>,
    pub(super) arrival_sequence: u64,
}

/// One set of ordering keys, shared by every output route for the incoming batch and by
/// immutable pending-row views. The allocation is charged once until its last reader drops it.
#[derive(Debug)]
pub(super) struct ReordererOrdering {
    rows: Vec<ReordererRowOrder>,
    private_bytes: u64,
    _held: Option<nervix_execution::HeldBytes>,
}

impl ReordererOrdering {
    pub(super) fn new(
        rows: Vec<ReordererRowOrder>,
        line: Option<&nervix_execution::HeldLine>,
    ) -> Self {
        use super::state_memory::slots;
        let mut bytes = slots::<ReordererRowOrder>(rows.capacity());
        for row in &rows {
            bytes += slots::<ReorderKeyPart>(row.key.capacity());
            for part in &row.key {
                bytes += part.private_heap_bytes();
            }
        }
        Self {
            rows,
            private_bytes: bytes,
            _held: line.map(|line| line.hold(bytes)),
        }
    }

    pub(super) fn private_bytes(&self) -> u64 {
        self.private_bytes
    }
}

impl std::ops::Deref for ReordererOrdering {
    type Target = [ReordererRowOrder];

    fn deref(&self) -> &Self::Target {
        &self.rows
    }
}

#[derive(Debug)]
struct ReordererPendingBatch {
    pub(super) received_at: Timestamp,
    pub(super) row_order: Arc<ReordererOrdering>,
    pub(super) batch: RelayRecordBatch,
}

#[derive(Debug, thiserror::Error)]
pub(super) enum ReordererOutputBatchError {
    #[error("reorderer buffered {arrow_rows} Arrow rows with {ordering_keys} ordering keys")]
    OrderingKeyCount {
        arrow_rows: usize,
        ordering_keys: usize,
    },
    #[error("reorderer buffered row count overflowed usize")]
    RowCountOverflow,
    #[error("cannot order an empty reorderer output buffer")]
    Empty,
    #[error("failed to concatenate buffered reorderer batches")]
    Concatenate,
    #[error("failed to reorder the buffered relay batch")]
    Reorder,
}

/// A reorderer flush that failed, together with every batch the buffer held. The caller resolves
/// the ACKs those batches carry, so a failure that dropped one would strand them.
#[derive(Debug)]
pub(super) struct ReordererOutputBatchFailure {
    pub(super) error: Report<ReordererOutputBatchError>,
    pub(super) batches: Vec<RelayRecordBatch>,
}

impl ReordererOutputBatchFailure {
    /// Fail a flush while handing every buffered batch back to the caller.
    fn retaining(
        error: ReordererOutputBatchError,
        pending: Vec<ReordererPendingBatch>,
    ) -> Box<Self> {
        Box::new(Self {
            error: Report::new(error),
            batches: pending.into_iter().map(|pending| pending.batch).collect(),
        })
    }
}

#[derive(Debug, Default)]
pub(super) struct ReordererOutputBuffer {
    pending: Vec<ReordererPendingBatch>,
    estimated_bytes: u64,
    /// The rows of every batch the route holds, kept as batches arrive and leave, so the branch
    /// reports them without walking its batches.
    held_rows: u64,
    /// What an inspection reads of the batches the route holds, kept in step with `pending`, so
    /// the branch answers one with a copy taken in constant time at any event boundary.
    held: HeldRowsJournal<HeldReordererBatch>,
}

impl ReordererOutputBuffer {
    pub(super) fn counted(line: &nervix_execution::HeldLine) -> Self {
        Self {
            held: HeldRowsJournal::counted(line),
            ..Self::default()
        }
    }

    pub(super) fn private_state_bytes(&self) -> u64 {
        super::state_memory::slots::<ReordererPendingBatch>(self.pending.capacity())
    }

    pub(super) fn push(
        &mut self,
        batch: RelayRecordBatch,
        row_order: Arc<ReordererOrdering>,
        received_at: Timestamp,
    ) {
        self.estimated_bytes = self
            .estimated_bytes
            .checked_add(batch.estimated_bytes())
            .assured("both counts estimate bytes of batches this node already holds in memory");
        let batch_rows = u64::try_from(batch.record_batch().num_rows())
            .assured("an addressable row count fits u64");
        self.held_rows = self
            .held_rows
            .checked_add(batch_rows)
            .assured("rows a node holds in memory are fewer than 2^64");
        self.held
            .hold(HeldReordererBatch::of(&batch, &row_order, received_at));
        self.pending.push(ReordererPendingBatch {
            received_at,
            row_order,
            batch,
        });
    }

    pub(super) fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }

    /// How many batches this route holds.
    pub(super) fn held_batches(&self) -> usize {
        self.pending.len()
    }

    pub(super) fn first_received_at(&self) -> Option<Timestamp> {
        self.pending.first().map(|pending| pending.received_at)
    }

    pub(super) fn estimated_bytes(&self) -> u64 {
        self.estimated_bytes
    }

    /// The rows of every batch this route holds.
    pub(super) fn held_rows(&self) -> u64 {
        self.held_rows
    }

    /// The batches this route holds now, as an inspection reads them; later changes of the route
    /// never reach it.
    pub(super) fn held_snapshot(&mut self) -> HeldRowsSnapshot<HeldReordererBatch> {
        self.held.snapshot()
    }

    pub(super) fn acks(&self) -> impl Iterator<Item = &AckSet> {
        self.pending
            .iter()
            .flat_map(|pending| pending.batch.acks.iter())
    }

    pub(super) fn has_acknowledgements(&self) -> bool {
        self.pending
            .iter()
            .any(|pending| pending.batch.acks.iter().any(|acks| !acks.is_empty()))
    }

    pub(super) fn ack_alive(&self) {
        for pending in &self.pending {
            for acknowledgement in &pending.batch.acks {
                acknowledgement.ack_alive();
            }
        }
    }

    pub(super) fn clear(&mut self) {
        self.pending.clear();
        self.estimated_bytes = 0;
        self.held_rows = 0;
        self.held.clear();
    }

    pub(super) fn take_ordered_batch(
        &mut self,
    ) -> Result<RelayRecordBatch, Box<ReordererOutputBatchFailure>> {
        // The buffer empties here whether or not ordering succeeds, so every failure below hands
        // the drained batches back and their ACKs stay owned by exactly one place.
        self.estimated_bytes = 0;
        self.held_rows = 0;
        self.held.clear();
        let pending = std::mem::take(&mut self.pending);

        // Every buffered batch must carry one ordering key per Arrow row. Walking the buffer in
        // order makes the first batch that disagrees the failure the caller reports, and counts
        // the rows the ordered output will hold on the way.
        let mut row_count = 0_usize;
        for index in 0..pending.len() {
            let buffered = &pending[index];
            let arrow_rows = buffered.batch.batch.batch().num_rows();
            let ordering_keys = buffered.row_order.len();
            if ordering_keys != arrow_rows {
                let error = ReordererOutputBatchError::OrderingKeyCount {
                    arrow_rows,
                    ordering_keys,
                };
                return Err(ReordererOutputBatchFailure::retaining(error, pending));
            }
            let Some(total) = row_count.checked_add(arrow_rows) else {
                let error = ReordererOutputBatchError::RowCountOverflow;
                return Err(ReordererOutputBatchFailure::retaining(error, pending));
            };
            row_count = total;
        }
        if row_count == 0 {
            let error = ReordererOutputBatchError::Empty;
            return Err(ReordererOutputBatchFailure::retaining(error, pending));
        }

        // One permutation for the whole flush, expressed in the row space the concatenation below
        // produces.
        let permutation = Self::ordering_permutation(&pending, row_count);

        let batches = pending
            .into_iter()
            .map(|pending| pending.batch)
            .collect::<Vec<_>>();
        let concatenated = match RelayRecordBatch::concat_preserving(batches) {
            Ok(concatenated) => concatenated,
            Err(failure) => {
                let failure = *failure;
                return Err(Box::new(ReordererOutputBatchFailure {
                    error: failure
                        .error
                        .change_context(ReordererOutputBatchError::Concatenate),
                    batches: failure.preserved,
                }));
            }
        };

        // Applying the permutation moves the Arrow columns and every sidecar together, so a
        // failure here returns the single batch that now carries all the buffered ACKs.
        match concatenated.into_reordered(&permutation) {
            Ok(ordered) => Ok(ordered),
            Err(failure) => {
                let failure = *failure;
                Err(Box::new(ReordererOutputBatchFailure {
                    error: failure
                        .error
                        .change_context(ReordererOutputBatchError::Reorder),
                    batches: vec![failure.batch],
                }))
            }
        }
    }

    /// The permutation the flush applies, given as the concatenated row each ordered row reads
    /// from. `row_count` is the row total the validation above counted for the same buffer.
    fn ordering_permutation(pending: &[ReordererPendingBatch], row_count: usize) -> Vec<usize> {
        /// One buffered row waiting to be placed: the row concatenation gives it, and the key and
        /// arrival sequence that decide where the ordered output puts it.
        struct BufferedRow<'a> {
            row: usize,
            order: &'a ReordererRowOrder,
        }

        // Rows are addressed in the concatenated row space, where buffer order decides each
        // batch's offset exactly as the concatenation lays the batches out. Every offset stays
        // below `row_count`, which the count above already proved fits in `usize`.
        let mut rows = Vec::with_capacity(row_count);
        let mut offset = 0_usize;
        for buffered in pending {
            for (row_in_batch, order) in buffered.row_order.iter().enumerate() {
                rows.push(BufferedRow {
                    row: offset + row_in_batch,
                    order,
                });
            }
            offset += buffered.row_order.len();
        }

        // Ordering key first, then arrival sequence, then the concatenated row itself, so rows
        // that agree on both keep the order the buffer received them in.
        rows.sort_by(|left, right| {
            left.order
                .key
                .cmp(&right.order.key)
                .then(
                    left.order
                        .arrival_sequence
                        .cmp(&right.order.arrival_sequence),
                )
                .then(left.row.cmp(&right.row))
        });

        rows.into_iter().map(|buffered| buffered.row).collect()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) enum ReorderKeyPart {
    Null,
    Boolean(bool),
    Int64(i64),
    UInt64(u64),
    Float32(OrderedFloat<f32>),
    Float64(OrderedFloat<f64>),
    Utf8(String),
    Bytes(Vec<u8>),
    Datetime(i64),
    /// A `DURATION`, as its signed count of nanoseconds.
    Duration(i64),
    List(Vec<ReorderKeyPart>),
    /// A `DECIMAL`, as its unscaled integer, boxed so every other part keeps its size. A key column
    /// has one decimal type, so its scale is the column's, and equal numbers are equal integers
    /// that order as the numbers do.
    Decimal(Box<i256>),
}

impl ReorderKeyPart {
    /// Bytes of the value and descendants this part owns on the heap.
    pub(super) fn private_heap_bytes(&self) -> u64 {
        let capacity = match self {
            Self::Utf8(value) => value.capacity(),
            Self::Bytes(value) => value.capacity(),
            Self::Decimal(_) => return super::state_memory::slots::<i256>(1),
            Self::List(values) => {
                let slots = super::state_memory::slots::<Self>(values.capacity());
                return values
                    .iter()
                    .map(Self::private_heap_bytes)
                    .try_fold(slots, u64::checked_add)
                    .assured("every part owns only addressable allocations");
            }
            _ => 0,
        };
        super::state_memory::slots::<u8>(capacity)
    }

    pub(super) fn value_bytes(&self) -> u64 {
        match self {
            Self::Utf8(value) => {
                u64::try_from(value.len()).assured("an addressable string's length fits 64 bits")
            }
            Self::Bytes(value) => u64::try_from(value.len())
                .assured("an addressable byte string's length fits 64 bits"),
            Self::List(values) => values
                .iter()
                .map(Self::value_bytes)
                .try_fold(0, u64::checked_add)
                .assured("the parts' strings and bytes reside in addressable memory"),
            Self::Null
            | Self::Boolean(_)
            | Self::Int64(_)
            | Self::UInt64(_)
            | Self::Float32(_)
            | Self::Float64(_)
            | Self::Datetime(_)
            | Self::Duration(_)
            | Self::Decimal(_) => 0,
        }
    }

    pub(super) fn part_count(&self) -> usize {
        match self {
            Self::List(values) => values
                .iter()
                .map(Self::part_count)
                .try_fold(1, usize::checked_add)
                .assured("the parts belong to an addressable list"),
            _ => 1,
        }
    }

    /// What a present decimal adds to the estimated Arrow payload of archived keys. A part does not
    /// know its column's digits, so the wider column's bytes bound the narrower one's.
    pub(super) fn projected_decimal_bytes() -> u64 {
        nervix_models::DecimalWidth::Bits256.bytes().arch_into()
    }

    /// A field's contribution to the estimated Arrow payload when grouping archived keys.
    pub(super) fn projected_bytes(&self) -> u64 {
        match self {
            Self::Utf8(_) | Self::Bytes(_) => self.value_bytes(),
            Self::Decimal(_) => Self::projected_decimal_bytes(),
            Self::List(values) => values
                .iter()
                .map(Self::projected_bytes)
                .try_fold(8, u64::checked_add)
                .assured("the key's list values fit the projected group size"),
            _ => 8,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) struct WindowBounds {
    pub(super) width_messages: Option<usize>,
    pub(super) step_messages: Option<usize>,
    pub(super) width_duration: Option<Duration>,
    pub(super) step_duration: Option<Duration>,
}

pub(super) struct WindowFlushContext<'a> {
    pub(super) node_kind: ModelKind,
    pub(super) processor: &'a ModelName,
    pub(super) branch: &'a mut BranchRuntime,
    pub(super) output_routes: &'a mut RelayProcessorOutputsNode,
    pub(super) materialized_state: &'a [nervix_models::MaterializedStateDependency],
    pub(super) result_roots: &'a NewRowRoots,
    /// Where the window says that it changed.
    pub(super) replicated_state: &'a ReplicatedWindowProcessorState,
    pub(super) closing: WindowClosing,
    pub(super) execution_now: Timestamp,
}

/// What makes a window look at whether it is full.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum WindowClosing {
    /// A row the branch counts, which the window has just taken in.
    ByInput,
    /// Time alone, so an ending branch leaves the window as it is.
    ByTime,
}

pub(super) struct JunctionFlushContext<'a> {
    pub(super) branch: &'a mut BranchRuntime,
    pub(super) node_kind: ModelKind,
    pub(super) processor: &'a ModelName,
    pub(super) output_routes: &'a mut RelayProcessorOutputsNode,
    /// Resolved when the junction admitted this batch; a junction flushes within the same
    /// execution, so its routes read that snapshot rather than resolving again.
    pub(super) materialized_values: &'a HashMap<String, RuntimeValue>,
    pub(super) execution_now: Timestamp,
}

pub(super) struct WasmFlushContext<'a> {
    pub(super) branch: &'a mut BranchRuntime,
    pub(super) node_kind: ModelKind,
    pub(super) processor: &'a ModelName,
    pub(super) input_relays: &'a [RelayName],
    pub(super) output_routes: &'a mut RelayProcessorOutputsNode,
    pub(super) resource: &'a ResourceName,
    pub(super) resource_version: u64,
    pub(super) file: &'a str,
    pub(super) limits: nervix_models::WasmProcessorLimits,
    pub(super) rejected_state_policy: nervix_models::WasmRejectedStatePolicy,
    pub(super) replicated_state: &'a ReplicatedWasmProcessorState,
    pub(super) lifetime: nervix_branches::BranchLifetime,
    pub(super) result_roots: &'a NewRowRoots,
    pub(super) execution_now: Timestamp,
}

/// The guest module of the one resource version a WASM processor pins, compiled once and shared
/// by every branch of the processor.
#[derive(Clone)]
pub(super) struct WasmCompiledBranchProcessor {
    pub(super) compiled: Arc<CompiledWasmProcessor>,
}

impl std::fmt::Debug for WasmCompiledBranchProcessor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WasmCompiledBranchProcessor")
            .finish_non_exhaustive()
    }
}

pub(super) struct PlannedMessageError {
    pub(super) message: RelayMessage,
    pub(super) error: RaisedMessageError,
    pub(super) partial_output: Option<RuntimeRecordBatch>,
    pub(super) materialized_state: HashMap<String, RuntimeValue>,
    pub(super) execution_now: Timestamp,
}

/// Why a planned batch failed as a whole rather than one message at a time.
///
/// A variant names the step that failed and, where a program ran it, the program by the operation
/// its rejected messages report. The failure the step itself returned stays beneath it in the
/// report, and nothing is formatted until the node's error policy reports the failure.
#[derive(Debug, PartialEq, thiserror::Error)]
pub(super) enum PlannedGeneralError {
    #[error("reingestor route parametrization cannot compute an inherited branch key")]
    InheritedReingestorParametrization,
    #[error(
        "{} received {found} {sidecar} rows for {expected} records",
        ProgramName::of(.operation)
    )]
    SidecarRowCount {
        operation: MessageErrorOperation,
        sidecar: PlannedSidecar,
        expected: usize,
        found: usize,
    },
    #[error(
        "{} produced {produced} rows for {selected} selected rows",
        ProgramName::of(.operation)
    )]
    SelectedRowCount {
        operation: MessageErrorOperation,
        produced: usize,
        selected: usize,
    },
    #[error("{} selected row {row} outside its {rows}-row input", ProgramName::of(.operation))]
    SelectedRowOutOfBounds {
        operation: MessageErrorOperation,
        row: usize,
        rows: usize,
    },
    #[error("failed to prepare {} LOOKUP_HASH_MAP inputs", ProgramName::of(.operation))]
    PrepareLookups { operation: MessageErrorOperation },
    #[error("failed to prepare {} input batch", ProgramName::of(.operation))]
    PrepareInput { operation: MessageErrorOperation },
    #[error("{} execution failed", ProgramName::of(.operation))]
    Execute { operation: MessageErrorOperation },
    #[error("failed to materialize {} error input row {row}", ProgramName::of(.operation))]
    MaterializeErrorInput {
        operation: MessageErrorOperation,
        row: usize,
    },
    #[error("failed to materialize successful {} rows", ProgramName::of(.operation))]
    MaterializeOutput { operation: MessageErrorOperation },
    #[error("failed to build {} output batch", ProgramName::of(.operation))]
    BuildOutputBatch { operation: MessageErrorOperation },
    #[error("evaluated output route '{relay}' without preparing its relay schema")]
    OutputSchemaUnprepared { relay: RelayName },
    #[error("failed to project output relay '{relay}'")]
    ProjectOutput { relay: RelayName },
    #[error("FILTER-MAP output schema does not match relay '{relay}'")]
    OutputSchemaMismatch { relay: RelayName },
    #[error("failed to select the input rows of parametrization")]
    SelectParametrizationInputs,
    #[error("parametrization wrote '{field}', which is not a field name")]
    BranchFieldName { field: String },
    #[error("parametrization wrote field '{field}' as a type no branch key holds")]
    BranchFieldType { field: FieldName },
    #[error("failed to read branch field '{field}' from the parametrization output")]
    BranchFieldValue { field: FieldName },
    #[error("parametrization left branch field '{field}' null")]
    BranchFieldNull { field: FieldName },
    #[error("parametrization wrote no branch key")]
    BranchKey,
    #[error("failed to group output rows by their branch")]
    GroupByBranch,
    #[error("ordering group expression produced no ordering group column")]
    OrderingGroupColumn,
    #[error("ordering group expression produced {data_type}, expected STRING")]
    OrderingGroupType { data_type: arrow_schema::DataType },
    #[error("ordering group expression referenced missing input row {row}")]
    OrderingGroupRow { row: usize },
    #[error("failed to evaluate the envelopes of the batch")]
    Envelope,
}

impl PlannedGeneralError {
    /// The class of the batch-wide failure this names.
    ///
    /// A program that could not run over the batch (a UDF trap or watchdog, a `LOOKUP_HASH_MAP` key
    /// expression, a column limit the whole batch exceeds) could not be computed. A branch key
    /// the parametrization left empty or null is data that did not fit. Every other step is
    /// Nervix's own planning, whose failure breaks its contract.
    pub(super) fn class(&self) -> MessageErrorClass {
        match self {
            Self::Execute { .. } => MessageErrorClass::EVALUATION,
            Self::BranchFieldNull { .. } | Self::BranchKey => MessageErrorClass::VALIDATION,
            Self::InheritedReingestorParametrization
            | Self::SidecarRowCount { .. }
            | Self::SelectedRowCount { .. }
            | Self::SelectedRowOutOfBounds { .. }
            | Self::PrepareLookups { .. }
            | Self::PrepareInput { .. }
            | Self::MaterializeErrorInput { .. }
            | Self::MaterializeOutput { .. }
            | Self::BuildOutputBatch { .. }
            | Self::OutputSchemaUnprepared { .. }
            | Self::ProjectOutput { .. }
            | Self::OutputSchemaMismatch { .. }
            | Self::SelectParametrizationInputs
            | Self::BranchFieldName { .. }
            | Self::BranchFieldType { .. }
            | Self::BranchFieldValue { .. }
            | Self::GroupByBranch
            | Self::OrderingGroupColumn
            | Self::OrderingGroupType { .. }
            | Self::OrderingGroupRow { .. }
            | Self::Envelope => MessageErrorClass::INTERNAL,
        }
    }
}

pub(super) type PlannedGeneralResult<T> = error_stack::Result<T, PlannedGeneralError>;

/// A row sidecar a planned program reads beside the batch it runs over.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
pub(super) enum PlannedSidecar {
    #[strum(serialize = "runtime metadata")]
    RuntimeMetadata,
    #[strum(serialize = "branch key")]
    BranchKeys,
    #[strum(serialize = "ingest metadata")]
    IngestMetadata,
    #[strum(serialize = "input")]
    Input,
}

/// How a planned failure names the program whose rejected messages report `operation`: by the
/// clause the node's Plexus spells it with, or by the operation's own name.
pub(super) struct ProgramName(MessageErrorOperation);

impl ProgramName {
    pub(super) fn of(operation: &MessageErrorOperation) -> Self {
        Self(*operation)
    }
}

impl std::fmt::Display for ProgramName {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let name = match &self.0 {
            MessageErrorOperation::SourceWhere => "FROM WHERE",
            MessageErrorOperation::FilterWhere => "FILTER WHERE",
            MessageErrorOperation::RouteWhere => "ROUTE WHERE",
            MessageErrorOperation::Set => "FILTER-MAP",
            operation => operation.as_ref(),
        };
        formatter.write_str(name)
    }
}

/// A failure that ends a whole planned batch, with the acknowledgements of every message the batch
/// held. Whoever reports the failure resolves them through the node's error policy.
pub(super) struct PlannedGeneralFailure {
    pub(super) error: Report<PlannedGeneralError>,
    pub(super) acks: RowAcks,
}

impl PlannedGeneralFailure {
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the batch's acknowledgements become its rows' without waiting")
    )]
    pub(super) fn new(error: Report<PlannedGeneralError>, acks: impl Into<RowAcks>) -> Self {
        Self {
            error,
            acks: acks.into(),
        }
    }

    /// The class of the failure, from the planning step it names.
    pub(super) fn class(&self) -> MessageErrorClass {
        self.error.current_context().class()
    }
}

impl std::fmt::Debug for PlannedGeneralFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PlannedGeneralFailure")
            .field("error", &self.error)
            .field("ack_count", &self.acks.len())
            .finish()
    }
}

pub(super) struct FilterMapPlan {
    pub(super) batch: Option<RelayRecordBatch>,
    pub(super) message_errors: Vec<PlannedMessageError>,
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use meticulous::ResultExt as _;
    use nervix_models::{
        Expression, FieldName, FieldReference, FieldScope, ParseAsType, UnaryOperator,
    };
    use nervix_primitives::sync::{Arc, Notify};
    use nervix_vm::SchemaSensitivity as VmSchemaSensitivity;

    use super::{NewRowRoots, OwnOutput};
    use crate::{
        runtime::{
            branch_work::{BranchStanding, ViewGeneration, WorkOrigin},
            expression_reads_sensitive_source,
            test_fixtures::counted_branch,
        },
        runtime_ack::AckRootTracker,
    };

    fn input_field(name: &str) -> Expression {
        Expression::Field(FieldReference::scoped(
            FieldScope::Input,
            FieldName::parse(name).assured("the test field names use the language name alphabet"),
        ))
    }

    /// A result a branch owes is in motion, so the branch isn't drained before it left. It leaves
    /// even if the branch drains meanwhile. After that the branch makes nothing new.
    #[test]
    fn a_draining_branch_makes_only_the_result_it_owed_before() {
        let branch = counted_branch("acme");
        let tracker = Arc::new(AckRootTracker::default());
        let mut roots = NewRowRoots::new(Arc::clone(&tracker), Some(branch.clone()));
        let drain = || {
            branch.decide(
                ViewGeneration(1),
                BranchStanding::Draining(Arc::new(Notify::new())),
            );
        };

        roots.owe(Some(WorkOrigin::Accepted));
        roots.owe(Some(WorkOrigin::Accepted));
        assert_eq!(branch.read().taken, 1, "the branch owes one result once");
        assert!(branch.read().accepted);
        drain();
        assert!(roots.may_begin());
        assert!(matches!(
            roots.begin(WorkOrigin::Accepted),
            OwnOutput::Begun(None)
        ));

        roots.owe(None);
        assert!(!branch.read().accepted, "the result has left");
        roots.owe(Some(WorkOrigin::Accepted));
        assert!(!roots.may_begin());
        assert!(matches!(
            roots.begin(WorkOrigin::Accepted),
            OwnOutput::Refused
        ));
        assert_eq!(branch.read().taken, 1, "a branch that drains owes nothing");
    }

    /// An inferencer tensor mapped through a negation or a conversion is as sensitive as the
    /// field the mapping reads.
    #[test]
    fn tensor_mappings_keep_the_sensitivity_of_negated_and_converted_fields() {
        let sensitivity = VmSchemaSensitivity::from_sensitive_fields(["secret"]);
        let converted = |name: &str| Expression::Conversion {
            expression: Box::new(input_field(name)),
            function: nervix_models::ConversionFunction::TryCast,
            target: Some(ParseAsType::F32),
        };
        let negated_cast = Expression::Unary {
            operator: UnaryOperator::Negate,
            expression: Box::new(Expression::Conversion {
                expression: Box::new(input_field("secret")),
                function: nervix_models::ConversionFunction::Cast,
                target: Some(ParseAsType::F32),
            }),
        };

        assert!(expression_reads_sensitive_source(
            &converted("secret"),
            &sensitivity
        ));
        assert!(!expression_reads_sensitive_source(
            &converted("reading"),
            &sensitivity
        ));
        assert!(expression_reads_sensitive_source(
            &negated_cast,
            &sensitivity
        ));
    }

    /// A value read from a JSON document is as sensitive as the document it reads.
    #[test]
    fn json_extractions_keep_the_sensitivity_of_their_document() {
        let sensitivity = VmSchemaSensitivity::from_sensitive_fields(["secret"]);
        let path = nervix_models::JsonPath::parse("$.a").assured("the path is valid");
        for document in ["secret", "reading"] {
            let extractions = [
                Expression::JsonValue {
                    document: Box::new(input_field(document)),
                    path: path.clone(),
                    target: None,
                },
                Expression::TryJsonValue {
                    document: Box::new(input_field(document)),
                    path: path.clone(),
                    target: Some(ParseAsType::F32),
                },
                Expression::JsonExists {
                    document: Box::new(input_field(document)),
                    path: path.clone(),
                },
            ];
            for extraction in extractions {
                assert_eq!(
                    expression_reads_sensitive_source(&extraction, &sensitivity),
                    document == "secret",
                    "{extraction:?}"
                );
            }
        }
    }
}
