//! The native tensors an inferencer that declares `STATE` carries for one branch.
//!
//! Layer: data plane.
//! Owns: prepared INITIAL generations, the branch's carried generation and its publication,
//! successor installation, and the native snapshot and restore projections of a generation.
//! Depends on: typed state plans, configuration constant evaluation and bounded execution.
//! Must not know: Models, model runs, route flush cadence, snapshot encodings or placement.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "carries a branch's explicit ONNX state")
)]
#![cfg_attr(
    nervix_lint,
    nervix::input(
        plans,
        reason = "carries only validated state plans and native generations"
    )
)]

use arch_into::ArchInto as _;
use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_branches::{BranchLifetime, PublishedLifetime, StateOpening, StateRemoval};
use nervix_execution::{Cancellation, CpuForm, CpuSemaphore, Executor, HeldBytes, HeldLine};
use nervix_models::{InferencerStateInitial, InferencerTensorDimension, Timestamp};
use nervix_primitives::sync::{Arc, StdArc, blocking::Mutex};
use nervix_roto::UdfExecutor;
use ort::value::{DynValue, Tensor};

use super::{
    InferencerError, RuntimeTensorSchema, session::PreparedState, session_memory::SessionPool,
};
use crate::{
    registry::InferencerStatePlan,
    runtime::{
        ReplicatedInferencerState, RuntimeVmCompileError, inferencer_state::InferencerGeneration,
    },
};

/// The initial tensors prepared with the processor definition. Only branches and readers using
/// these tensors as a carried generation hold them as graph state.
pub(super) struct PreparedInitial {
    tensors: Vec<DynValue>,
    bytes: u64,
    users: Mutex<InitialUsers>,
}

struct InitialUsers {
    generations: usize,
    held: HeldBytes,
}

impl PreparedInitial {
    /// The generation a branch starts from: zeros, or each entry's constant `INITIAL` value,
    /// checked to fit one snapshot section before any tensor is allocated.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "materializes initial tensors before publishing a processor revision"
        )
    )]
    pub(super) async fn prepare(
        executor: &Executor,
        state: &InferencerStatePlan,
        udfs: Option<&UdfExecutor>,
        vm_settings: nervix_vm::VmSettings,
    ) -> error_stack::Result<Self, InferencerError> {
        let limit = executor.limits().snapshot_section_bytes.as_u64();
        let snapshot_bytes = state
            .snapshot_bytes()
            .change_context(InferencerError::Initial)?;
        if snapshot_bytes > limit {
            return Err(Report::new(InferencerError::StateSize {
                bytes: snapshot_bytes,
                limit,
            }));
        }
        // RuntimeValue is used only for configuration constants; message and carried tensors stay
        // native or Arrow.
        let mut initial = Vec::with_capacity(state.bindings.len());
        for binding in &state.bindings {
            nervix_primitives::task::consume_budget().await;
            initial.push(match &binding.initial {
                InferencerStateInitial::Zeros => None,
                InferencerStateInitial::Constant(expression) => {
                    let value = crate::runtime::evaluate_constant_expression_vm(
                        executor,
                        expression,
                        &binding.schema.message_type().arrow_data_type(),
                        udfs,
                        Timestamp::from_unix_nanos(0),
                        vm_settings,
                    )
                    .await
                    .change_context(InferencerError::Initial)?;
                    let Some(value) = value else {
                        return Err(Report::new(RuntimeVmCompileError::NullConstantExpression)
                            .change_context(InferencerError::Initial));
                    };
                    Some(value)
                }
            });
        }
        let reservation = executor
            .reserve(
                nervix_execution::DataKind::Source,
                state.bytes_per_branch.max(1),
            )
            .await
            .change_context(InferencerError::InitialExecution)?;
        let state = state.clone();
        let held = executor
            .held_memory()
            .line(nervix_models::HeldMemoryHolder::State);
        executor
            .run(
                CpuForm::BySize(CpuSemaphore::DataPath),
                reservation,
                move |_charge, cancellation| {
                    let mut tensors = Vec::with_capacity(state.bindings.len());
                    for (binding, initial) in state.bindings.iter().zip(initial) {
                        cancellation
                            .check()
                            .change_context(InferencerError::Cancelled)?;
                        let mut shape = Vec::with_capacity(binding.schema.dimensions.len());
                        for axis in &binding.schema.dimensions {
                            let InferencerTensorDimension::Fixed(size) = axis else {
                                return Err(Report::new(InferencerError::Initial));
                            };
                            let size: usize = size.get().arch_into();
                            shape.push(size);
                        }
                        let mut tensor =
                            Tensor::<f32>::new(&ort::memory::Allocator::default(), shape)
                                .change_context(InferencerError::Initial)?;
                        let (_, target) = tensor
                            .try_extract_tensor_mut::<f32>()
                            .change_context(InferencerError::Initial)?;
                        match initial {
                            None => target.fill(0.0),
                            Some(value) => {
                                let values = binding
                                    .schema
                                    .tensor_from_runtime_value(&value)
                                    .change_context(InferencerError::Initial)?
                                    .values;
                                if values.len() != target.len() {
                                    return Err(Report::new(InferencerError::Initial));
                                }
                                target.copy_from_slice(&values);
                            }
                        }
                        tensors.push(tensor.into_dyn());
                    }
                    Ok(Self::new(tensors, &held, state.bytes_per_branch))
                },
            )
            .await
            .change_context(InferencerError::InitialExecution)?
    }

    fn new(tensors: Vec<DynValue>, held: &HeldLine, bytes: u64) -> Self {
        Self {
            tensors,
            bytes,
            users: Mutex::new(InitialUsers {
                generations: 0,
                held: held.hold(0),
            }),
        }
    }
}

/// One generation using the definition's initial tensors. It keeps the shared charge through
/// snapshots and reads of that generation, even after the branch advances or is removed.
struct CarriedInitial(Arc<PreparedInitial>);

impl CarriedInitial {
    fn new(initial: &Arc<PreparedInitial>) -> Self {
        let mut users = nervix_primitives::expect_lint!(
            nervix::sync_acquisition,
            "one short leaf lock updates the shared initial generation refcount and held-memory \
             resize when a branch restores or resets to INITIALIZE, without nesting another lock \
             or awaiting",
            initial.users.lock(),
        );
        users.generations = users
            .generations
            .checked_add(1)
            .assured("each generation occupies memory");
        users.held.resize(initial.bytes);
        Self(initial.clone())
    }
}

impl Drop for CarriedInitial {
    fn drop(&mut self) {
        let mut users = self.0.users.lock();
        users.generations = users
            .generations
            .checked_sub(1)
            .assured("a carried initial generation releases its own use");
        if users.generations == 0 {
            users.held.resize(0);
        }
    }
}

enum GenerationTensors {
    Initial(CarriedInitial),
    Owned(Vec<DynValue>),
}

/// One immutable generation of a branch's carried tensors, one per `STATE` entry in declaration
/// order. The initial backing is shared by new branches; a successor belongs to one branch.
pub(in crate::runtime) struct NativeGeneration {
    tensors: GenerationTensors,
    /// Lives with an owned generation, including when a checkpoint is its remaining owner.
    held: Option<HeldBytes>,
    /// The pool of the session whose run returned the generation, for a session that keeps its
    /// working memory: the tensors live in it, so its count lives as long as they do.
    pool: Option<StdArc<SessionPool>>,
}

impl std::fmt::Debug for NativeGeneration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NativeGeneration")
            .field("tensors", &self.tensors().len())
            .finish_non_exhaustive()
    }
}

impl NativeGeneration {
    fn carry_initial(initial: &Arc<PreparedInitial>) -> Self {
        Self {
            tensors: GenerationTensors::Initial(CarriedInitial::new(initial)),
            held: None,
            pool: None,
        }
    }

    fn tensors(&self) -> &[DynValue] {
        match &self.tensors {
            GenerationTensors::Initial(initial) => &initial.0.tensors,
            GenerationTensors::Owned(tensors) => tensors,
        }
    }

    /// The successor a model run produced, one validated state output per `STATE` entry.
    pub(in crate::runtime) fn from_successors(tensors: Vec<DynValue>) -> Self {
        Self {
            tensors: GenerationTensors::Owned(tensors),
            held: None,
            pool: None,
        }
    }

    pub(in crate::runtime) fn account(mut self, line: &HeldLine, bytes: u64) -> Self {
        self.held = Some(line.hold(bytes));
        self
    }

    /// Counts a generation a run of a session that keeps its working memory returned: its tensors
    /// live in that session's `pool`, whose count holds their memory in the node's total, so they
    /// count in `line` alone, and the generation keeps the pool's count for as long as it lives.
    pub(super) fn account_in_pool(
        mut self,
        line: &HeldLine,
        bytes: u64,
        pool: StdArc<SessionPool>,
    ) -> Self {
        self.held = Some(line.hold_shared(bytes));
        self.pool = Some(pool);
        self
    }

    pub(in crate::runtime) fn held_bytes(&self) -> u64 {
        match (&self.tensors, &self.held) {
            (GenerationTensors::Initial(initial), _) => initial.0.bytes,
            (GenerationTensors::Owned(_), Some(held)) => held.bytes(),
            (GenerationTensors::Owned(_), None) => 0,
        }
    }

    /// The tensor a model reads for `STATE` entry `index`.
    pub(super) fn input(&self, index: usize) -> &DynValue {
        &self.tensors()[index]
    }

    /// Borrow one immutable tensor for a bounded observation without materializing other entries.
    pub(in crate::runtime) fn tensor(
        &self,
        index: usize,
    ) -> error_stack::Result<(&[i64], &[f32]), InferencerError> {
        let tensor = self
            .tensors()
            .get(index)
            .ok_or_else(|| Report::new(InferencerError::StateTensor { index }))?;
        let (shape, values) = tensor
            .try_extract_tensor::<f32>()
            .change_context(InferencerError::StateTensor { index })?;
        Ok((shape, values))
    }

    pub(in crate::runtime) fn snapshot(
        &self,
        cancellation: &Cancellation,
    ) -> error_stack::Result<
        Vec<crate::inferencer_state_snapshot::TensorSnapshot<'_>>,
        InferencerError,
    > {
        let mut snapshot = Vec::with_capacity(self.tensors().len());
        for tensor in self.tensors() {
            cancellation
                .check()
                .change_context(InferencerError::Cancelled)?;
            let (shape, values) = tensor
                .try_extract_tensor::<f32>()
                .change_context(InferencerError::Initial)?;
            let mut axes = Vec::with_capacity(shape.len());
            for axis in shape.iter() {
                axes.push(u64::try_from(*axis).change_context(InferencerError::Initial)?);
            }
            snapshot.push(crate::inferencer_state_snapshot::TensorSnapshot {
                shape: axes,
                values: std::borrow::Cow::Borrowed(values),
            });
        }
        Ok(snapshot)
    }

    pub(in crate::runtime) fn restore(
        tensors: Vec<crate::inferencer_state_snapshot::TensorSnapshot<'static>>,
        plan: &InferencerStatePlan,
        cancellation: &Cancellation,
    ) -> error_stack::Result<Self, InferencerError> {
        if tensors.len() != plan.bindings.len() {
            return Err(Report::new(InferencerError::Initial));
        }
        let mut restored = Vec::with_capacity(tensors.len());
        for (tensor, binding) in tensors.into_iter().zip(&plan.bindings) {
            cancellation
                .check()
                .change_context(InferencerError::Cancelled)?;
            let mut expected = Vec::with_capacity(binding.schema.dimensions.len());
            for axis in &binding.schema.dimensions {
                if let InferencerTensorDimension::Fixed(size) = axis {
                    expected.push(u64::from(size.get()));
                }
            }
            if tensor.shape != expected || tensor.values.len() != binding.elements {
                return Err(Report::new(InferencerError::Initial));
            }
            let mut shape = Vec::with_capacity(tensor.shape.len());
            for axis in tensor.shape {
                shape.push(usize::try_from(axis).change_context(InferencerError::Initial)?);
            }
            let restored_tensor = Tensor::<f32>::from_array((shape, tensor.values.into_owned()))
                .change_context(InferencerError::Initial)?;
            restored.push(restored_tensor.into_dyn());
        }
        Ok(Self::from_successors(restored))
    }
}

/// The tensors one branch carries from message to message, and the publication the
/// branch's snapshots, replicas, handoffs and inspection read them from.
pub(in crate::runtime) struct CarriedState {
    generation: Arc<NativeGeneration>,
    /// The revision's prepared `INITIALIZE` generation, reused when an operator deletes a branch's
    /// carried record so the branch's next accepted message starts from `INITIALIZE` again.
    initial: Arc<PreparedInitial>,
    /// Whether this branch currently holds a carried record (from restore, a model call, or an
    /// operator `UPDATE`), as opposed to an unpopulated or deleted state waiting for its next
    /// accepted message to initialize.
    has_record: bool,
    publication: Arc<ReplicatedInferencerState>,
    incarnation: u64,
    snapshot_bytes: u64,
    bytes: crate::metrics::InferencerBranchBytes,
}

impl std::fmt::Debug for CarriedState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CarriedState")
            .field("incarnation", &self.incarnation)
            .finish_non_exhaustive()
    }
}

impl CarriedState {
    /// The state a branch of `incarnation` starts from, as [`BranchLifetime::opening`] decides: the
    /// generation its publication holds for that same incarnation, or the initial generation. A
    /// publication left by an earlier incarnation is withdrawn, so a returning key never reads a
    /// predecessor's tensors. One a later incarnation published stays for the branch it belongs to:
    /// a unit restored from a list of branches older than the key's present branch opens the
    /// incarnation that branch replaced.
    pub(in crate::runtime) fn restore(
        publication: Arc<ReplicatedInferencerState>,
        prepared: &PreparedState,
        incarnation: u64,
        snapshot_bytes: u64,
        metrics: crate::metrics::InferencerStateMetrics,
    ) -> Self {
        let lifetime = BranchLifetime::new(Some(incarnation));
        let published = publication.generations.load();
        let continued = match &published.value {
            Some(value) => match lifetime.opening(BranchLifetime::new(Some(value.incarnation))) {
                StateOpening::Continue => Some(value.generation.clone()),
                StateOpening::Leave => None,
                StateOpening::Withdraw => {
                    publication.publish(None);
                    None
                }
            },
            None => None,
        };
        let restored = continued.is_some();
        let generation = match continued {
            Some(generation) => generation,
            None => Arc::new(NativeGeneration::carry_initial(&prepared.initial)),
        };
        metrics.initialized(restored);
        Self {
            generation,
            initial: prepared.initial.clone(),
            has_record: restored,
            publication,
            incarnation,
            snapshot_bytes,
            bytes: metrics.track_branch(prepared.plan.bytes_per_branch),
        }
    }

    pub(in crate::runtime) fn generation(&self) -> Arc<NativeGeneration> {
        self.generation.clone()
    }

    /// The carried record this branch holds for state-table operations, or `None` when the branch
    /// has not populated one yet or an operator deleted it.
    pub(in crate::runtime) fn carried_record(&self) -> Option<Arc<NativeGeneration>> {
        self.has_record.then(|| self.generation.clone())
    }

    pub(in crate::runtime) fn publication(&self) -> &Arc<ReplicatedInferencerState> {
        &self.publication
    }

    pub(in crate::runtime) fn metrics(&self) -> crate::metrics::InferencerStateMetrics {
        self.bytes.recorder()
    }

    /// Install the successor the accepted messages of a run left as the branch's carried
    /// generation.
    pub(super) fn install(&mut self, successor: Arc<NativeGeneration>) {
        self.generation = successor;
        self.has_record = true;
    }

    /// Remove this branch's carried record (unless a newer generation replaced `expected`) and
    /// publish `None`, so the branch's next accepted message starts from `INITIALIZE`. Returns 1
    /// when a carried record was removed, 0 otherwise.
    pub(in crate::runtime) fn clear(&mut self, expected: Option<&Arc<NativeGeneration>>) -> u64 {
        if !self.has_record {
            return 0;
        }
        if let Some(expected) = expected
            && !Arc::ptr_eq(&self.generation, expected)
        {
            return 0;
        }
        self.has_record = false;
        self.generation = Arc::new(NativeGeneration::carry_initial(&self.initial));
        self.publication.publish(None);
        1
    }

    /// Replace this branch's carried record with `replacement` when it still holds `expected`, and
    /// publish the new generation. Returns 1 when replaced, 0 when a newer generation or deletion
    /// intervened.
    pub(in crate::runtime) fn replace(
        &mut self,
        expected: &Arc<NativeGeneration>,
        replacement: Arc<NativeGeneration>,
    ) -> u64 {
        if !self.has_record || !Arc::ptr_eq(&self.generation, expected) {
            return 0;
        }
        self.generation = replacement;
        self.has_record = true;
        self.publish();
        1
    }

    /// The lifetime of the branch key this branch belongs to.
    fn lifetime(&self) -> BranchLifetime {
        BranchLifetime::new(Some(self.incarnation))
    }

    /// The lifetime the tensors published last belong to, or none when none are published.
    fn published_lifetime(&self) -> Option<BranchLifetime> {
        let published = self.publication.generations.load();
        let value = published.value.as_ref()?;
        Some(BranchLifetime::new(Some(value.incarnation)))
    }

    /// Begin the carried state of a branch the unit has just created for its key, as
    /// [`BranchLifetime::beginning`] decides: tensors another incarnation of the key published are
    /// withdrawn, a higher one included, and the branch keeps what its own incarnation published.
    pub(in crate::runtime) fn begin(&self) {
        let Some(published) = self.published_lifetime() else {
            return;
        };
        if let StateOpening::Withdraw = self.lifetime().beginning(published) {
            self.publication.publish(None);
        }
    }

    /// Publish the carried generation as the branch's newest immutable generation.
    pub(in crate::runtime) fn publish(&self) {
        self.publication.publish(Some(InferencerGeneration::new(
            self.incarnation,
            self.generation.clone(),
            self.snapshot_bytes,
        )));
    }

    /// Publish the carried generation for a checkpoint that a handoff or a backup cut asks for. A
    /// branch without a carried record (fresh or cleared by `DELETE`) keeps its `None` publication
    /// intact. A branch that left tensors a later incarnation published as they were, and so has
    /// published none of its own since, publishes nothing over them.
    pub(in crate::runtime) fn checkpoint(&self) {
        if !self.has_record {
            return;
        }
        if let Some(published) = self.published_lifetime()
            && self.lifetime().sees(published) == PublishedLifetime::Later
        {
            return;
        }
        self.publish();
    }

    /// Publish the empty generation an evicted branch leaves, so a returning key starts from
    /// `INITIAL`, as [`BranchLifetime::removal`] decides: tensors a later incarnation of the key
    /// published live on with it, and nothing of this branch is published over them.
    pub(in crate::runtime) fn evict(&self) {
        let removal = match self.published_lifetime() {
            Some(published) => self.lifetime().removal(published),
            None => StateRemoval::Withdraw,
        };
        if let StateRemoval::Withdraw = removal {
            self.publication.publish(None);
        }
    }
}

#[cfg(test)]
mod tests;
