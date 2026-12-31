//! Durable lifetimes of WASM processor guest state.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The generation that names one lifetime of a WASM processor branch's guest state, the
//!   rule by which the generations of one processor advance, and the one recovery attempt a refused
//!   lifetime is worth.
//! - **Depends on.** The non-sensitive branch identity the impact vocabulary defines.
//! - **Must not know.** Where a snapshot is stored, how replicas synchronize it, or which operation
//!   publishes a transition.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::{collections::BTreeMap, fmt, fmt::Write as _, num::NonZeroU64};

use meticulous::{OptionExt as _, ResultExt as _};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::{BranchKeyFingerprint, CommandExecutionReference, ModelName};

/// The branch-local guest state one coordinated reset replaces.
///
/// A parametrized processor names either one branch or every branch. An unparametrized processor
/// uses the explicit `Unparametrized` variant so absence never doubles as an all-branches request.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
#[rkyv(derive(PartialEq, Eq, PartialOrd, Ord))]
pub enum WasmStateResetScope {
    Unparametrized,
    Branch(BranchKeyFingerprint),
    AllBranches,
}

impl WasmStateResetScope {
    /// Whether this scope selects an execution unit under the processor's resolved parametrization.
    pub fn selects_unit(
        &self,
        unit: crate::Unit,
        parametrization: Option<&crate::ResolvedParametrization>,
    ) -> bool {
        let selected = match self {
            Self::AllBranches => return true,
            Self::Unparametrized => crate::Unit::SINGLE,
            Self::Branch(branch) => {
                match parametrization.and_then(|parametrization| parametrization.partitions()) {
                    Some(partitions) => partitions.unit_of(branch.partition_seed()),
                    None => crate::Unit::SINGLE,
                }
            }
        };
        unit == selected
    }

    /// A bounded diagnostic label that does not include a branch value or fingerprint.
    pub const fn kind(&self) -> &'static str {
        match self {
            Self::Unparametrized => "unparametrized",
            Self::Branch(_) => "branch",
            Self::AllBranches => "all branches",
        }
    }

    /// Whether this scope selects the supplied branch fingerprint. `None` is the explicit
    /// unparametrized execution.
    pub fn contains(&self, branch: Option<&BranchKeyFingerprint>) -> bool {
        match (self, branch) {
            (Self::Unparametrized, None) => true,
            (Self::Branch(selected), Some(branch)) => selected == branch,
            (Self::AllBranches, Some(_)) => true,
            _ => false,
        }
    }

    /// The coordinated reset one recovery attempt of this scope at `generation` drives.
    ///
    /// The reference is derived from the identity alone, so every node that reaches the same
    /// refused lifetime asks for the very same reset. A branch contributes its opaque fingerprint
    /// rather than its key, because a reference is not a place for payload values.
    pub fn recovery_request(&self, generation: WasmStateGeneration) -> CommandExecutionReference {
        let mut selector = String::new();
        match self {
            Self::Unparametrized => selector.push_str("unparametrized"),
            Self::AllBranches => selector.push_str("all-branches"),
            Self::Branch(branch) => {
                for byte in branch.fingerprint() {
                    write!(selector, "{byte:02x}").assured(
                        "writing to a String cannot fail, and every byte renders as two hex digits",
                    );
                }
            }
        }
        CommandExecutionReference::parse(format!("wasm-recovery.{generation}.{selector}")).assured(
            "a generation renders as decimal digits and a selector as hex or a hyphenated word, \
             which are reference characters, and the longest of them is well under the limit",
        )
    }
}

/// How far the durable reset transition has progressed.
///
/// `Publishing` already names the new generation, but the first state of its fresh guests is not
/// saved in their owner's memory yet. Runtime admission for the scope stays fenced until the same
/// request reaches `Ready`.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    strum::AsRefStr,
)]
#[strum(serialize_all = "SCREAMING_SNAKE_CASE")]
pub enum WasmStateResetPhase {
    Publishing,
    Ready,
}

/// The operation that requested a coordinated guest-state lifetime change.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    strum::AsRefStr,
)]
#[strum(serialize_all = "SCREAMING_SNAKE_CASE")]
pub enum WasmStateResetReason {
    Operator,
    Transaction,
    Guest,
    RejectedSnapshot,
}

/// The latest coordinated reset published for one scheduled WASM processor.
///
/// The request reference makes a lost response idempotent. Reapplying `Publishing` continues the
/// same generation; it never starts another lifetime. `Ready` is published only after the first
/// state of every fresh guest in the selected scope is saved in its owner's memory. Neither phase
/// waits for a disk or a replica. The record names the generation it begins, which is how the
/// owner of a reset branch learns the lifetime it starts: one branch's generation is kept by its
/// parametrizer partition, never by the schedule.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct WasmStateReset {
    request: CommandExecutionReference,
    scope: WasmStateResetScope,
    phase: WasmStateResetPhase,
    reason: WasmStateResetReason,
    generation: WasmStateGeneration,
}

impl WasmStateReset {
    pub fn publishing(
        request: CommandExecutionReference,
        scope: WasmStateResetScope,
        reason: WasmStateResetReason,
        generation: WasmStateGeneration,
    ) -> Self {
        Self {
            request,
            scope,
            phase: WasmStateResetPhase::Publishing,
            reason,
            generation,
        }
    }

    pub fn request(&self) -> &CommandExecutionReference {
        &self.request
    }

    pub fn scope(&self) -> &WasmStateResetScope {
        &self.scope
    }

    pub const fn phase(&self) -> WasmStateResetPhase {
        self.phase
    }

    pub const fn reason(&self) -> WasmStateResetReason {
        self.reason
    }

    /// The generation this reset begins for the branches of its scope.
    pub const fn generation(&self) -> WasmStateGeneration {
        self.generation
    }

    pub fn mark_ready(&mut self) {
        self.phase = WasmStateResetPhase::Ready;
    }
}

/// Why a guest refused the saved snapshot it was asked to restore.
///
/// The guest ABI carries the same two verdicts as return codes. This is their durable form: the
/// data plane converts a verdict into it once, at the boundary where a refused restore becomes a
/// control-plane decision, so nothing outside that boundary reads an ABI code.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    strum::Display,
)]
pub enum WasmSavedStateRejection {
    /// The saved bytes are not a snapshot envelope the guest can decode.
    #[strum(to_string = "snapshot envelope rejected")]
    SnapshotEnvelope,
    /// The guest decoded the envelope and refuses the application state it carries.
    #[strum(to_string = "application state rejected")]
    ApplicationState,
}

/// What became of the one recovery attempt a refused lifetime is worth.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    strum::Display,
)]
pub enum WasmStateRecoveryOutcome {
    /// The attempt is admitted and its coordinated reset has not reported an outcome yet. A leader
    /// or owner change resumes this attempt rather than admitting another one.
    #[strum(to_string = "attempted")]
    Attempted,
    /// The reset published a fresh lifetime and the branch resumed on it.
    #[strum(to_string = "recovered")]
    Recovered,
    /// The attempt ended without a usable fresh lifetime. The budget is spent, and the same refused
    /// generation is never discarded again.
    #[strum(to_string = "failed")]
    Failed,
}

/// The one recovery attempt one scope's refused guest-state lifetime is worth.
///
/// The identity is the scope together with the generation whose snapshot was refused, which is what
/// makes the budget survive a process restart and an owner change: both read the same committed
/// schedule and find the same spent attempt. The reset request is derived from that identity, so a
/// resumed attempt drives the very same coordinated reset instead of starting a second one.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct WasmStateRecovery {
    generation: WasmStateGeneration,
    rejection: WasmSavedStateRejection,
    request: CommandExecutionReference,
    outcome: WasmStateRecoveryOutcome,
}

impl WasmStateRecovery {
    /// A recorded attempt, as a stored or transferred record carries it.
    pub const fn recorded(
        generation: WasmStateGeneration,
        rejection: WasmSavedStateRejection,
        request: CommandExecutionReference,
        outcome: WasmStateRecoveryOutcome,
    ) -> Self {
        Self {
            generation,
            rejection,
            request,
            outcome,
        }
    }

    /// The generation whose saved snapshot the guest refused.
    pub const fn generation(&self) -> WasmStateGeneration {
        self.generation
    }

    /// The guest's verdict on the refused snapshot.
    pub const fn rejection(&self) -> WasmSavedStateRejection {
        self.rejection
    }

    /// The coordinated reset this attempt drives.
    pub const fn request(&self) -> &CommandExecutionReference {
        &self.request
    }

    /// What the attempt achieved.
    pub const fn outcome(&self) -> WasmStateRecoveryOutcome {
        self.outcome
    }
}

/// What admitting a recovery attempt for one refused lifetime decided.
#[derive(Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub enum WasmStateRecoveryAdmission {
    /// No attempt has been made for this refused lifetime, and this one is now recorded.
    Admitted(CommandExecutionReference),
    /// An attempt for this refused lifetime is already recorded and unresolved. It is resumed
    /// under the request it was admitted with.
    Resumed(CommandExecutionReference),
    /// This refused lifetime has already been replaced, so there is nothing left to discard.
    AlreadyRecovered,
    /// This refused lifetime spent its attempt without producing a usable one.
    Exhausted,
}

/// The recovery attempt one execution of a WASM processor has spent on its refused lifetimes.
///
/// It holds at most one attempt, for the newest of the execution's lifetimes that was refused. A
/// later lifetime that is refused replaces it, because reaching that lifetime required a successful
/// fresh start and is a new failure rather than a retry of the previous one. The schedule keeps the
/// budget of a processor's unparametrized execution; the parametrizer partition keeps each
/// branch's in that branch's entry.
#[derive(
    Debug,
    Clone,
    Default,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct WasmStateRecoveryBudget {
    attempt: Option<WasmStateRecovery>,
}

impl WasmStateRecoveryBudget {
    /// The budget of an execution no refused lifetime has been reported for.
    pub const fn unspent() -> Self {
        Self { attempt: None }
    }

    /// A budget holding `attempt`, as a stored or transferred record carries it.
    pub const fn holding(attempt: Option<WasmStateRecovery>) -> Self {
        Self { attempt }
    }

    /// The attempt recorded for this execution, whichever of its lifetimes it belongs to.
    pub const fn attempt(&self) -> Option<&WasmStateRecovery> {
        self.attempt.as_ref()
    }

    /// Decide what a refused `generation` is entitled to, and record an admitted attempt.
    ///
    /// `request` names the coordinated reset an admitted attempt drives. It is ignored when an
    /// earlier attempt for this same refused lifetime already decided the outcome, so a caller that
    /// derives it from the identity and a caller that resumes reach the same reset.
    pub fn admit(
        &mut self,
        generation: WasmStateGeneration,
        rejection: WasmSavedStateRejection,
        request: CommandExecutionReference,
    ) -> WasmStateRecoveryAdmission {
        if let Some(recorded) = self.attempt.as_ref()
            && recorded.generation == generation
        {
            return match recorded.outcome {
                WasmStateRecoveryOutcome::Attempted => {
                    WasmStateRecoveryAdmission::Resumed(recorded.request.clone())
                }
                WasmStateRecoveryOutcome::Recovered => WasmStateRecoveryAdmission::AlreadyRecovered,
                WasmStateRecoveryOutcome::Failed => WasmStateRecoveryAdmission::Exhausted,
            };
        }
        self.attempt = Some(WasmStateRecovery {
            generation,
            rejection,
            request: request.clone(),
            outcome: WasmStateRecoveryOutcome::Attempted,
        });
        WasmStateRecoveryAdmission::Admitted(request)
    }

    /// Record what the admitted attempt achieved.
    ///
    /// Returns `false` when this budget holds no unresolved attempt under `request`, which is how a
    /// report that arrives after the attempt was already settled leaves the record alone.
    pub fn settle(
        &mut self,
        request: &CommandExecutionReference,
        outcome: WasmStateRecoveryOutcome,
    ) -> bool {
        let Some(recorded) = self.attempt.as_mut() else {
            return false;
        };
        if &recorded.request != request || recorded.outcome != WasmStateRecoveryOutcome::Attempted {
            return false;
        }
        recorded.outcome = outcome;
        true
    }
}

/// One lifetime of a WASM processor branch's guest state.
///
/// A saved snapshot belongs to the generation that was current when the guest state was saved.
/// Nervix saves, installs, serves, restores, and recovers a snapshot only while its generation is the
/// one the committed schedule names for that branch, so a snapshot of an earlier lifetime never
/// becomes current again, whatever revision it was saved at.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
#[serde(transparent)]
pub struct WasmStateGeneration(NonZeroU64);

/// A stored or transferred generation number that no lifetime can carry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("WASM state generation {0} is not a valid generation number")]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "generation construction returns a pure nonzero validation refusal"
    )
)]
pub struct InvalidWasmStateGeneration(pub u64);

impl WasmStateGeneration {
    /// The generation every branch of a newly created WASM processor starts in.
    pub const FIRST: Self = Self(NonZeroU64::MIN);

    /// The generation published after this one.
    fn successor(self) -> Self {
        let next = self.0.checked_add(1).assured(
            "a generation advances only through a committed schedule publication, and a cluster \
             cannot commit 2^64 of them",
        );
        Self(next)
    }
}

impl From<WasmStateGeneration> for u64 {
    fn from(generation: WasmStateGeneration) -> Self {
        generation.0.get()
    }
}

impl TryFrom<u64> for WasmStateGeneration {
    type Error = InvalidWasmStateGeneration;

    fn try_from(value: u64) -> Result<Self, Self::Error> {
        match NonZeroU64::new(value) {
            Some(generation) => Ok(Self(generation)),
            None => Err(InvalidWasmStateGeneration(value)),
        }
    }
}

impl fmt::Display for WasmStateGeneration {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

/// The generations the committed schedule names for one execution unit of a WASM processor.
///
/// Every generation this value has ever handed out is at most `latest`, and the next one is above
/// it, so a lifetime's generation only moves forward. Starting a new lifetime for every branch
/// replaces all of them at one publication point, including branches that exist only as persisted
/// snapshots. Starting a new lifetime for one branch hands out the next generation, which the
/// branch's parametrizer partition records in that branch's entry; the schedule keeps no branch.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct WasmStateGenerations {
    /// The generation of every branch that has not started a lifetime of its own since.
    every_branch: WasmStateGeneration,
    /// The most recent generation handed out, to every branch or to one. Never below
    /// `every_branch`.
    latest: WasmStateGeneration,
}

impl WasmStateGenerations {
    /// The generations of a WASM processor that was just created: every branch starts its first
    /// lifetime.
    pub const fn first() -> Self {
        Self {
            every_branch: WasmStateGeneration::FIRST,
            latest: WasmStateGeneration::FIRST,
        }
    }

    /// The generations a stored or transferred record carries, when they are consistent: the
    /// latest generation handed out is never below the one of every branch.
    pub fn recorded(
        every_branch: WasmStateGeneration,
        latest: WasmStateGeneration,
    ) -> Option<Self> {
        (latest >= every_branch).then_some(Self {
            every_branch,
            latest,
        })
    }

    /// The generation of a branch that has not started a lifetime of its own, and of the
    /// processor's unparametrized execution.
    pub const fn default_generation(&self) -> WasmStateGeneration {
        self.every_branch
    }

    /// The most recent generation handed out.
    pub const fn latest(&self) -> WasmStateGeneration {
        self.latest
    }

    /// The generation the guest state of a branch belongs to, given the generation its partition
    /// entry records for it, when it records one. Generations only move forward, so the newer of
    /// the two is the one in force: a transition of every branch supersedes every branch's own. A
    /// recorded generation this unit never handed out belongs to an earlier processor of the same
    /// name, and names nothing here.
    pub fn of_branch(&self, own: Option<WasmStateGeneration>) -> WasmStateGeneration {
        match own {
            Some(own) if own > self.every_branch && own <= self.latest => own,
            _ => self.every_branch,
        }
    }

    /// Whether `generation` can name a current lifetime of this unit: no older than every
    /// branch's and no newer than any handed out. Which one a branch runs is its partition's
    /// record; this is the bound every node checks without it.
    pub fn admits(&self, generation: WasmStateGeneration) -> bool {
        self.every_branch <= generation && generation <= self.latest
    }

    /// Start a new lifetime for every branch at once and return its generation.
    pub fn begin_every_branch(&mut self) -> WasmStateGeneration {
        let generation = self.latest.successor();
        self.every_branch = generation;
        self.latest = generation;
        generation
    }

    /// Hand out the generation of a new lifetime for one branch. Every other branch keeps the
    /// generation it had; the branch's partition records the returned one in its entry.
    pub fn begin_branch(&mut self) -> WasmStateGeneration {
        let generation = self.latest.successor();
        self.latest = generation;
        generation
    }

    /// Start the lifetime selected by one coordinated reset and return its generation.
    pub fn begin_reset(&mut self, scope: &WasmStateResetScope) -> WasmStateGeneration {
        match scope {
            WasmStateResetScope::Unparametrized | WasmStateResetScope::AllBranches => {
                self.begin_every_branch()
            }
            WasmStateResetScope::Branch(_) => self.begin_branch(),
        }
    }
}

/// What one branch's entry in its parametrizer partition records about the guest state of each
/// WASM processor that partition divides: the generation the branch started of its own, and the
/// recovery attempt its refused lifetimes spent.
///
/// The record belongs to the branch's lifetime: it is created empty with the branch and ends with
/// it, so a returning key starts from the processor's every-branch generation with an unspent
/// budget. It is keyed by processor, never by branch.
#[derive(
    Debug,
    Clone,
    Default,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct BranchWasmStates {
    processors: BTreeMap<ModelName, BranchWasmState>,
}

/// What a branch's entry records about one WASM processor's guest state.
#[derive(
    Debug,
    Clone,
    Default,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct BranchWasmState {
    /// The generation of the newest lifetime this branch started of its own, when it started one.
    pub generation: Option<WasmStateGeneration>,
    pub recovery: WasmStateRecoveryBudget,
}

impl BranchWasmStates {
    /// The record of a branch no WASM processor has started a lifetime of its own in.
    pub fn none() -> Self {
        Self::default()
    }

    pub fn is_empty(&self) -> bool {
        self.processors.is_empty()
    }

    /// What this branch records for `processor`, when it records anything.
    pub fn of(&self, processor: &ModelName) -> Option<&BranchWasmState> {
        self.processors.get(processor)
    }

    /// The generation this branch started of its own for `processor`, when it started one.
    pub fn generation_of(&self, processor: &ModelName) -> Option<WasmStateGeneration> {
        self.processors.get(processor)?.generation
    }

    /// Every processor this branch records something for, in processor order.
    pub fn iter(&self) -> impl Iterator<Item = (&ModelName, &BranchWasmState)> {
        self.processors.iter()
    }

    /// Record that this branch began `generation` for `processor`. Generations only move forward,
    /// so an older one leaves the record alone. Returns whether the record changed.
    pub fn begin_generation(
        &mut self,
        processor: ModelName,
        generation: WasmStateGeneration,
    ) -> bool {
        let state = self.processors.entry(processor).or_default();
        if state
            .generation
            .is_some_and(|recorded| recorded >= generation)
        {
            return false;
        }
        state.generation = Some(generation);
        true
    }

    /// The recovery budget of `processor`'s lifetimes of this branch, created unspent.
    pub fn recovery_of(&mut self, processor: ModelName) -> &mut WasmStateRecoveryBudget {
        &mut self.processors.entry(processor).or_default().recovery
    }

    /// Keep what this branch records only for the processors `kept` names. A processor that left
    /// the schedule ended every lifetime of its guest state, and one created later under the same
    /// name starts from its own first generation. Returns whether the record changed.
    pub fn retain_processors(&mut self, kept: impl Fn(&ModelName) -> bool) -> bool {
        let before = self.processors.len();
        self.processors.retain(|processor, _| kept(processor));
        self.processors.len() != before
    }
}

#[cfg(test)]
mod tests {
    use nonzero_ext::nonzero;

    use super::*;
    use crate::{
        AckMode, ClusterNodeName, CreateRelay, CreateWasmProcessor, Model, NodeParametrization,
        NodeSchedule, ProcessorInputs, ProcessorOutputs, SchemaFingerprint,
        StateInspectionBranchSelection, WasmBranchRecovery, WasmBranchStateInspection,
        WasmCheckpointCounts, WasmCheckpointInspection, WasmCheckpointState, WasmProcessorLimits,
        WasmRecoveryCounts, WasmRecoveryInspection, WasmReplicaProgress, WasmStateEntryKey,
        WasmStateProgress, WasmStateResetInspection, WasmStateResetReadiness,
        WasmUnitStateSelection,
    };

    fn branch(byte: u8) -> BranchKeyFingerprint {
        BranchKeyFingerprint::new([byte; 32])
    }

    fn wasm_processor(resource_version: u64, max_fuel: NonZeroU64) -> NodeSchedule {
        NodeSchedule::new(
            Model::WasmProcessor(CreateWasmProcessor {
                labels: Default::default(),
                memory_request: None,
                name: "guest".try_into().expect("valid processor name"),
                from: ProcessorInputs::single("input".try_into().expect("valid relay name")),
                output_routes: ProcessorOutputs::single(
                    "output".try_into().expect("valid relay name"),
                ),
                parametrized_by: NodeParametrization::unparametrized(),
                resource: "guest_bundle".try_into().expect("valid resource name"),
                resource_version,
                file: "processors/guest.wasm".to_string(),
                limits: WasmProcessorLimits {
                    max_fuel,
                    max_memory_bytes: nonzero!(67_108_864u64),
                    max_table_elements: 4_096,
                },
                error_arms: crate::ErrorArms::NONE,
                rejected_state_policy: Default::default(),
                mode: AckMode::Attached,
                filter_where: None,
                materialized_state: Vec::new(),
            }),
            SchemaFingerprint::from_digest([1; 32]),
        )
    }

    fn generation(value: u64) -> WasmStateGeneration {
        WasmStateGeneration::try_from(value).expect("test generations are non-zero")
    }

    fn partitioned_processor() -> NodeSchedule {
        let mut node = wasm_processor(1, nonzero!(1_000u64));
        let Model::WasmProcessor(processor) = node.node.config.as_mut() else {
            unreachable!("the fixture constructs a WASM processor");
        };
        let parametrizer =
            crate::ParametrizerName::try_from("tenants").assured("tenants is a valid name");
        processor.parametrized_by = NodeParametrization::parametrized_by(parametrizer.clone());
        let schema = crate::CreateSchema {
            labels: Default::default(),
            name: "tenant_key"
                .try_into()
                .assured("tenant_key is a valid name"),
            fields: vec![crate::SchemaField {
                name: "tenant".try_into().assured("tenant is a valid name"),
                ty: crate::ParseAsType::String,
                optional: false,
                sensitive: false,
            }],
        };
        let partitions = crate::ResolvedParametrizerPartitions::Direct(nonzero!(2u16));
        let node = node.with_resolved_parametrization(Some(
            crate::ResolvedParametrization::parametrized(parametrizer, schema, partitions),
        ));
        assert!(node.placed().units_match_declaration(&[]));
        node
    }

    /// Begins a reset over the units the processor's own parametrization selects.
    fn begin_reset(
        processor: &mut NodeSchedule,
        request: CommandExecutionReference,
        scope: WasmStateResetScope,
        reason: WasmStateResetReason,
    ) -> bool {
        processor.placement.begin_wasm_state_reset(
            request,
            scope,
            reason,
            processor.node.resolved_parametrization.as_ref(),
        )
    }

    /// The generations of `processor`'s unit `unit`.
    fn unit_generations(processor: &NodeSchedule, unit: crate::Unit) -> &WasmStateGenerations {
        processor.placement.units[&unit]
            .wasm_state_generations
            .as_ref()
            .assured("a WASM execution unit carries its guest generations")
    }

    /// Continues the lifetimes `existing` published, as a decision that schedules the processor
    /// again does.
    fn continue_lifetimes(processor: &mut NodeSchedule, existing: &NodeSchedule) {
        let rebound = processor
            .node
            .rebinds_wasm_module_of(&existing.node)
            .assured("both fixtures are WASM processors");
        processor
            .placement
            .continue_wasm_state_generations_of(&existing.placement, rebound);
    }

    /// Admits a recovery attempt of the unparametrized execution's refused `generation`.
    fn admit_recovery(
        processor: &mut NodeSchedule,
        generation: WasmStateGeneration,
        rejection: WasmSavedStateRejection,
    ) -> Option<WasmStateRecoveryAdmission> {
        processor
            .placement
            .admit_wasm_state_recovery(generation, rejection, crate::Unit::SINGLE)
    }

    fn settle_recovery(
        processor: &mut NodeSchedule,
        request: &CommandExecutionReference,
        outcome: WasmStateRecoveryOutcome,
    ) -> bool {
        processor
            .placement
            .settle_wasm_state_recovery(request, outcome, crate::Unit::SINGLE)
    }

    /// The attempt one branch's partition entry records for its refused `generation`, settled
    /// with `outcome` unless that is still `Attempted`.
    fn branch_recovery(
        fingerprint: BranchKeyFingerprint,
        generation: WasmStateGeneration,
        outcome: WasmStateRecoveryOutcome,
    ) -> WasmBranchRecovery {
        let mut budget = WasmStateRecoveryBudget::unspent();
        let request = WasmStateResetScope::Branch(fingerprint).recovery_request(generation);
        budget.admit(
            generation,
            WasmSavedStateRejection::ApplicationState,
            request.clone(),
        );
        if outcome != WasmStateRecoveryOutcome::Attempted {
            assert!(budget.settle(&request, outcome));
        }
        WasmBranchRecovery {
            branch: fingerprint,
            recovery: budget
                .attempt()
                .cloned()
                .assured("an admitted attempt is recorded"),
        }
    }

    /// What the replica `node` reported holding: `revision`, or nothing for zero.
    fn replica(node: &str, revision: u64) -> WasmReplicaProgress {
        WasmReplicaProgress {
            node: ClusterNodeName::parse(node).assured("the fixture names a valid node"),
            replicated_revision: NonZeroU64::new(revision),
        }
    }

    /// A checkpoint the owning runtime sampled for `branch` in `generation`, whose newest save is
    /// `published`, or none for zero, and has reached neither the owner's disk nor its one replica.
    fn sampled(
        branch: Option<BranchKeyFingerprint>,
        generation: WasmStateGeneration,
        published: u64,
    ) -> WasmCheckpointInspection {
        WasmCheckpointInspection {
            branch,
            state: WasmCheckpointState {
                generation,
                published_revision: NonZeroU64::new(published),
                persisted_revision: None,
                replicas: vec![replica("node-2", 0)],
                latest_save_failed: false,
            },
        }
    }

    /// The facts of an unpartitioned processor's only unit over the branches `selection` admits.
    fn single_unit_selection(
        processor: &NodeSchedule,
        checkpoints: Vec<WasmCheckpointInspection>,
        recoveries: Vec<WasmBranchRecovery>,
        selection: StateInspectionBranchSelection,
    ) -> WasmUnitStateSelection {
        let scheduled = processor
            .placement
            .units
            .get(&crate::Unit::SINGLE)
            .assured("an unpartitioned processor schedules its single unit");
        WasmUnitStateSelection::of_unit(scheduled, checkpoints, recoveries, selection)
            .assured("the test scheduled a WASM processor with state generations")
    }

    #[test]
    fn a_branch_reset_touches_only_the_unit_that_owns_its_fingerprint() {
        let mut processor = partitioned_processor();
        assert_eq!(processor.placement.units.len(), 2);
        let scope = WasmStateResetScope::Branch(branch(2));
        let request = CommandExecutionReference::parse("reset-partition")
            .assured("the fixture reference is valid");
        assert!(begin_reset(
            &mut processor,
            request.clone(),
            scope,
            WasmStateResetReason::Operator
        ));
        let selected = &processor.placement.units[&crate::Unit::partition(0)];
        let reset = selected
            .wasm_state_reset
            .as_ref()
            .assured("the selected unit records the reset");
        assert_eq!(reset.generation(), generation(2));
        let generations = unit_generations(&processor, crate::Unit::partition(0));
        assert_eq!(generations.latest(), generation(2));
        assert_eq!(generations.default_generation(), generation(1));
        let sibling = &processor.placement.units[&crate::Unit::partition(1)];
        assert!(sibling.wasm_state_reset.is_none());
        assert_eq!(
            unit_generations(&processor, crate::Unit::partition(1)),
            &WasmStateGenerations::first()
        );
        assert!(processor.placement.complete_wasm_state_reset(&request));
    }

    #[test]
    fn partition_inspection_fences_each_units_generation_and_pages_its_entries() {
        let processor = partitioned_processor();
        let mut by_unit = BTreeMap::<crate::Unit, Vec<WasmCheckpointInspection>>::new();
        for byte in 0..200u8 {
            let fingerprint = branch(byte);
            let unit = processor
                .placed()
                .unit_of_branch(Some(&fingerprint))
                .assured("a partitioned processor routes every branch to a declared unit");
            // A generation no unit handed out is not a lifetime the schedule admits.
            let lifetime = match byte {
                2 => generation(5),
                _ => generation(1),
            };
            let checkpoint = sampled(Some(fingerprint), lifetime, 1);
            by_unit.entry(unit).or_default().push(checkpoint);
        }
        let mut counted = Vec::new();
        for (unit, scheduled) in &processor.placement.units {
            let checkpoints = by_unit.remove(unit).unwrap_or_default();
            let selection = WasmUnitStateSelection::of_unit(
                scheduled,
                checkpoints,
                Vec::new(),
                StateInspectionBranchSelection::All,
            )
            .assured("each WASM partition carries its generation and recovery state");
            let entries = selection.entries().len();
            let page = selection.page(None, 64);
            assert_eq!(page.state.entries, entries);
            assert_eq!(page.state.checkpoints.total, entries);
            assert_eq!(page.state.branches.len(), entries.min(64));
            assert_eq!(page.more, entries > 64);
            assert!(
                page.state
                    .branches
                    .windows(2)
                    .all(|pair| pair[0].key() < pair[1].key())
            );
            assert!(
                page.state
                    .branches
                    .iter()
                    .all(|entry| entry.branch != Some(branch(2)))
            );
            counted.push(page.state.checkpoints.total);
        }
        assert_eq!(counted.len(), 2);
        assert_eq!(counted.iter().sum::<usize>(), 199);
    }

    #[test]
    fn every_partition_publishes_its_own_generation_in_one_all_branches_reset() {
        let mut processor = partitioned_processor();
        processor
            .placement
            .units
            .get_mut(&crate::Unit::partition(0))
            .assured("the declaration contains partition zero")
            .wasm_state_generations
            .as_mut()
            .assured("a WASM execution unit carries its guest generations")
            .begin_branch();
        let request = CommandExecutionReference::parse("reset-every-partition")
            .assured("the fixture reference is valid");
        assert!(begin_reset(
            &mut processor,
            request.clone(),
            WasmStateResetScope::AllBranches,
            WasmStateResetReason::Operator
        ));
        let selections = processor
            .placement
            .units
            .values()
            .map(|scheduled| {
                WasmUnitStateSelection::of_unit(
                    scheduled,
                    Vec::new(),
                    Vec::new(),
                    StateInspectionBranchSelection::All,
                )
                .assured("each WASM partition carries its generation and recovery state")
            })
            .collect::<Vec<_>>();
        assert_eq!(selections[0].default_generation(), generation(3));
        assert_eq!(selections[1].default_generation(), generation(2));
        assert!(selections.iter().all(|selection| {
            selection.reset().is_some_and(|reset| {
                reset.readiness == WasmStateResetReadiness::Resetting
                    && reset.generation() == selection.default_generation()
            })
        }));
        assert!(processor.placement.complete_wasm_state_reset(&request));
        assert!(processor.placement.units.values().all(|unit| {
            unit.wasm_state_reset
                .as_ref()
                .is_some_and(|reset| reset.phase() == WasmStateResetPhase::Ready)
        }));
    }

    #[test]
    fn every_partition_starts_a_generation_when_the_processor_starts_every_branch() {
        let mut processor = partitioned_processor();

        processor.placement.begin_wasm_state_generation();

        for unit in processor.placement.units.keys() {
            assert_eq!(
                unit_generations(&processor, *unit).default_generation(),
                generation(2)
            );
        }
    }

    #[test]
    fn a_partitioned_processor_continues_the_lifetimes_of_each_matching_unit() {
        let mut existing = partitioned_processor();
        existing
            .placement
            .units
            .get_mut(&crate::Unit::partition(0))
            .assured("the declaration contains partition zero")
            .wasm_state_generations
            .as_mut()
            .assured("a WASM execution unit carries its guest generations")
            .begin_branch();
        let mut rescheduled = partitioned_processor();

        continue_lifetimes(&mut rescheduled, &existing);

        for (unit, scheduled) in &rescheduled.placement.units {
            assert_eq!(
                scheduled.wasm_state_generations,
                existing.placement.units[unit].wasm_state_generations,
                "rescheduling must preserve the generations of {unit:?}"
            );
        }
    }

    #[test]
    fn a_new_processor_starts_every_branch_in_the_first_generation() {
        let generations = WasmStateGenerations::first();

        assert_eq!(generations.default_generation(), WasmStateGeneration::FIRST);
        assert_eq!(generations.latest(), WasmStateGeneration::FIRST);
        assert_eq!(generations.of_branch(None), WasmStateGeneration::FIRST);
        // A generation the unit never handed out belongs to an earlier processor of the name.
        assert_eq!(
            generations.of_branch(Some(generation(2))),
            WasmStateGeneration::FIRST
        );
        assert!(!generations.admits(generation(2)));
    }

    #[test]
    fn a_branch_transition_hands_out_the_next_generation_and_leaves_every_other_branch_alone() {
        let mut generations = WasmStateGenerations::first();

        let alpha = generations.begin_branch();
        let beta = generations.begin_branch();
        let alpha_again = generations.begin_branch();

        assert_eq!(alpha, generation(2));
        assert_eq!(beta, generation(3));
        assert_eq!(alpha_again, generation(4));
        assert_eq!(generations.of_branch(Some(alpha_again)), generation(4));
        assert_eq!(generations.of_branch(Some(beta)), generation(3));
        assert_eq!(generations.of_branch(None), WasmStateGeneration::FIRST);
        assert_eq!(generations.latest(), generation(4));
        for handed_out in 1..=4 {
            assert!(generations.admits(generation(handed_out)));
        }
        assert!(!generations.admits(generation(5)));
    }

    #[test]
    fn a_transition_of_every_branch_supersedes_every_branch_of_its_own() {
        let mut generations = WasmStateGenerations::first();
        let alpha = generations.begin_branch();
        let beta = generations.begin_branch();

        let every_branch = generations.begin_every_branch();

        assert_eq!(every_branch, generation(4));
        for own in [Some(alpha), Some(beta), None] {
            assert_eq!(generations.of_branch(own), every_branch);
        }
        assert!(!generations.admits(alpha));
        assert!(!generations.admits(beta));
        assert_eq!(generations.begin_branch(), generation(5));
    }

    #[test]
    fn the_same_transition_from_the_same_generations_publishes_the_same_generation() {
        let mut published = WasmStateGenerations::first();
        published.begin_branch();
        let mut replanned = published.clone();

        published.begin_every_branch();
        replanned.begin_every_branch();

        assert_eq!(published, replanned);
    }

    #[test]
    fn recorded_generations_are_consistent() {
        assert_eq!(
            WasmStateGenerations::recorded(generation(2), generation(5))
                .map(|generations| (generations.default_generation(), generations.latest())),
            Some((generation(2), generation(5)))
        );
        assert_eq!(
            WasmStateGenerations::recorded(generation(3), generation(2)),
            None
        );
    }

    #[test]
    fn a_branch_record_moves_forward_and_keeps_its_processors_apart() {
        let guest = ModelName::from(&crate::WasmProcessorName::parse("guest").assured("valid"));
        let other = ModelName::from(&crate::WasmProcessorName::parse("other").assured("valid"));
        let mut record = BranchWasmStates::none();
        assert!(record.is_empty());

        assert!(record.begin_generation(guest.clone(), generation(3)));
        assert!(!record.begin_generation(guest.clone(), generation(3)));
        assert!(!record.begin_generation(guest.clone(), generation(2)));
        assert!(record.begin_generation(guest.clone(), generation(4)));
        assert_eq!(record.generation_of(&guest), Some(generation(4)));
        assert_eq!(record.generation_of(&other), None);

        let request = WasmStateResetScope::Branch(branch(1)).recovery_request(generation(4));
        assert_eq!(
            record.recovery_of(other.clone()).admit(
                generation(1),
                WasmSavedStateRejection::SnapshotEnvelope,
                request.clone(),
            ),
            WasmStateRecoveryAdmission::Admitted(request)
        );
        assert_eq!(record.generation_of(&other), None);
        assert!(
            record
                .of(&guest)
                .is_some_and(|state| state.recovery.attempt().is_none())
        );

        assert!(record.retain_processors(|processor| processor == &guest));
        assert!(!record.retain_processors(|processor| processor == &guest));
        assert!(record.of(&other).is_none());
        assert_eq!(record.generation_of(&guest), Some(generation(4)));
    }

    #[test]
    fn a_coordinated_branch_reset_advances_once_and_becomes_ready_for_the_same_request() {
        let mut processor = wasm_processor(1, nonzero!(1_000u64));
        let request = CommandExecutionReference::parse("reset-alpha")
            .assured("reset-alpha uses only permitted reference characters");
        let other_request = CommandExecutionReference::parse("reset-beta")
            .expect("the reset reference must be valid");
        let scope = WasmStateResetScope::Branch(branch(1));

        assert!(begin_reset(
            &mut processor,
            request.clone(),
            scope,
            WasmStateResetReason::Operator,
        ));
        assert!(!begin_reset(
            &mut processor,
            request.clone(),
            scope,
            WasmStateResetReason::Operator,
        ));
        let generations = processor
            .placement
            .wasm_state_generations()
            .expect("a WASM processor carries generations");
        assert_eq!(generations.latest(), generation(2));
        assert_eq!(generations.default_generation(), WasmStateGeneration::FIRST);
        let reset = processor
            .placement
            .wasm_state_reset()
            .expect("the reset was published");
        assert_eq!(reset.phase(), WasmStateResetPhase::Publishing);
        assert_eq!(reset.generation(), generation(2));

        assert!(
            !processor
                .placement
                .complete_wasm_state_reset(&other_request)
        );
        assert!(processor.placement.complete_wasm_state_reset(&request));
        assert!(!processor.placement.complete_wasm_state_reset(&request));
        assert_eq!(
            processor
                .placement
                .wasm_state_reset()
                .expect("the reset remains durable after readiness")
                .phase(),
            WasmStateResetPhase::Ready
        );
    }

    #[test]
    fn inspection_fences_generations_the_unit_never_handed_out_and_distinguishes_saved_from_usable()
    {
        let mut processor = wasm_processor(1, nonzero!(1_000u64));
        let request = CommandExecutionReference::parse("reset-alpha")
            .assured("reset-alpha uses only permitted reference characters");
        let scope = WasmStateResetScope::Branch(branch(1));
        assert!(begin_reset(
            &mut processor,
            request.clone(),
            scope,
            WasmStateResetReason::Operator,
        ));
        let resetting = single_unit_selection(
            &processor,
            Vec::new(),
            Vec::new(),
            StateInspectionBranchSelection::All,
        );
        assert_eq!(
            resetting.reset().map(|reset| reset.readiness),
            Some(WasmStateResetReadiness::Resetting)
        );
        let unsaved = single_unit_selection(
            &processor,
            vec![sampled(Some(branch(1)), generation(2), 0)],
            Vec::new(),
            StateInspectionBranchSelection::All,
        );
        assert_eq!(
            unsaved.reset().map(|reset| reset.readiness),
            Some(WasmStateResetReadiness::Resetting),
            "a fresh lifetime that has saved nothing yet is not waiting for its readiness"
        );
        let checkpoints = vec![
            sampled(Some(branch(1)), generation(9), 7),
            sampled(Some(branch(1)), generation(2), 1),
            sampled(Some(branch(2)), WasmStateGeneration::FIRST, 3),
        ];
        let inspection = single_unit_selection(
            &processor,
            checkpoints.clone(),
            Vec::new(),
            StateInspectionBranchSelection::All,
        );
        assert_eq!(
            inspection.reset().map(|reset| reset.readiness),
            Some(WasmStateResetReadiness::AwaitingUsableExecution)
        );
        assert_eq!(
            inspection.reset().map(WasmStateResetInspection::generation),
            Some(generation(2))
        );
        let page = inspection.page(None, 8);
        assert_eq!(page.state.checkpoints.total, 2);
        assert_eq!(
            page.state.progress.published_revision,
            NonZeroU64::new(3),
            "the newest revision of a fenced lifetime is not this unit's"
        );
        assert_eq!(
            page.state.branches,
            vec![
                WasmBranchStateInspection {
                    branch: Some(branch(1)),
                    checkpoint: Some(checkpoints[1].state.clone()),
                    recovery: None,
                    description: None,
                },
                WasmBranchStateInspection {
                    branch: Some(branch(2)),
                    checkpoint: Some(checkpoints[2].state.clone()),
                    recovery: None,
                    description: None,
                },
            ]
        );

        assert!(processor.placement.complete_wasm_state_reset(&request));
        let ready = single_unit_selection(
            &processor,
            checkpoints,
            Vec::new(),
            StateInspectionBranchSelection::All,
        );
        assert_eq!(
            ready.reset().map(|reset| reset.readiness),
            Some(WasmStateResetReadiness::Ready)
        );
    }

    #[test]
    fn inspection_retains_a_failed_restore_without_inventing_checkpoint_success() {
        let processor = wasm_processor(1, nonzero!(1_000u64));
        let recovery = branch_recovery(
            branch(1),
            WasmStateGeneration::FIRST,
            WasmStateRecoveryOutcome::Failed,
        );
        let request = recovery.recovery.request().clone();
        let inspection = single_unit_selection(
            &processor,
            Vec::new(),
            vec![recovery],
            StateInspectionBranchSelection::All,
        );
        assert_eq!(inspection.reset(), None);
        let page = inspection.page(None, 8);
        assert_eq!(page.state.checkpoints, WasmCheckpointCounts::default());
        assert_eq!(
            page.state.recoveries,
            WasmRecoveryCounts {
                attempted: 0,
                recovered: 0,
                failed: 1,
            }
        );
        assert_eq!(
            page.state.branches,
            vec![WasmBranchStateInspection {
                branch: Some(branch(1)),
                checkpoint: None,
                recovery: Some(WasmRecoveryInspection {
                    generation: WasmStateGeneration::FIRST,
                    rejection: WasmSavedStateRejection::ApplicationState,
                    request,
                    outcome: WasmStateRecoveryOutcome::Failed,
                }),
                description: None,
            }]
        );
    }

    #[test]
    fn inspection_lists_the_unparametrized_executions_recovery_from_the_schedule() {
        let mut processor = wasm_processor(1, nonzero!(1_000u64));
        let admitted = admit_recovery(
            &mut processor,
            WasmStateGeneration::FIRST,
            WasmSavedStateRejection::SnapshotEnvelope,
        );
        assert!(matches!(
            admitted,
            Some(WasmStateRecoveryAdmission::Admitted(_))
        ));
        let page = single_unit_selection(
            &processor,
            Vec::new(),
            Vec::new(),
            StateInspectionBranchSelection::Unparametrized,
        )
        .page(None, 8);
        assert_eq!(page.state.recoveries.attempted, 1);
        assert_eq!(
            page.state
                .branches
                .iter()
                .map(WasmBranchStateInspection::key)
                .collect::<Vec<_>>(),
            vec![WasmStateEntryKey(None)]
        );
    }

    #[test]
    fn inspection_counts_where_each_newest_save_still_has_to_go() {
        let processor = wasm_processor(1, nonzero!(1_000u64));
        let checkpoint = |number, published, persisted, replicated: [u64; 2], failed| {
            let mut checkpoint =
                sampled(Some(branch(number)), WasmStateGeneration::FIRST, published);
            checkpoint.state.persisted_revision = NonZeroU64::new(persisted);
            checkpoint.state.replicas = vec![
                replica("node-2", replicated[0]),
                replica("node-3", replicated[1]),
            ];
            checkpoint.state.latest_save_failed = failed;
            checkpoint
        };
        let inspection = single_unit_selection(
            &processor,
            vec![
                // Nothing saved, so nothing is on its way anywhere.
                checkpoint(1, 0, 0, [0, 0], false),
                // The newest save is in memory alone.
                checkpoint(2, 4, 3, [3, 2], false),
                // The newest save is on the disk and on one of two replicas.
                checkpoint(3, 5, 5, [5, 4], false),
                // The newest save is everywhere.
                checkpoint(4, 6, 6, [6, 6], false),
                // The guest's last callback could not be saved; its save before that is everywhere.
                checkpoint(5, 2, 2, [2, 2], true),
                // The guest's very first save failed.
                checkpoint(6, 0, 0, [0, 0], true),
            ],
            Vec::new(),
            StateInspectionBranchSelection::All,
        );
        let page = inspection.page(None, 8);

        assert_eq!(
            page.state.checkpoints,
            WasmCheckpointCounts {
                total: 6,
                empty: 2,
                awaiting_storage: 1,
                awaiting_replicas: 2,
                failed: 2,
            }
        );
        assert_eq!(page.state.entries, 6);
        assert_eq!(page.state.branches.len(), 6);
        assert!(!page.more);
    }

    #[test]
    fn a_units_progress_is_the_newest_revision_of_its_selected_branches() {
        let mut processor = wasm_processor(1, nonzero!(1_000u64));
        let node = |name| ClusterNodeName::parse(name).assured("the fixture names a valid node");
        let unit = processor
            .placement
            .units
            .get_mut(&crate::Unit::SINGLE)
            .assured("an unpartitioned processor schedules its single unit");
        unit.primary_node = Some(node("node-1"));
        unit.assigned_nodes = vec![node("node-1"), node("node-3"), node("node-2")];

        let idle = single_unit_selection(
            &processor,
            Vec::new(),
            Vec::new(),
            StateInspectionBranchSelection::All,
        )
        .page(None, 8);
        let unreported = WasmStateProgress {
            published_revision: None,
            persisted_revision: None,
            replicas: vec![replica("node-3", 0), replica("node-2", 0)],
        };
        assert_eq!(
            idle.state.progress, unreported,
            "a unit without a branch still names the replicas its schedule assigns, in their order"
        );

        let checkpoint = |number, published, persisted, replicas| {
            let mut checkpoint =
                sampled(Some(branch(number)), WasmStateGeneration::FIRST, published);
            checkpoint.state.persisted_revision = NonZeroU64::new(persisted);
            checkpoint.state.replicas = replicas;
            checkpoint
        };
        let checkpoints = vec![
            checkpoint(1, 9, 2, vec![replica("node-3", 4), replica("node-2", 0)]),
            // The owner sampled this branch before it applied the schedule that names node-2.
            checkpoint(2, 6, 5, vec![replica("node-3", 1), replica("node-4", 8)]),
        ];
        let page = single_unit_selection(
            &processor,
            checkpoints.clone(),
            Vec::new(),
            StateInspectionBranchSelection::All,
        )
        .page(None, 1);
        assert_eq!(
            page.state.progress,
            WasmStateProgress {
                published_revision: NonZeroU64::new(9),
                persisted_revision: NonZeroU64::new(5),
                replicas: vec![replica("node-3", 4), replica("node-2", 0)],
            },
            "the maxima cover every selected branch, those beyond the page included"
        );

        let second = single_unit_selection(
            &processor,
            checkpoints,
            Vec::new(),
            StateInspectionBranchSelection::Branch(branch(2)),
        )
        .page(None, 8);
        assert_eq!(second.state.progress.published_revision, NonZeroU64::new(6));
        assert_eq!(
            second.state.progress.replicas,
            vec![replica("node-3", 1), replica("node-2", 0)]
        );
    }

    #[test]
    fn a_page_resumes_after_its_last_entry_and_keeps_the_complete_counts() {
        let processor = wasm_processor(1, nonzero!(1_000u64));
        let checkpoints = (1..=5u8)
            .map(|number| {
                sampled(
                    Some(branch(number)),
                    WasmStateGeneration::FIRST,
                    u64::from(number),
                )
            })
            .collect::<Vec<_>>();
        let selection = single_unit_selection(
            &processor,
            checkpoints,
            Vec::new(),
            StateInspectionBranchSelection::All,
        );

        let mut after = None;
        let mut pages = Vec::new();
        loop {
            let page = selection.clone().page(after, 2);
            assert_eq!(page.state.entries, 5);
            assert_eq!(page.state.checkpoints.total, 5);
            assert_eq!(page.state.checkpoints.awaiting_storage, 5);
            assert_eq!(page.state.progress.published_revision, NonZeroU64::new(5));
            let listed = page
                .state
                .branches
                .iter()
                .map(WasmBranchStateInspection::key)
                .collect::<Vec<_>>();
            pages.push(listed.clone());
            if !page.more {
                break;
            }
            after = listed.last().copied();
        }
        let key = |number| WasmStateEntryKey(Some(branch(number)));
        assert_eq!(
            pages,
            vec![vec![key(1), key(2)], vec![key(3), key(4)], vec![key(5)],]
        );
        let past_the_end = selection.page(Some(key(5)), 2);
        assert!(past_the_end.state.branches.is_empty());
        assert!(!past_the_end.more);
    }

    #[test]
    fn a_selection_lists_and_counts_only_its_branches_while_readiness_reads_every_branch() {
        let mut processor = wasm_processor(1, nonzero!(1_000u64));
        let request = CommandExecutionReference::parse("reset-one")
            .assured("reset-one uses only permitted reference characters");
        assert!(begin_reset(
            &mut processor,
            request,
            WasmStateResetScope::Branch(branch(1)),
            WasmStateResetReason::Operator,
        ));
        let recoveries = vec![branch_recovery(
            branch(3),
            WasmStateGeneration::FIRST,
            WasmStateRecoveryOutcome::Attempted,
        )];
        let checkpoints = vec![
            sampled(Some(branch(1)), generation(2), 1),
            sampled(Some(branch(2)), WasmStateGeneration::FIRST, 4),
            sampled(Some(branch(3)), WasmStateGeneration::FIRST, 9),
        ];

        let second = single_unit_selection(
            &processor,
            checkpoints.clone(),
            recoveries.clone(),
            StateInspectionBranchSelection::Branch(branch(2)),
        );
        assert_eq!(
            second.reset().map(|reset| reset.readiness),
            Some(WasmStateResetReadiness::AwaitingUsableExecution)
        );
        let page = second.page(None, 8);
        assert_eq!(page.state.entries, 1);
        assert_eq!(page.state.checkpoints.total, 1);
        assert_eq!(page.state.progress.published_revision, NonZeroU64::new(4));
        assert!(page.state.recoveries.is_empty());
        assert_eq!(
            page.state
                .branches
                .iter()
                .map(WasmBranchStateInspection::key)
                .collect::<Vec<_>>(),
            vec![WasmStateEntryKey(Some(branch(2)))]
        );

        let third = single_unit_selection(
            &processor,
            checkpoints.clone(),
            recoveries.clone(),
            StateInspectionBranchSelection::Branch(branch(3)),
        )
        .page(None, 8);
        assert_eq!(third.state.entries, 1);
        assert_eq!(third.state.recoveries.attempted, 1);
        let entry = &third.state.branches[0];
        assert_eq!(entry.checkpoint, Some(checkpoints[2].state.clone()));
        assert_eq!(
            entry.recovery.as_ref().map(|recovery| recovery.outcome),
            Some(WasmStateRecoveryOutcome::Attempted)
        );

        let unparametrized = single_unit_selection(
            &processor,
            checkpoints,
            recoveries,
            StateInspectionBranchSelection::Unparametrized,
        )
        .page(None, 8);
        assert_eq!(unparametrized.state.entries, 0);
        assert_eq!(
            unparametrized.state.checkpoints,
            WasmCheckpointCounts::default()
        );
        assert!(unparametrized.state.recoveries.is_empty());
        assert!(!unparametrized.more);
    }

    #[test]
    fn a_unit_without_guest_state_lifetimes_is_refused() {
        let relay = NodeSchedule::new(
            Model::Relay(CreateRelay {
                labels: Default::default(),
                memory_request: None,
                name: "plain".try_into().assured("plain is a valid relay name"),
                schema: "event".try_into().assured("event is a valid schema name"),
                buffer: nonzero!(1usize),
                parametrization: crate::RelayParametrization::unparametrized(),
                materialized_state: None,
            }),
            SchemaFingerprint::from_digest([2; 32]),
        )
        .with_resolved_parametrization(Some(crate::ResolvedParametrization::unparametrized()));
        let scheduled = relay
            .placement
            .units
            .get(&crate::Unit::SINGLE)
            .assured("a relay schedules its single unit");
        assert_eq!(
            WasmUnitStateSelection::of_unit(
                scheduled,
                Vec::new(),
                Vec::new(),
                StateInspectionBranchSelection::All,
            ),
            Err(crate::WasmStateInspectionError::NoLifetimes)
        );
    }

    #[test]
    fn a_refused_lifetime_spends_exactly_one_recovery_attempt() {
        let scope = WasmStateResetScope::Branch(branch(1));
        let refused = WasmStateGeneration::FIRST;
        let mut budget = WasmStateRecoveryBudget::unspent();

        let admitted = budget.admit(
            refused,
            WasmSavedStateRejection::ApplicationState,
            scope.recovery_request(refused),
        );
        let WasmStateRecoveryAdmission::Admitted(request) = admitted else {
            panic!("the first report of a refused lifetime must be admitted: {admitted:?}");
        };
        assert_eq!(request, scope.recovery_request(refused));

        // A second report of the same refused lifetime, from a new owner or after a restart,
        // resumes the attempt that is already recorded rather than starting another one.
        assert_eq!(
            budget.admit(
                refused,
                WasmSavedStateRejection::ApplicationState,
                scope.recovery_request(refused),
            ),
            WasmStateRecoveryAdmission::Resumed(request.clone())
        );

        assert!(budget.settle(&request, WasmStateRecoveryOutcome::Failed));
        assert!(!budget.settle(&request, WasmStateRecoveryOutcome::Recovered));
        assert_eq!(
            budget.admit(
                refused,
                WasmSavedStateRejection::ApplicationState,
                scope.recovery_request(refused),
            ),
            WasmStateRecoveryAdmission::Exhausted
        );

        // A later lifetime of the same branch is a new failure rather than a retry of the one that
        // already spent its attempt.
        let later = generation(4);
        assert!(matches!(
            budget.admit(
                later,
                WasmSavedStateRejection::ApplicationState,
                scope.recovery_request(later),
            ),
            WasmStateRecoveryAdmission::Admitted(_)
        ));
    }

    #[test]
    fn a_recovered_lifetime_answers_a_later_report_of_the_same_refusal() {
        let mut processor = wasm_processor(1, nonzero!(1_000u64));
        let refused = WasmStateGeneration::FIRST;
        let request = WasmStateResetScope::Unparametrized.recovery_request(refused);

        admit_recovery(
            &mut processor,
            refused,
            WasmSavedStateRejection::SnapshotEnvelope,
        )
        .expect("a WASM processor records recoveries");
        assert!(settle_recovery(
            &mut processor,
            &request,
            WasmStateRecoveryOutcome::Recovered,
        ));

        assert_eq!(
            admit_recovery(
                &mut processor,
                refused,
                WasmSavedStateRejection::SnapshotEnvelope,
            ),
            Some(WasmStateRecoveryAdmission::AlreadyRecovered)
        );
        let recorded = processor
            .placement
            .wasm_state_recovery()
            .and_then(WasmStateRecoveryBudget::attempt)
            .expect("the attempt is recorded");
        assert_eq!(recorded.generation(), refused);
        assert_eq!(
            recorded.rejection(),
            WasmSavedStateRejection::SnapshotEnvelope
        );
        assert_eq!(recorded.outcome(), WasmStateRecoveryOutcome::Recovered);
    }

    #[test]
    fn a_recovery_request_names_its_scope_and_generation_without_a_branch_key() {
        let unparametrized = WasmStateResetScope::Unparametrized.recovery_request(generation(4));
        assert_eq!(unparametrized.as_str(), "wasm-recovery.4.unparametrized");

        let parametrized =
            WasmStateResetScope::Branch(branch(0xab)).recovery_request(generation(12));
        assert_eq!(
            parametrized.as_str(),
            format!("wasm-recovery.12.{}", "ab".repeat(32))
        );
    }

    #[test]
    fn recovery_attempts_have_a_json_safe_stored_shape() {
        let mut processor = wasm_processor(1, nonzero!(1_000u64));
        admit_recovery(
            &mut processor,
            generation(2),
            WasmSavedStateRejection::ApplicationState,
        )
        .expect("a WASM processor records recoveries");
        let recovery = processor
            .placement
            .wasm_state_recovery()
            .expect("a WASM processor carries its recovery budget");

        let encoded = serde_json::to_vec(recovery)
            .expect("recovery attempts must have a JSON representation");
        let decoded = serde_json::from_slice::<WasmStateRecoveryBudget>(&encoded)
            .expect("the current recovery shape must decode");

        assert_eq!(&decoded, recovery);
    }

    #[test]
    fn unit_generations_have_a_json_safe_stored_shape() {
        let mut generations = WasmStateGenerations::first();
        generations.begin_branch();

        let encoded = serde_json::to_vec(&generations)
            .expect("unit generations must have a JSON representation");
        let decoded = serde_json::from_slice::<WasmStateGenerations>(&encoded)
            .expect("the current unit generation shape must decode");

        assert_eq!(decoded, generations);
    }

    #[test]
    fn only_a_scheduled_wasm_processor_carries_state_generations() {
        let relay = NodeSchedule::new(
            Model::Relay(CreateRelay {
                labels: Default::default(),
                memory_request: None,
                name: "events".try_into().expect("valid relay name"),
                schema: "event".try_into().expect("valid schema name"),
                buffer: nonzero!(1usize),
                parametrization: crate::RelayParametrization::unparametrized(),
                materialized_state: None,
            }),
            SchemaFingerprint::from_digest([1; 32]),
        )
        .with_resolved_parametrization(Some(crate::ResolvedParametrization::unparametrized()));

        assert_eq!(relay.placement.wasm_state_generations(), None);
        assert_eq!(
            wasm_processor(1, nonzero!(1_000u64))
                .placement
                .wasm_state_generations(),
            Some(&WasmStateGenerations::first())
        );
    }

    #[test]
    fn a_rescheduled_wasm_processor_continues_its_published_lifetimes() {
        let mut existing = wasm_processor(1, nonzero!(1_000u64));
        assert!(begin_reset(
            &mut existing,
            CommandExecutionReference::parse("reset-one").assured("a valid reference"),
            WasmStateResetScope::Branch(branch(1)),
            WasmStateResetReason::Operator,
        ));
        let mut rescheduled = wasm_processor(1, nonzero!(1_000u64));

        continue_lifetimes(&mut rescheduled, &existing);

        assert_eq!(
            rescheduled.placement.wasm_state_generations(),
            existing.placement.wasm_state_generations()
        );
    }

    #[test]
    fn a_limits_change_keeps_the_lifetime_and_a_binding_change_starts_a_new_one() {
        let mut existing = wasm_processor(1, nonzero!(1_000u64));
        let request = CommandExecutionReference::parse("reset-alpha")
            .assured("reset-alpha uses only permitted reference characters");
        assert!(begin_reset(
            &mut existing,
            request.clone(),
            WasmStateResetScope::Branch(branch(1)),
            WasmStateResetReason::Operator,
        ));
        assert!(existing.placement.complete_wasm_state_reset(&request));
        let own = existing
            .placement
            .wasm_state_reset()
            .expect("the reset was published")
            .generation();
        let mut relimited = wasm_processor(1, nonzero!(2_000u64));
        let mut rebound = wasm_processor(2, nonzero!(1_000u64));

        continue_lifetimes(&mut relimited, &existing);
        continue_lifetimes(&mut rebound, &existing);

        assert_eq!(
            relimited.placement.wasm_state_generations(),
            existing.placement.wasm_state_generations()
        );
        assert_eq!(
            relimited.placement.wasm_state_reset(),
            existing.placement.wasm_state_reset()
        );
        assert_eq!(rebound.placement.wasm_state_reset(), None);
        let rebound = rebound
            .placement
            .wasm_state_generations()
            .expect("a WASM processor carries generations");
        assert_eq!(rebound.of_branch(Some(own)), generation(3));
        assert_eq!(rebound.of_branch(None), generation(3));
    }

    #[test]
    fn a_zero_generation_number_is_rejected() {
        assert_eq!(
            WasmStateGeneration::try_from(0),
            Err(InvalidWasmStateGeneration(0))
        );
        assert_eq!(u64::from(generation(9)), 9);
    }

    #[test]
    fn an_inherited_key_reads_the_retained_units_lifetimes_without_inventing_an_origin() {
        let mut node = partitioned_processor();
        let Some(crate::ResolvedParametrization::Parametrized { partitions, .. }) =
            &mut node.node.resolved_parametrization
        else {
            unreachable!("the fixture has a branch");
        };
        *partitions = crate::ResolvedParametrizerPartitions::Inherited(nonzero!(2u16));
        let held = crate::Unit::partition(0);
        let key = branch(1);
        assert!(
            node.placed()
                .wasm_state_generations_of_key(Some(&key), None)
                .is_none()
        );
        assert_eq!(
            node.placed()
                .wasm_state_generations_of_key(Some(&key), Some(held))
                .assured("the retained unit has a real lifetime")
                .default_generation(),
            generation(1)
        );
    }
}
