//! Durable checkpoints and their placement-qualified storage boundary.
//!
//! Layer: infrastructure.
//! - **Owns.** Checkpoint persistence, durable generation selection and recovery records.
//! - **Depends on.** Typed vocabulary and state envelopes, Fjall, and the bounded executor.
//! - **Must not know.** Models, graph decisions or how consensus admits a restore.
//!
#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the infrastructure boundary declared above")
)]

use std::{collections::BTreeSet, fmt, str::FromStr};

use ahash::HashMap;
use error_stack::{Report, ResultExt as _};
use fjall::{Database, Keyspace, KeyspaceCreateOptions, PersistMode, Readable};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::{Executor, MemoryClass, Reservation};
pub(crate) use nervix_interconnect::{RuntimeState, RuntimeStateKind, StateSchema};
use nervix_models::{
    BranchKeyFingerprint, ClusterNodeIncarnation, ClusterNodeName, CoordinationIdentity,
    DomainName, DomainNodeRef, InferencerModelFingerprint, ModelKind, ModelName, NodeRef,
    NodeUnitRef, SchemaFingerprint, Unit, WasmStateGeneration, WasmStateGenerations,
};
use nervix_primitives::{
    publication::{ArcSwap, ArcSwapOption, Guard},
    sync::atomic::{AtomicU64, AtomicUsize, Ordering},
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use thiserror::Error;

use super::{Arc, BranchKey, StdArc, WasmGuestState};

mod backup;
pub(super) mod checkpoint_reader;
mod checkpoint_stream;
pub(super) mod copies;
mod durability;
pub(super) mod generation;
mod key_segments;
mod maintenance;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod identity_properties;
#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod key_properties;
#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod snapshot_properties;
#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod store_properties;
#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod wasm_properties;

use durability::DurabilityBarrier;
use copies::HeldCopy;
use generation::{
    CheckpointMetadata, RESTORE_STATE_CHUNK_BYTES, StateNamespace, StoredCheckpoint, chunk_prefix,
    index_key, physical_placement, read_checkpoint,
};
use key_segments::{
    STATE_GENERATION_KEY_MARKER, STATE_MODEL_KEY_MARKER, STATE_SCHEMA_KEY_MARKER,
    STATE_UNIT_KEY_MARKER, append_unit_key,
};

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct RuntimeStatePlacement {
    pub(in crate::runtime) domain: DomainName,
    pub(crate) state: RuntimeState,
    pub(crate) kind: ModelKind,
    pub(crate) identifier: ModelName,
    pub(crate) unit: Unit,
    pub(in crate::runtime) branch_key: Option<BranchKey>,
}

impl fmt::Display for RuntimeStatePlacement {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let branch_scope = if self.branch_key.is_some() {
            "branch-local"
        } else {
            "unparametrized"
        };
        write!(
            formatter,
            "{branch_scope} {} state",
            self.state.kind().as_str()
        )?;
        if let RuntimeState::WasmProcessor { generation, .. } = self.state {
            write!(formatter, " generation {generation}")?;
        }
        write!(
            formatter,
            " for {} '{}'",
            self.kind.as_str(),
            self.identifier.as_str()
        )?;
        if self.unit != Unit::SINGLE {
            write!(formatter, " unit {:?}", self.unit)?;
        }
        write!(formatter, " in domain '{}'", self.domain.as_str())
    }
}

/// What the committed schedule keys one node's runtime state by: the fingerprint of the schemas its
/// schema-bound state is laid out by and, for a WASM processor, the generation of every branch's
/// guest state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::runtime) struct ScheduledStateIdentity {
    pub(in crate::runtime) schema_fingerprint: SchemaFingerprint,
    pub(in crate::runtime) inferencer_model: Option<InferencerModelFingerprint>,
    pub(in crate::runtime) wasm_state_generations: Option<WasmStateGenerations>,
}

impl ScheduledStateIdentity {
    /// Whether `state` for `branch` is the state this identity currently names.
    ///
    /// State that depends on no schema is current for as long as its node is scheduled. Every other
    /// kind is current only under this identity's schema fingerprint, and WASM guest state only in
    /// the generation this identity names for its branch, so a snapshot of an earlier lifetime is
    /// never current, whatever revision it carries.
    pub(in crate::runtime) fn names(
        &self,
        state: RuntimeState,
        branch: Option<&BranchKeyFingerprint>,
    ) -> bool {
        if let StateSchema::Fingerprinted(schema) = state.schema()
            && schema != self.schema_fingerprint
        {
            return false;
        }
        if let RuntimeState::Inferencer { model, .. } = state {
            return self.inferencer_model == Some(model);
        }
        let RuntimeState::WasmProcessor { generation, .. } = state else {
            return true;
        };
        let Some(generations) = self.wasm_state_generations.as_ref() else {
            return false;
        };
        generations.of_branch(branch) == generation
    }

    /// The state of `kind` for `branch` in the lifetime this identity names, or `None` for WASM
    /// guest state when this identity names no guest-state generation.
    pub(in crate::runtime) fn state_of(
        &self,
        kind: RuntimeStateKind,
        branch: Option<&BranchKeyFingerprint>,
    ) -> Option<RuntimeState> {
        let schema = self.schema_fingerprint;
        let state = match kind {
            RuntimeStateKind::Inferencer => RuntimeState::Inferencer {
                schema,
                model: self.inferencer_model?,
            },
            RuntimeStateKind::BranchAggregated => RuntimeState::BranchAggregated,
            RuntimeStateKind::KafkaOffset => RuntimeState::KafkaOffset,
            RuntimeStateKind::Correlator => RuntimeState::Correlator { schema },
            RuntimeStateKind::Deduplicator => RuntimeState::Deduplicator { schema },
            RuntimeStateKind::MaterializedRelay => RuntimeState::MaterializedRelay { schema },
            RuntimeStateKind::WasmProcessor => {
                let generations = self.wasm_state_generations.as_ref()?;
                RuntimeState::WasmProcessor {
                    schema,
                    generation: generations.of_branch(branch),
                }
            }
            RuntimeStateKind::WindowProcessor => RuntimeState::WindowProcessor { schema },
            RuntimeStateKind::BranchLru => RuntimeState::BranchLru { schema },
        };
        Some(state)
    }
}

#[derive(Debug, Error)]
#[error(
    "runtime state placement for {state} state of {kind} '{identifier}' in domain '{domain}' \
     carries an invalid branch key",
    state = .state.as_str(),
    kind = .kind.as_str()
)]
pub(crate) struct RuntimeStatePlacementError {
    pub(crate) domain: DomainName,
    pub(crate) state: RuntimeStateKind,
    pub(crate) kind: ModelKind,
    pub(crate) identifier: ModelName,
}

/// Which cluster nodes currently own and replicate one runtime state. Ownership moves while the
/// state itself lives on, so a replicated state keeps its roles as rebindable configuration rather
/// than as a construction-time constant.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(in crate::runtime) struct StateReplicationRoles {
    pub(in crate::runtime) primary_node: Option<ClusterNodeName>,
    pub(in crate::runtime) replica_nodes: BTreeSet<ClusterNodeName>,
    pub(in crate::runtime) required_replica_acks: usize,
}

impl StateReplicationRoles {
    pub(in crate::runtime) fn new(
        primary_node: Option<ClusterNodeName>,
        replica_nodes: Vec<ClusterNodeName>,
        required_replica_acks: usize,
    ) -> Self {
        Self {
            primary_node,
            replica_nodes: replica_nodes.into_iter().collect(),
            required_replica_acks,
        }
    }

    pub(in crate::runtime) fn owned_by(primary_node: Option<ClusterNodeName>) -> Self {
        Self {
            primary_node,
            replica_nodes: BTreeSet::new(),
            required_replica_acks: 0,
        }
    }

    fn local_capability(&self, local_node: Option<&ClusterNodeName>) -> StateCapability {
        if self.primary_node.is_none() && self.replica_nodes.is_empty() {
            return StateCapability::Originate;
        }
        if self.primary_node.as_ref() == local_node {
            return StateCapability::Originate;
        }
        if local_node.is_some_and(|node| self.replica_nodes.contains(node)) {
            return StateCapability::InstallSnapshot;
        }
        StateCapability::Read
    }
}

/// The operation one assignment grants over a shared runtime state. A capability token carries
/// this discriminator as well as its generation, so possessing a generation number alone never
/// authorizes an operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::AsRefStr, strum::FromRepr)]
#[strum(serialize_all = "snake_case")]
#[repr(u8)]
pub(in crate::runtime) enum StateCapability {
    Read = 0,
    Originate = 1,
    InstallSnapshot = 2,
}

impl StateCapability {
    /// The tag a packed binding stores this capability as, which is its declared discriminant.
    const fn tag(self) -> u8 {
        match self {
            Self::Read => 0,
            Self::Originate => 1,
            Self::InstallSnapshot => 2,
        }
    }
}

/// The low bits of a packed binding that hold its capability tag; the generation fills the rest.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the packed state binding reserves two low bits for capability discriminants"
    )
)]
const CAPABILITY_TAG_BITS: u32 = 2;
/// How many tags the capability bits hold, which is the factor a generation is scaled by to leave
/// room for them.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the packed state generation is scaled past its capability bits"
    )
)]
const CAPABILITY_TAG_SLOTS: u64 = 1 << CAPABILITY_TAG_BITS;
/// The bits of a packed binding that hold its capability tag.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the packed state binding reads only its low capability bits"
    )
)]
const CAPABILITY_TAG_MASK: u8 = (1 << CAPABILITY_TAG_BITS) - 1;

// A packed binding is read back through the declared discriminant, so every tag must be that
// discriminant and fit in the capability bits. The unassigned binding packs to zero because it is
// generation zero with the read tag.
const _: () = {
    assert!(matches!(
        StateCapability::from_repr(StateCapability::Read.tag()),
        Some(StateCapability::Read)
    ));
    assert!(matches!(
        StateCapability::from_repr(StateCapability::Originate.tag()),
        Some(StateCapability::Originate)
    ));
    assert!(matches!(
        StateCapability::from_repr(StateCapability::InstallSnapshot.tag()),
        Some(StateCapability::InstallSnapshot)
    ));
    assert!(StateCapability::Read.tag() <= CAPABILITY_TAG_MASK);
    assert!(StateCapability::Originate.tag() <= CAPABILITY_TAG_MASK);
    assert!(StateCapability::InstallSnapshot.tag() <= CAPABILITY_TAG_MASK);
    assert!(StateCapability::Read.tag() == 0);
};

/// How many times a rebind spins on the operations it waits for before it yields its thread.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) struct StateAssignmentToken {
    binding: StateAssignmentBinding,
}

/// One assignment of a runtime state: its generation and the capability it grants this node, packed
/// into the single word the authority publishes, so the two are always read together.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) struct StateAssignmentBinding {
    packed: u64,
}

impl StateAssignmentBinding {
    /// The binding before a state is first assigned: generation zero, granting only reads.
    const UNASSIGNED: Self = Self { packed: 0 };

    pub(in crate::runtime) fn token_for(
        self,
        capability: StateCapability,
    ) -> Option<StateAssignmentToken> {
        self.grants(capability)
            .then_some(StateAssignmentToken { binding: self })
    }

    /// The ownership fence this binding acts under. A capture records it so a snapshot sealed
    /// under a superseded assignment is refused instead of installed.
    pub(in crate::runtime) fn fence(self) -> u64 {
        self.generation()
    }

    fn generation(self) -> u64 {
        self.packed >> CAPABILITY_TAG_BITS
    }

    fn capability(self) -> StateCapability {
        let tag = u8::try_from(self.packed & u64::from(CAPABILITY_TAG_MASK))
            .assured("the capability mask keeps a tag within one byte");
        StateCapability::from_repr(tag)
            .assured("a binding is only ever packed from a declared capability")
    }

    fn grants(self, capability: StateCapability) -> bool {
        (self.packed & u64::from(CAPABILITY_TAG_MASK)) == u64::from(capability.tag())
    }

    /// The binding that supersedes this one, granting `capability`.
    fn successor(self, capability: StateCapability) -> Self {
        let generation = self
            .generation()
            .checked_add(1)
            .assured("a packed generation is below 2^62, so the next one fits in a u64");
        let scaled = generation
            .checked_mul(CAPABILITY_TAG_SLOTS)
            .assured("one process cannot apply 2^62 assignments to one runtime state");
        Self {
            packed: scaled | u64::from(capability.tag()),
        }
    }
}

impl std::fmt::Debug for StateAssignmentBinding {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("StateAssignmentBinding")
            .field("generation", &self.generation())
            .field("capability", &self.capability())
            .finish()
    }
}

/// Operations admitted under an assignment that have not finished, counted separately for even and
/// odd generations.
///
/// A rebind waits only for the generation it supersedes. The generation it publishes has the other
/// parity, so operations admitted under the new assignment never delay it.
#[derive(Debug, Default)]
struct StateAdmissions {
    even_generation: AtomicUsize,
    odd_generation: AtomicUsize,
}

impl StateAdmissions {
    fn of_generation(&self, generation: u64) -> &AtomicUsize {
        if generation.is_multiple_of(2) {
            &self.even_generation
        } else {
            &self.odd_generation
        }
    }

    /// Counts one operation in under `generation`. The read-modify-write acquires the read of a
    /// rebind that came before it, so the operation then observes the binding that rebind published.
    fn admit(&self, generation: u64) -> StateAdmission<'_> {
        let admitted = self.of_generation(generation);
        admitted
            .fetch_add(1, Ordering::AcqRel)
            .checked_add(1)
            .assured(
                "every admitted operation occupies a running stack frame, so fewer than \
                 usize::MAX are admitted at once",
            );
        StateAdmission { admitted }
    }

    /// Wait until every operation admitted under `generation` has finished.
    ///
    /// The count is read with a read-modify-write, which reads its newest value. An operation
    /// counted in before the read is waited for, and one counted in after it acquires the read and
    /// observes the binding the rebind published before waiting, so it is refused. A plain load
    /// could miss both: it may return a count from before an admission that preceded it, while that
    /// operation's load of the binding returns the superseded one. Reading the count also acquires
    /// every operation that finished, so what it did happens before the rebind returns.
    ///
    /// Admitted operations are synchronous and never take the barrier, so the wait lasts only as
    /// long as the operations already running. The spin yields through the primitive boundary,
    /// whose yield a deterministic scheduler sees, so that scheduler runs the operations this waits
    /// for instead of the spin.
    fn wait_until_finished(&self, generation: u64, parallelism: usize) {
        let admitted = self.of_generation(generation);
        let spin_limit = if parallelism > 1 { 64 } else { 0 };
        let mut spins = 0_u32;
        while admitted.fetch_add(0, Ordering::AcqRel) != 0 {
            if spins < spin_limit {
                spins = spins
                    .checked_add(1)
                    .verified("the loop only spins while below spin_limit");
                std::hint::spin_loop();
            } else {
                nervix_primitives::thread::yield_now();
            }
        }
    }
}

/// One admitted operation. Releasing it on drop keeps the count exact when the operation panics, so
/// a rebind never waits for an operation that already unwound.
struct StateAdmission<'a> {
    admitted: &'a AtomicUsize,
}

impl Drop for StateAdmission<'_> {
    /// Counts the operation out, releasing what it did to the rebind that waits for it.
    fn drop(&mut self) {
        self.admitted
            .fetch_sub(1, Ordering::Release)
            .checked_sub(1)
            .verified("an admission releases only the count it added");
    }
}

/// Fences every operation over one runtime state to the assignment it was granted under.
///
/// The assignment in force is one packed word and its replication roles are a published snapshot,
/// so checking a capability is a load and a compare and neither is ever read under a lock. The
/// state value outlives individual assignments; short-lived capability handles carry the token
/// returned by `rebind`.
///
/// Operations that replace or restructure the whole state, and captures that must describe one
/// consistent generation, serialize on the barrier. A per-message operation never takes it: it is
/// admitted instead, counting itself in before it compares the binding and out when it finishes,
/// while `rebind` publishes the new binding under the barrier and then waits for the operations
/// admitted under the one it replaced. Both sides reach the admission count by read-modify-write,
/// which are totally ordered, so an admitted operation either observes the new binding and is
/// refused, or finishes before `rebind` returns.
#[derive(Debug)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        key = "state placement authority and generation",
        bound = "one exclusive state-store operation at a time; admitted storage jobs own \
                 synchronous work",
        reason = "the placement retains the authority which fences its checkpoint and reset \
                  generations"
    )
)]
pub(in crate::runtime) struct StateAssignmentAuthority {
    binding: AtomicU64,
    roles: ArcSwap<StateReplicationRoles>,
    admissions: StateAdmissions,
    barrier: nervix_primitives::sync::blocking::Mutex<()>,
}

impl Default for StateAssignmentAuthority {
    fn default() -> Self {
        Self {
            binding: AtomicU64::new(StateAssignmentBinding::UNASSIGNED.packed),
            roles: ArcSwap::from_pointee(StateReplicationRoles::default()),
            admissions: StateAdmissions::default(),
            barrier: nervix_primitives::sync::blocking::Mutex::new(()),
        }
    }
}

impl StateAssignmentAuthority {
    pub(in crate::runtime) fn rebind(
        &self,
        roles: StateReplicationRoles,
        local_node: Option<&ClusterNodeName>,
        parallelism: usize,
    ) -> StateAssignmentBinding {
        self.rebind_publishing(roles, local_node, parallelism, |_| {})
    }

    /// Rebind, and run `publish` with the binding this issues before the barrier is released.
    ///
    /// An operation refused under the binding this replaces that then takes the barrier observes
    /// what `publish` did, because the two run in one critical section. Every operation admitted
    /// under the replaced binding has finished by the time `publish` runs, so what it did happens
    /// before anything a holder of the new binding does. `publish` must not take the barrier.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies the publication of the binding this \
                                   rebind issues; local actions remain analyzed")
    )]
    pub(in crate::runtime) fn rebind_publishing(
        &self,
        roles: StateReplicationRoles,
        local_node: Option<&ClusterNodeName>,
        parallelism: usize,
        publish: impl FnOnce(StateAssignmentBinding),
    ) -> StateAssignmentBinding {
        let _barrier = self.barrier.lock();
        let superseded = self.current_binding();
        let binding = superseded.successor(roles.local_capability(local_node));
        self.roles.store(StdArc::new(roles));
        // Release: a reader that loads this binding also observes the roles published with it.
        self.binding.store(binding.packed, Ordering::Release);
        self.admissions
            .wait_until_finished(superseded.generation(), parallelism);
        publish(binding);
        binding
    }

    pub(in crate::runtime) fn current_binding(&self) -> StateAssignmentBinding {
        StateAssignmentBinding {
            packed: self.binding.load(Ordering::Acquire),
        }
    }

    /// The replication roles of the assignment in force, as `rebind` last published them.
    pub(in crate::runtime) fn roles(&self) -> Guard<StdArc<StateReplicationRoles>> {
        self.roles.load()
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies the assignment-qualified action or typed failure \
                      conversion; local actions remain analyzed"
        )
    )]
    pub(in crate::runtime) fn serialize<T>(&self, action: impl FnOnce() -> T) -> T {
        self.serialize_with(|_| action())
    }

    /// Run `action` under the barrier with the assignment in force while it runs.
    ///
    /// A capture that must record which assignment it observed reads the fence in the same
    /// critical section as the contents, so the two cannot describe different moments: `rebind`
    /// publishes under the same barrier and keeps it until every operation admitted under the
    /// assignment it replaced has finished.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies the assignment-qualified action or typed failure \
                      conversion; local actions remain analyzed"
        )
    )]
    pub(in crate::runtime) fn serialize_with<T>(
        &self,
        action: impl FnOnce(StateAssignmentBinding) -> T,
    ) -> T {
        let _barrier = self.barrier.lock();
        action(self.current_binding())
    }

    /// Run a per-message operation under the assignment `token` was granted, without the barrier.
    ///
    /// The operation is counted as admitted before the binding is compared, which is what lets
    /// `rebind` wait for it, so `action` must not rebind this authority. Operations admitted under
    /// the same assignment run beside each other and beside exclusive operations and captures.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies the assignment-qualified action or typed failure \
                      conversion; local actions remain analyzed"
        )
    )]
    pub(in crate::runtime) fn authorize<T>(
        &self,
        token: StateAssignmentToken,
        required: StateCapability,
        action: impl FnOnce() -> T,
    ) -> Result<T, Report<StateAuthorityError>> {
        if !token.binding.grants(required) {
            return Err(Report::new(StateAuthorityError {
                operation: required,
            }));
        }
        let _admission = self.admissions.admit(token.binding.generation());
        if self.binding.load(Ordering::Acquire) != token.binding.packed {
            return Err(Report::new(StateAuthorityError {
                operation: required,
            }));
        }
        Ok(action())
    }

    /// Run an operation that replaces or restructures the whole state under the barrier.
    ///
    /// It excludes `rebind`, captures and every other exclusive operation, and no operation
    /// admitted under an earlier assignment is still running while it holds the barrier.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies the assignment-qualified action or typed failure \
                      conversion; local actions remain analyzed"
        )
    )]
    pub(in crate::runtime) fn authorize_exclusive<T>(
        &self,
        token: StateAssignmentToken,
        required: StateCapability,
        action: impl FnOnce() -> T,
    ) -> Result<T, Report<StateAuthorityError>> {
        let _barrier = self.barrier.lock();
        if !token.binding.grants(required)
            || self.binding.load(Ordering::Acquire) != token.binding.packed
        {
            return Err(Report::new(StateAuthorityError {
                operation: required,
            }));
        }
        Ok(action())
    }
}

#[derive(Debug, Clone, Copy, Error)]
#[error("runtime state assignment no longer grants {} authority", operation.as_ref())]
pub(in crate::runtime) struct StateAuthorityError {
    operation: StateCapability,
}

/// Why runtime state cannot be placed in the identity the committed schedule publishes for its node.
#[derive(Debug, Error)]
pub(in crate::runtime) enum StateIdentityError {
    #[error(
        "{} '{}' in domain '{}' has no published schema fingerprint",
        .kind.as_str(),
        .identifier.as_str(),
        .domain.as_str()
    )]
    SchemaFingerprintUnpublished {
        domain: DomainName,
        kind: ModelKind,
        identifier: ModelName,
    },
    #[error(
        "{} '{}' in domain '{}' has no published guest-state generation",
        .kind.as_str(),
        .identifier.as_str(),
        .domain.as_str()
    )]
    GenerationUnpublished {
        domain: DomainName,
        kind: ModelKind,
        identifier: ModelName,
    },
}

/// Why an operation over one runtime state failed. The assignment's refusal and the storage
/// failure each keep their own report beneath [`Self::Authority`] and [`Self::Persistence`].
#[derive(Debug, Error)]
pub(in crate::runtime) enum RuntimeStateOperationError {
    #[error("the runtime state's assignment refused the operation")]
    Authority,
    #[error("runtime state storage failed")]
    Persistence,
    #[error(
        "refused materialized snapshot revision {received} while revision {current} is installed"
    )]
    MaterializedSnapshotRevision { received: u64, current: u64 },
    #[error(
        "refused a materialized relay snapshot from branch generation {received} while branch \
         generation {current} is installed"
    )]
    MaterializedSnapshotBranchGeneration { received: u64, current: u64 },
    #[error(
        "refused a materialized relay snapshot sealed under ownership fence {received} while \
         fence {current} is installed"
    )]
    MaterializedSnapshotFence { received: u64, current: u64 },
    #[error("runtime state checkpoint failed: {0}")]
    Checkpoint(String),
    #[error("runtime state replication failed: {0}")]
    Replication(String),
}

pub(in crate::runtime) type RuntimeStateResult<T> = Result<T, Report<RuntimeStateOperationError>>;

impl RuntimeStateOperationError {
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the checkpoint error owns the externally formatted reason \
                                   through its Into contract")
    )]
    pub(in crate::runtime) fn checkpoint(reason: impl Into<String>) -> Report<Self> {
        Report::new(Self::Checkpoint(reason.into()))
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies the assignment-qualified action or typed failure \
                      conversion; local actions remain analyzed"
        )
    )]
    pub(in crate::runtime) fn replication(reason: impl Into<String>) -> Report<Self> {
        Report::new(Self::Replication(reason.into()))
    }
}

/// One checkpoint of the state a placement names. It is stored under that placement and carried
/// beside it, and the placement alone says what the payload is laid out by.
#[derive(Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub(crate) struct PersistedRuntimeStateEntry {
    pub(crate) lsm: u64,
    pub(crate) payload: Vec<u8>,
}

impl PersistedRuntimeStateEntry {
    pub(in crate::runtime) fn is_after(&self, after_lsm: Option<u64>) -> bool {
        match after_lsm {
            Some(after_lsm) => self.lsm > after_lsm,
            None => true,
        }
    }

    /// This checkpoint, when it is newer than `after_lsm`.
    pub(in crate::runtime) fn after(self, after_lsm: Option<u64>) -> Option<Self> {
        if self.is_after(after_lsm) {
            return Some(self);
        }
        None
    }
}

/// Why the node's runtime state storage failed an operation. An encoding or decoding failure keeps
/// the serializer's error, or the [`StoredStateIssue`] the stored bytes have, as its cause.
#[derive(Debug, Error)]
pub(crate) enum RuntimePersistenceError {
    #[error("failed to configure the WASM engine")]
    ConfigureWasmEngine,
    #[error("runtime settings do not satisfy their definitions")]
    InvalidRuntimeSettings,
    #[error("runtime state storage has an invalid format; recreate the node state directory")]
    InvalidStorageFormat,
    #[error("checkpoint placement exceeds the bounded storage key size")]
    CheckpointPlacementTooLarge,
    #[error("checkpoint chunks are incomplete or differ from their declared length and digest")]
    InvalidCheckpointChunks,
    #[error("restore checkpoint staging byte accounting overflowed")]
    RestoreStagingSize,
    #[error(
        "restore checkpoint staging quota of {limit} bytes cannot hold {requested} more bytes \
         with {used} bytes already staged"
    )]
    RestoreStagingQuota {
        limit: u64,
        used: u64,
        requested: u64,
    },
    #[error("restore storage work was cancelled between bounded units")]
    Cancelled,
    #[error("failed to read the restore checkpoint stream")]
    RestoreRead,
    #[error("failed to open runtime state keyspace")]
    OpenKeyspace,
    #[error("failed to read runtime state value")]
    ReadValue,
    #[error("failed to write runtime state value")]
    WriteValue,
    #[error("failed to encode runtime state")]
    EncodeState,
    #[error("failed to encode a native {} checkpoint", .state.as_str())]
    NativeEncoding { state: RuntimeStateKind },
    #[error("failed to decode runtime state")]
    DecodeState,
    #[error(
        "restore installation generation {requested} cannot replace published generation \
         {published}"
    )]
    RestoreGeneration { requested: u64, published: u64 },
    #[error("failed to seal or restore a window snapshot")]
    WindowSnapshot,
    #[error("failed to seal or restore an inferencer snapshot")]
    InferencerSnapshot,
    #[error("deduplicator snapshot has an invalid format header")]
    InvalidDeduplicatorSnapshotHeader,
    #[error("prepared ownership handoff state is unavailable")]
    MissingHandoffPreparation,
    #[error(
        "prepared checkpoint copies belong to a namespace their domain no longer selects; a restore \
         replaced the domain's state since they were prepared"
    )]
    StalePreparedCopies,
    #[error("prepared ownership handoff state does not match the acknowledged checkpoint")]
    HandoffPreparationMismatch,
    #[error("prepared forced ownership recovery state is unavailable")]
    MissingForcedRecoveryPreparation,
    #[error(
        "prepared forced ownership recovery state does not match the active process and schedule"
    )]
    ForcedRecoveryPreparationMismatch,
    #[error("forced ownership recovery decision does not match the scheduled entity state")]
    InvalidForcedRecoveryDecision,
    #[error("local node incarnation is unavailable while activating recovered runtime state")]
    MissingNodeIncarnation,
    #[error("runtime state storage admission failed")]
    StorageAdmission,
    #[error("runtime state storage job did not complete")]
    StorageExecution,
    #[error("failed to synchronize runtime state to stable storage")]
    Synchronize,
}

/// What stored runtime-state bytes get wrong: a key that does not spell a placement, a restore
/// whose staged inventory is incomplete, or a snapshot that repeats a key. It is the cause beneath
/// [`RuntimePersistenceError::DecodeState`], which names no bytes of the payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub(crate) enum StoredStateIssue {
    #[error("runtime state key has no domain separator")]
    KeyDomainSeparator,
    #[error("runtime state key has an invalid state kind")]
    KeyStateKind,
    #[error("runtime state key has no state-kind separator")]
    KeyStateKindSeparator,
    #[error("runtime state key has no model-kind separator")]
    KeyModelKindSeparator,
    #[error("runtime state key has an invalid model kind")]
    KeyModelKind,
    #[error("runtime state key has no identifier separator")]
    KeyIdentifierSeparator,
    #[error("runtime state key has an invalid identifier")]
    KeyIdentifier,
    #[error("runtime state key has no execution unit marker")]
    KeyUnitMarker,
    #[error("runtime state key has a truncated execution unit")]
    KeyUnitTruncated,
    #[error("runtime state key has an invalid execution unit")]
    KeyUnitInvalid,
    #[error("runtime state key has no execution unit separator")]
    KeyUnitSeparator,
    #[error("runtime state key continues after its unparametrized scope")]
    KeyAfterUnparametrizedScope,
    #[error("runtime state key has an invalid branch key")]
    KeyBranchKey,
    #[error("runtime state key has an invalid branch scope")]
    KeyBranchScope,
    #[error("runtime state key has no schema fingerprint")]
    KeySchemaFingerprint,
    #[error("runtime state key has an invalid inferencer model fingerprint")]
    KeyModelFingerprint,
    #[error("runtime state key has a truncated schema fingerprint")]
    KeySchemaFingerprintTruncated,
    #[error("runtime state key has no schema fingerprint separator")]
    KeySchemaFingerprintSeparator,
    #[error("runtime state key has no state generation")]
    KeyStateGeneration,
    #[error("runtime state key has a truncated state generation")]
    KeyStateGenerationTruncated,
    #[error("runtime state key has an invalid state generation")]
    KeyStateGenerationInvalid,
    #[error("runtime state key has no state generation separator")]
    KeyStateGenerationSeparator,
    #[error("restored state installation is incomplete: staged inventory differs")]
    StagedInventoryDiffers,
    #[error("deduplicator snapshot contains a duplicate key")]
    DuplicateDeduplicatorKey,
}

impl StoredStateIssue {
    /// This issue as the decoding failure it causes.
    pub(crate) fn decode_failure(self) -> Report<RuntimePersistenceError> {
        Report::new(self).change_context(RuntimePersistenceError::DecodeState)
    }
}

pub(in crate::runtime) struct RuntimeStateStore {
    db: Database,
    latest: Keyspace,
    lsm_index: Keyspace,
    restore_staging: Keyspace,
    restore_publications: Keyspace,
    checkpoint_chunks: Keyspace,
    restore_staging_max_bytes: u64,
    /// What the unpublished restore namespaces held when they were last measured, kept while that
    /// stays exact. Read and changed only under the installation barrier.
    restore_staging_usage: maintenance::StagedUsageMeasurement,
    handoff_preparations: Keyspace,
    handoff_activations: Keyspace,
    forced_recovery_preparations: Keyspace,
    forced_recovery_completions: Keyspace,
    /// Serializes checkpoint writes, replica installation and complete restore publication.
    replica_installs: Arc<nervix_primitives::sync::blocking::Mutex<()>>,
    /// The chunk sets a receive, a preparation or an offered copy holds beyond the headers that
    /// select them. Added to only under the installation barrier.
    copy_holds: Arc<copies::CopyHolds>,
    /// Makes applied writes durable, one synchronization for every writer waiting at once. The
    /// storage job that synchronizes holds its own handle.
    durability: Arc<DurabilityBarrier>,
    /// Runs the writes that must not occupy an async worker.
    executor: Executor,
}

/// The handles one latest-snapshot write needs, cloned into the storage job that performs it.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        key = "one node state store installation barrier",
        bound = "one admitted checkpoint write or bounded restore storage job; never held across \
                 await",
        reason = "the writer serializes revision comparison, checkpoint writes and complete \
                  restore publication"
    )
)]
struct LatestSnapshotWriter {
    db: Database,
    latest: Keyspace,
    lsm_index: Keyspace,
    restore_publications: Keyspace,
    checkpoint_chunks: Keyspace,
    namespace_view: fjall::Snapshot,
    replica_installs: Arc<nervix_primitives::sync::blocking::Mutex<()>>,
    copy_holds: Arc<copies::CopyHolds>,
}

/// The placement a prepared copy was written under, and the one it is published under.
type RuntimePlacementPair = (RuntimeStatePlacement, RuntimeStatePlacement);

/// What a placement's header selects: its revision, and the chunk set it selects when the
/// checkpoint is stored in pieces.
#[derive(Debug, Clone, Copy, Default)]
struct SelectedCheckpoint {
    lsm: Option<u64>,
    chunks: Option<CheckpointMetadata>,
}

impl LatestSnapshotWriter {
    fn write_owned_snapshot(
        &self,
        placement: &RuntimeStatePlacement,
        snapshot: PersistedRuntimeStateEntry,
    ) -> error_stack::Result<bool, RuntimePersistenceError> {
        self.with_installation(|| {
            let namespace = backup::active_namespace(
                &self.namespace_view,
                &self.restore_publications,
                &placement.domain,
            )?;
            let view = self.db.snapshot();
            if namespace
                != backup::active_namespace(&view, &self.restore_publications, &placement.domain)?
            {
                return Ok(false);
            }
            let key = namespace.key(placement)?;
            let current = self.selected(&view, &key)?;
            if current.lsm.is_some_and(|revision| revision > snapshot.lsm) {
                return Ok(false);
            }
            self.select_payload(&key, current, snapshot)?;
            Ok(true)
        })
    }

    fn write_latest_snapshot(
        &self,
        placement: &RuntimeStatePlacement,
        lsm: u64,
        payload: &[u8],
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        self.write_latest_snapshot_checked(placement, lsm, payload, false)
            .map(|_| ())
    }

    /// Write `entry` as the latest snapshot of `placement` whatever revision the placement held
    /// before. Only state that moved into a placement holding no live state is written this way:
    /// a revision the placement kept from an earlier lifetime of its key is not newer than it.
    fn replace_latest_snapshot(
        &self,
        placement: &RuntimeStatePlacement,
        entry: &PersistedRuntimeStateEntry,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        self.with_installation(|| {
            let namespace = backup::active_namespace(
                &self.db.snapshot(),
                &self.restore_publications,
                &placement.domain,
            )?;
            let placement_key = namespace.key(placement)?;
            let current = self.selected(&self.db.snapshot(), &placement_key)?;
            self.select_payload(&placement_key, current, entry.clone())
        })
    }

    fn write_latest_snapshot_checked(
        &self,
        placement: &RuntimeStatePlacement,
        lsm: u64,
        payload: &[u8],
        require_newer: bool,
    ) -> error_stack::Result<bool, RuntimePersistenceError> {
        self.with_installation(|| {
            let namespace = backup::active_namespace(
                &self.namespace_view,
                &self.restore_publications,
                &placement.domain,
            )?;
            if namespace
                != backup::active_namespace(
                    &self.db.snapshot(),
                    &self.restore_publications,
                    &placement.domain,
                )?
            {
                return Ok(false);
            }
            let placement_key = namespace.key(placement)?;
            // A periodic encode can finish after the backup's forced publication. Preserve the
            // greater revision even when their blocking calls complete in the opposite order.
            let current = self.selected(&self.db.snapshot(), &placement_key)?;
            if current
                .lsm
                .is_some_and(|current| current > lsm || require_newer && current == lsm)
            {
                return Ok(false);
            }
            self.select_payload(
                &placement_key,
                current,
                PersistedRuntimeStateEntry {
                    lsm,
                    payload: payload.to_vec(),
                },
            )?;
            Ok(true)
        })
    }

    /// What `view` selects for `placement_key`: the selected revision, and the chunk set it
    /// selects when it is stored in pieces. Neither reads an inline payload.
    fn selected(
        &self,
        view: &fjall::Snapshot,
        placement_key: &[u8],
    ) -> error_stack::Result<SelectedCheckpoint, RuntimePersistenceError> {
        let lsm = generation::latest_indexed_revision(
            view,
            &self.latest,
            &self.lsm_index,
            placement_key,
        )?;
        let chunks = match view
            .size_of(&self.latest, placement_key)
            .change_context(RuntimePersistenceError::ReadValue)?
        {
            Some(bytes)
                if u64::from(bytes)
                    == u64::try_from(StoredCheckpoint::SEGMENTED_BYTES)
                        .verified("the fixed archived header size fits u64") =>
            {
                let raw = view
                    .get(&self.latest, placement_key)
                    .change_context(RuntimePersistenceError::ReadValue)?
                    .ok_or(RuntimePersistenceError::ReadValue)?;
                match StoredCheckpoint::decode(&raw)? {
                    StoredCheckpoint::Segmented(metadata) => Some(metadata),
                    StoredCheckpoint::Inline(_) => None,
                }
            }
            _ => None,
        };
        Ok(SelectedCheckpoint { lsm, chunks })
    }

    /// Select `entry` as the checkpoint of `placement_key` in place of `current`: stored whole
    /// when it fits one chunk, otherwise as chunks that its header selects only once they are
    /// written. Runs under the installation barrier.
    fn select_payload(
        &self,
        placement_key: &[u8],
        current: SelectedCheckpoint,
        entry: PersistedRuntimeStateEntry,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        if entry.payload.len() <= RESTORE_STATE_CHUNK_BYTES {
            let lsm = entry.lsm;
            return self.select_header(
                placement_key,
                current,
                lsm,
                StoredCheckpoint::encode_owned(entry)?,
                None,
            );
        }
        let metadata = CheckpointMetadata {
            lsm: entry.lsm,
            length: u64::try_from(entry.payload.len()).verified("a payload length fits u64"),
            // Non-security BLAKE3: names and checks node-owned checkpoint chunks.
            digest: *blake3::hash(&entry.payload).as_bytes(),
        };
        copies::write_chunks(
            &self.checkpoint_chunks,
            &chunk_prefix(placement_key, &metadata),
            &entry.payload,
        )?;
        self.select_header(
            placement_key,
            current,
            metadata.lsm,
            StoredCheckpoint::Segmented(metadata).encode()?,
            Some(metadata),
        )
    }

    /// Commit `header`, which selects revision `lsm` and the chunk set `chunks` names, as the
    /// checkpoint of `placement_key` in place of `current`, then remove the chunk set `current`
    /// selected unless something holds it. Runs under the installation barrier.
    fn select_header(
        &self,
        placement_key: &[u8],
        current: SelectedCheckpoint,
        lsm: u64,
        header: Vec<u8>,
        chunks: Option<CheckpointMetadata>,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        let mut batch = self.db.batch();
        batch.insert(&self.latest, placement_key.to_vec(), header);
        if let Some(previous) = current.lsm
            && previous != lsm
        {
            batch.remove(&self.lsm_index, index_key(placement_key, previous));
        }
        batch.insert(
            &self.lsm_index,
            index_key(placement_key, lsm),
            placement_key.to_vec(),
        );
        batch
            .commit()
            .change_context(RuntimePersistenceError::WriteValue)?;
        if let Some(replaced) = current.chunks
            && Some(replaced) != chunks
        {
            self.release_chunks(placement_key, &replaced)?;
        }
        Ok(())
    }

    /// Remove the chunk set `metadata` names under `placement_key` once no header selects it,
    /// unless a receive, a preparation or an offered copy holds it. Runs under the installation
    /// barrier, which every new hold is registered under. A reader keeps the chunks its database
    /// view selected.
    fn release_chunks(
        &self,
        placement_key: &[u8],
        metadata: &CheckpointMetadata,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        let prefix = chunk_prefix(placement_key, metadata);
        if self.copy_holds.holds(&prefix) {
            return Ok(());
        }
        generation::remove_bounded(
            &self.db,
            &self.checkpoint_chunks,
            &prefix,
            |_| Ok(true),
            &mut || Ok(()),
        )?;
        Ok(())
    }

    /// Serializes every publication that replaces stored checkpoints, including a restored set.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the admitted storage caller supplies one synchronous \
                                   checkpoint write or bounded restore generation work; local \
                                   callbacks remain analyzed")
    )]
    fn with_installation<T>(
        &self,
        operation: impl FnOnce() -> error_stack::Result<T, RuntimePersistenceError>,
    ) -> error_stack::Result<T, RuntimePersistenceError> {
        let _installation = self.replica_installs.lock();
        operation()
    }

    fn persist(&self, mode: PersistMode) -> error_stack::Result<(), RuntimePersistenceError> {
        self.db
            .persist(mode)
            .map_err(|cause| Report::new(cause).change_context(RuntimePersistenceError::WriteValue))
    }


    /// Replace the stored snapshot of `placement` with `snapshot` unless the stored one is as new,
    /// and hand back the snapshot it installed.
    fn install_replica_if_newer(
        &self,
        placement: &RuntimeStatePlacement,
        snapshot: PersistedRuntimeStateEntry,
    ) -> error_stack::Result<Option<PersistedRuntimeStateEntry>, RuntimePersistenceError> {
        let installed =
            self.write_latest_snapshot_checked(placement, snapshot.lsm, &snapshot.payload, true)?;
        Ok(installed.then_some(snapshot))
    }
}

/// One checkpoint a preparation keeps: a reference to the copy this store holds in pieces, never
/// its payload.
#[derive(Debug, Archive, RkyvSerialize, RkyvDeserialize)]
struct StoredHandoffCheckpoint {
    placement: nervix_interconnect::StatePlacementEnvelope,
    copy: CheckpointMetadata,
}

#[derive(Debug, Archive, RkyvSerialize, RkyvDeserialize)]
struct StoredHandoffPreparation {
    coordination: CoordinationIdentity,
    operation_id: String,
    source: ClusterNodeName,
    destination: ClusterNodeName,
    source_incarnation: ClusterNodeIncarnation,
    destination_incarnation: ClusterNodeIncarnation,
    domain: DomainName,
    kind: ModelKind,
    identifier: ModelName,
    unit: Unit,
    base_schedule_fingerprint: [u8; 32],
    target_schedule_fingerprint: [u8; 32],
    /// The restore generation of the namespace its copies' chunks are written in, or `None` for
    /// the initial namespace.
    namespace: Option<u64>,
    checkpoints: Vec<StoredHandoffCheckpoint>,
}

#[derive(Debug, Archive, RkyvSerialize, RkyvDeserialize)]
struct StoredForcedRecoveryPreparation {
    recovery: ForcedRuntimeStateRecoveryIdentity,
    destination_incarnation: ClusterNodeIncarnation,
    target_schedule_fingerprint: [u8; 32],
    /// The restore generation of the namespace its copies' chunks are written in, or `None` for
    /// the initial namespace.
    namespace: Option<u64>,
    checkpoints: Vec<StoredHandoffCheckpoint>,
}

#[derive(Debug)]
struct PersistedForcedRecoveryPreparation {
    recovery: ForcedRuntimeStateRecoveryIdentity,
    destination_incarnation: ClusterNodeIncarnation,
    target_schedule_fingerprint: [u8; 32],
    namespace: StateNamespace,
    checkpoints: Vec<(RuntimeStatePlacement, CheckpointMetadata)>,
}

impl PersistedForcedRecoveryPreparation {
    fn accepts(&self, transition: &ForcedRuntimeStateRecoveryTransition<'_>) -> bool {
        self.recovery.matches(transition)
            && self.destination_incarnation == transition.destination_incarnation
            && self.target_schedule_fingerprint == transition.target_schedule_fingerprint
    }
}

/// The durable identity of one forced ownership recovery. Process incarnation and the fingerprint of
/// the unit's target ownership fence the preparation that may be activated, but neither identifies
/// whether this ownership transition already completed.
#[derive(Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub(in crate::runtime) struct ForcedRuntimeStateRecoveryIdentity {
    operation_id: String,
    source: ClusterNodeName,
    destination: ClusterNodeName,
    domain: DomainName,
    entity: NodeRef,
    unit: Unit,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum ForcedRuntimeStateRecoveryAuthorization {
    PreparedCheckpoints,
    /// The node owns zero checkpoint components or the schedule authorizes recreating them all.
    AllowEmptyInventory,
}

impl ForcedRuntimeStateRecoveryAuthorization {
    pub(in crate::runtime) fn allows_empty_inventory(self) -> bool {
        self == Self::AllowEmptyInventory
    }
}

impl ForcedRuntimeStateRecoveryIdentity {
    pub(in crate::runtime) fn matches(
        &self,
        transition: &ForcedRuntimeStateRecoveryTransition<'_>,
    ) -> bool {
        self.operation_id == transition.operation_id
            && self.source == *transition.source
            && self.destination == *transition.destination
            && self.domain == transition.entity.domain
            && self.entity == transition.entity.node
            && self.unit == transition.unit
    }
}

#[derive(Debug)]
pub(in crate::runtime) struct PersistedRuntimeStateHandoffPreparation {
    pub(in crate::runtime) coordination: CoordinationIdentity,
    pub(in crate::runtime) operation_id: String,
    pub(in crate::runtime) source: ClusterNodeName,
    pub(in crate::runtime) destination: ClusterNodeName,
    pub(in crate::runtime) source_incarnation: ClusterNodeIncarnation,
    pub(in crate::runtime) destination_incarnation: ClusterNodeIncarnation,
    pub(in crate::runtime) domain: DomainName,
    pub(in crate::runtime) kind: ModelKind,
    pub(in crate::runtime) identifier: ModelName,
    pub(in crate::runtime) unit: Unit,
    pub(in crate::runtime) base_schedule_fingerprint: [u8; 32],
    pub(in crate::runtime) target_schedule_fingerprint: [u8; 32],
    namespace: StateNamespace,
    pub(in crate::runtime) checkpoints: Vec<(
        nervix_interconnect::StatePlacementEnvelope,
        CheckpointMetadata,
    )>,
}

#[derive(Debug, Clone, Copy)]
pub(in crate::runtime) struct RuntimeStateHandoffTransition<'a> {
    pub(in crate::runtime) coordination: &'a CoordinationIdentity,
    pub(in crate::runtime) operation_id: &'a str,
    pub(in crate::runtime) source: &'a ClusterNodeName,
    pub(in crate::runtime) destination: &'a ClusterNodeName,
    pub(in crate::runtime) source_incarnation: ClusterNodeIncarnation,
    pub(in crate::runtime) destination_incarnation: ClusterNodeIncarnation,
    pub(in crate::runtime) entity: &'a DomainNodeRef,
    pub(in crate::runtime) unit: Unit,
    pub(in crate::runtime) base_schedule_fingerprint: [u8; 32],
    pub(in crate::runtime) target_schedule_fingerprint: [u8; 32],
}

#[derive(Debug, Clone, Copy)]
pub(in crate::runtime) struct ForcedRuntimeStateRecoveryTransition<'a> {
    pub(in crate::runtime) operation_id: &'a str,
    pub(in crate::runtime) source: &'a ClusterNodeName,
    pub(in crate::runtime) destination: &'a ClusterNodeName,
    pub(in crate::runtime) destination_incarnation: ClusterNodeIncarnation,
    pub(in crate::runtime) entity: &'a DomainNodeRef,
    pub(in crate::runtime) unit: Unit,
    pub(in crate::runtime) target_schedule_fingerprint: [u8; 32],
}

impl ForcedRuntimeStateRecoveryTransition<'_> {
    pub(in crate::runtime) fn identity(&self) -> ForcedRuntimeStateRecoveryIdentity {
        ForcedRuntimeStateRecoveryIdentity {
            operation_id: self.operation_id.to_string(),
            source: self.source.clone(),
            destination: self.destination.clone(),
            domain: self.entity.domain.clone(),
            entity: self.entity.node.clone(),
            unit: self.unit,
        }
    }
}

impl RuntimeStatePlacement {
    pub(in crate::runtime) fn as_storage_key(&self) -> Vec<u8> {
        let mut key = Vec::new();
        key.extend_from_slice(self.domain.as_str().as_bytes());
        key.push(0);
        key.push(u8::from(self.state.kind()));
        key.push(0);
        key.extend_from_slice(self.kind.as_str().as_bytes());
        key.push(0);
        key.extend_from_slice(self.identifier.as_str().as_bytes());
        append_unit_key(&mut key, self.unit);
        key.push(0);
        if let StateSchema::Fingerprinted(schema) = self.state.schema() {
            key.push(STATE_SCHEMA_KEY_MARKER);
            key.extend_from_slice(schema.as_digest());
            key.push(0);
        }
        if let RuntimeState::Inferencer { model, .. } = self.state {
            key.push(STATE_MODEL_KEY_MARKER);
            key.extend_from_slice(model.as_digest());
            key.push(0);
        }
        if let RuntimeState::WasmProcessor { generation, .. } = self.state {
            key.push(STATE_GENERATION_KEY_MARKER);
            key.extend_from_slice(&u64::from(generation).to_be_bytes());
            key.push(0);
        }
        match self.branch_key.as_ref() {
            Some(branch_key) => {
                key.push(1);
                key.extend_from_slice(branch_key.as_str().as_bytes());
            }
            None => key.push(0),
        }
        key
    }

    /// This placement in the lifetimes a committed schedule publishes for its node. WASM guest
    /// state moves to the generation `generations` names for its branch; every other kind of state
    /// has a single lifetime and keeps its placement.
    pub(in crate::runtime) fn published_in(
        self,
        generations: Option<&WasmStateGenerations>,
    ) -> Self {
        let RuntimeState::WasmProcessor { schema, .. } = self.state else {
            return self;
        };
        let Some(generations) = generations else {
            return self;
        };
        let branch = self.branch_key.as_ref().map(BranchKey::fingerprint);
        Self {
            state: RuntimeState::WasmProcessor {
                schema,
                generation: generations.of_branch(branch.as_ref()),
            },
            ..self
        }
    }

    pub(in crate::runtime) fn to_remote(&self) -> nervix_interconnect::StatePlacementEnvelope {
        nervix_interconnect::StatePlacementEnvelope {
            domain: self.domain.clone(),
            state: self.state,
            kind: self.kind,
            identifier: self.identifier.clone(),
            unit: self.unit,
            branch_key: BranchKey::to_remote_key(&self.branch_key),
        }
    }

    pub(crate) fn from_remote(
        placement: nervix_interconnect::StatePlacementEnvelope,
    ) -> error_stack::Result<Self, RuntimeStatePlacementError> {
        let branch_key =
            BranchKey::from_remote_key(placement.branch_key).change_context_lazy(|| {
                RuntimeStatePlacementError {
                    domain: placement.domain.clone(),
                    state: placement.state.kind(),
                    kind: placement.kind,
                    identifier: placement.identifier.clone(),
                }
            })?;
        Ok(Self {
            domain: placement.domain,
            state: placement.state,
            kind: placement.kind,
            identifier: placement.identifier,
            unit: placement.unit,
            branch_key,
        })
    }
}

/// The options a keyspace of this store is created with. The engine records them on creation
/// and reuses the recorded memtable size on every later open.
fn keyspace_options() -> KeyspaceCreateOptions {
    KeyspaceCreateOptions::default().max_memtable_size(nervix_models::KEYSPACE_MEMTABLE_BYTES)
}

impl RuntimeStateStore {
    pub(in crate::runtime) fn from_database(
        db: Database,
        executor: Executor,
        restore_staging_max_bytes: u64,
    ) -> error_stack::Result<Self, RuntimePersistenceError> {
        let latest = db
            .keyspace("runtime_state_latest", keyspace_options)
            .change_context(RuntimePersistenceError::OpenKeyspace)?;
        let lsm_index = db
            .keyspace("runtime_state_lsm", keyspace_options)
            .change_context(RuntimePersistenceError::OpenKeyspace)?;
        let restore_staging = db
            .keyspace("runtime_state_restore_staging", keyspace_options)
            .change_context(RuntimePersistenceError::OpenKeyspace)?;
        let restore_publications = db
            .keyspace("runtime_state_restore_publications", keyspace_options)
            .change_context(RuntimePersistenceError::OpenKeyspace)?;
        let checkpoint_chunks = db
            .keyspace("runtime_state_checkpoint_chunks", keyspace_options)
            .change_context(RuntimePersistenceError::OpenKeyspace)?;
        let format = db
            .keyspace("runtime_state_format", keyspace_options)
            .change_context(RuntimePersistenceError::OpenKeyspace)?;
        match format
            .get(b"encoding")
            .change_context(RuntimePersistenceError::ReadValue)?
        {
            Some(value) if value.as_ref() == generation::STORAGE_FORMAT => {}
            Some(_) => return Err(Report::new(RuntimePersistenceError::InvalidStorageFormat)),
            None => {
                for keyspace in [
                    &latest,
                    &lsm_index,
                    &restore_staging,
                    &restore_publications,
                    &checkpoint_chunks,
                ] {
                    if !keyspace
                        .is_empty()
                        .change_context(RuntimePersistenceError::ReadValue)?
                    {
                        return Err(Report::new(RuntimePersistenceError::InvalidStorageFormat));
                    }
                }
                format
                    .insert(b"encoding", generation::STORAGE_FORMAT)
                    .change_context(RuntimePersistenceError::WriteValue)?;
                db.persist(PersistMode::SyncAll)
                    .change_context(RuntimePersistenceError::Synchronize)?;
            }
        }
        let handoff_preparations = db
            .keyspace("runtime_state_handoff_preparations", keyspace_options)
            .change_context(RuntimePersistenceError::OpenKeyspace)?;
        let handoff_activations = db
            .keyspace("runtime_state_handoff_activations", keyspace_options)
            .change_context(RuntimePersistenceError::OpenKeyspace)?;
        let forced_recovery_preparations = db
            .keyspace(
                "runtime_state_forced_recovery_preparations",
                keyspace_options,
            )
            .change_context(RuntimePersistenceError::OpenKeyspace)?;
        let forced_recovery_completions = db
            .keyspace(
                "runtime_state_forced_recovery_completions",
                keyspace_options,
            )
            .change_context(RuntimePersistenceError::OpenKeyspace)?;
        // A stored preparation holds the copies it references for as long as its record exists,
        // across restarts too.
        let copy_holds = copies::CopyHolds::default();
        for item in handoff_preparations.iter() {
            let raw = item.value().change_context(RuntimePersistenceError::ReadValue)?;
            for address in Self::handoff_record_addresses(&raw)? {
                copy_holds.add(address);
            }
        }
        for item in forced_recovery_preparations.iter() {
            let raw = item.value().change_context(RuntimePersistenceError::ReadValue)?;
            for address in Self::forced_recovery_record_addresses(&raw)? {
                copy_holds.add(address);
            }
        }
        Ok(Self {
            db,
            latest,
            lsm_index,
            restore_staging,
            restore_publications,
            checkpoint_chunks,
            restore_staging_max_bytes,
            restore_staging_usage: maintenance::StagedUsageMeasurement::default(),
            handoff_preparations,
            handoff_activations,
            forced_recovery_preparations,
            forced_recovery_completions,
            replica_installs: Arc::new(nervix_primitives::sync::blocking::Mutex::new(())),
            copy_holds: Arc::new(copy_holds),
            durability: Arc::new(DurabilityBarrier::new()),
            executor,
        })
    }

    fn latest_snapshot_writer(&self) -> LatestSnapshotWriter {
        LatestSnapshotWriter {
            db: self.db.clone(),
            latest: self.latest.clone(),
            lsm_index: self.lsm_index.clone(),
            restore_publications: self.restore_publications.clone(),
            checkpoint_chunks: self.checkpoint_chunks.clone(),
            namespace_view: self.db.snapshot(),
            replica_installs: self.replica_installs.clone(),
            copy_holds: self.copy_holds.clone(),
        }
    }

    fn handoff_preparation_key(
        coordination: &CoordinationIdentity,
        operation_id: &str,
        domain: &DomainName,
        kind: ModelKind,
        identifier: &ModelName,
        unit: Unit,
    ) -> Vec<u8> {
        let mut key = coordination.coordinator().as_str().as_bytes().to_vec();
        key.push(0);
        key.extend_from_slice(&coordination.process_epoch().to_be_bytes());
        key.extend_from_slice(&coordination.sequence().to_be_bytes());
        key.push(0);
        key.extend_from_slice(operation_id.as_bytes());
        key.push(0);
        key.extend_from_slice(domain.as_str().as_bytes());
        key.push(0);
        key.extend_from_slice(kind.as_str().as_bytes());
        key.push(0);
        key.extend_from_slice(identifier.as_str().as_bytes());
        append_unit_key(&mut key, unit);
        key
    }

    fn forced_recovery_key(
        domain: &DomainName,
        kind: ModelKind,
        identifier: &ModelName,
        unit: Unit,
    ) -> Vec<u8> {
        let mut key = domain.as_str().as_bytes().to_vec();
        key.push(0);
        key.extend_from_slice(kind.as_str().as_bytes());
        key.push(0);
        key.extend_from_slice(identifier.as_str().as_bytes());
        append_unit_key(&mut key, unit);
        key
    }

    /// The namespace `copies` are written in: they all belong to one domain's selected namespace
    /// when they were prepared. An empty preparation names the initial one.
    fn prepared_namespace<'a>(copies: impl IntoIterator<Item = &'a HeldCopy>) -> StateNamespace {
        copies
            .into_iter()
            .next()
            .map_or(StateNamespace::Initial, HeldCopy::namespace)
    }

    fn stored_namespace(namespace: StateNamespace) -> Option<u64> {
        match namespace {
            StateNamespace::Initial => None,
            StateNamespace::Restored(generation) => Some(generation),
        }
    }

    fn namespace_of(stored: Option<u64>) -> StateNamespace {
        stored.map_or(StateNamespace::Initial, StateNamespace::Restored)
    }

    fn encode_handoff_preparation(
        transition: &RuntimeStateHandoffTransition<'_>,
        checkpoints: &[(RuntimeStatePlacement, HeldCopy)],
    ) -> Result<Vec<u8>, Report<RuntimePersistenceError>> {
        Self::encode_handoff_record(
            transition,
            Self::prepared_namespace(checkpoints.iter().map(|(_, copy)| copy)),
            &checkpoints
                .iter()
                .map(|(placement, copy)| (placement.clone(), copy.metadata()))
                .collect::<Vec<_>>(),
        )
    }

    /// The stored record of a handoff preparation whose copies `checkpoints` reference in
    /// `namespace`.
    fn encode_handoff_record(
        transition: &RuntimeStateHandoffTransition<'_>,
        namespace: StateNamespace,
        checkpoints: &[(RuntimeStatePlacement, CheckpointMetadata)],
    ) -> Result<Vec<u8>, Report<RuntimePersistenceError>> {
        let stored = StoredHandoffPreparation {
            coordination: transition.coordination.clone(),
            operation_id: transition.operation_id.to_string(),
            source: transition.source.clone(),
            destination: transition.destination.clone(),
            source_incarnation: transition.source_incarnation,
            destination_incarnation: transition.destination_incarnation,
            domain: transition.entity.domain.clone(),
            kind: transition.entity.kind(),
            identifier: transition.entity.identifier().clone(),
            unit: transition.unit,
            base_schedule_fingerprint: transition.base_schedule_fingerprint,
            target_schedule_fingerprint: transition.target_schedule_fingerprint,
            namespace: Self::stored_namespace(namespace),
            checkpoints: checkpoints
                .iter()
                .map(|(placement, copy)| StoredHandoffCheckpoint {
                    placement: placement.to_remote(),
                    copy: *copy,
                })
                .collect(),
        };
        rkyv::to_bytes::<rkyv::rancor::Error>(&stored)
            .map(|bytes| bytes.to_vec())
            .change_context(RuntimePersistenceError::EncodeState)
    }

    fn decode_handoff_preparation(
        raw: &[u8],
    ) -> Result<PersistedRuntimeStateHandoffPreparation, Report<RuntimePersistenceError>> {
        let mut aligned = rkyv::util::AlignedVec::<16>::with_capacity(raw.len());
        aligned.extend_from_slice(raw);
        let stored = rkyv::from_bytes::<StoredHandoffPreparation, rkyv::rancor::Error>(&aligned)
            .change_context(RuntimePersistenceError::DecodeState)?;
        Ok(PersistedRuntimeStateHandoffPreparation {
            coordination: stored.coordination,
            operation_id: stored.operation_id,
            source: stored.source,
            destination: stored.destination,
            source_incarnation: stored.source_incarnation,
            destination_incarnation: stored.destination_incarnation,
            domain: stored.domain,
            kind: stored.kind,
            identifier: stored.identifier,
            unit: stored.unit,
            base_schedule_fingerprint: stored.base_schedule_fingerprint,
            target_schedule_fingerprint: stored.target_schedule_fingerprint,
            namespace: Self::namespace_of(stored.namespace),
            checkpoints: stored
                .checkpoints
                .into_iter()
                .map(|checkpoint| (checkpoint.placement, checkpoint.copy))
                .collect(),
        })
    }

    pub(in crate::runtime) fn encode_forced_recovery_preparation(
        transition: &ForcedRuntimeStateRecoveryTransition<'_>,
        checkpoints: &[(RuntimeStatePlacement, HeldCopy)],
    ) -> Result<Vec<u8>, Report<RuntimePersistenceError>> {
        Self::encode_forced_recovery_record(
            transition,
            Self::prepared_namespace(checkpoints.iter().map(|(_, copy)| copy)),
            &checkpoints
                .iter()
                .map(|(placement, copy)| (placement.clone(), copy.metadata()))
                .collect::<Vec<_>>(),
        )
    }

    /// The stored record of a forced recovery preparation whose copies `checkpoints` reference
    /// in `namespace`.
    fn encode_forced_recovery_record(
        transition: &ForcedRuntimeStateRecoveryTransition<'_>,
        namespace: StateNamespace,
        checkpoints: &[(RuntimeStatePlacement, CheckpointMetadata)],
    ) -> Result<Vec<u8>, Report<RuntimePersistenceError>> {
        let stored = StoredForcedRecoveryPreparation {
            recovery: transition.identity(),
            destination_incarnation: transition.destination_incarnation,
            target_schedule_fingerprint: transition.target_schedule_fingerprint,
            namespace: Self::stored_namespace(namespace),
            checkpoints: checkpoints
                .iter()
                .map(|(placement, copy)| StoredHandoffCheckpoint {
                    placement: placement.to_remote(),
                    copy: *copy,
                })
                .collect(),
        };
        rkyv::to_bytes::<rkyv::rancor::Error>(&stored)
            .map(|bytes| bytes.to_vec())
            .change_context(RuntimePersistenceError::EncodeState)
    }

    fn decode_forced_recovery_preparation(
        raw: &[u8],
    ) -> Result<PersistedForcedRecoveryPreparation, Report<RuntimePersistenceError>> {
        let mut aligned = rkyv::util::AlignedVec::<16>::with_capacity(raw.len());
        aligned.extend_from_slice(raw);
        let stored =
            rkyv::from_bytes::<StoredForcedRecoveryPreparation, rkyv::rancor::Error>(&aligned)
                .change_context(RuntimePersistenceError::DecodeState)?;
        let checkpoints = stored
            .checkpoints
            .into_iter()
            .map(|checkpoint| {
                RuntimeStatePlacement::from_remote(checkpoint.placement)
                    .map(|placement| (placement, checkpoint.copy))
                    .change_context(RuntimePersistenceError::DecodeState)
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(PersistedForcedRecoveryPreparation {
            recovery: stored.recovery,
            destination_incarnation: stored.destination_incarnation,
            target_schedule_fingerprint: stored.target_schedule_fingerprint,
            namespace: Self::namespace_of(stored.namespace),
            checkpoints,
        })
    }

    /// The chunk sets the references of a stored preparation name, in `namespace`.
    fn preparation_addresses<'a>(
        namespace: StateNamespace,
        checkpoints: impl IntoIterator<Item = (&'a RuntimeStatePlacement, &'a CheckpointMetadata)>,
    ) -> Result<Vec<Vec<u8>>, Report<RuntimePersistenceError>> {
        checkpoints
            .into_iter()
            .map(|(placement, copy)| Ok(chunk_prefix(&namespace.key(placement)?, copy)))
            .collect()
    }

    /// The chunk sets the stored handoff preparation `raw` names.
    fn handoff_record_addresses(
        raw: &[u8],
    ) -> Result<Vec<Vec<u8>>, Report<RuntimePersistenceError>> {
        let prepared = Self::decode_handoff_preparation(raw)?;
        let checkpoints = prepared
            .checkpoints
            .into_iter()
            .map(|(placement, copy)| {
                RuntimeStatePlacement::from_remote(placement)
                    .map(|placement| (placement, copy))
                    .change_context(RuntimePersistenceError::DecodeState)
            })
            .collect::<Result<Vec<_>, _>>()?;
        Self::preparation_addresses(
            prepared.namespace,
            checkpoints.iter().map(|(placement, copy)| (placement, copy)),
        )
    }

    /// The chunk sets the stored forced recovery preparation `raw` names.
    fn forced_recovery_record_addresses(
        raw: &[u8],
    ) -> Result<Vec<Vec<u8>>, Report<RuntimePersistenceError>> {
        let prepared = Self::decode_forced_recovery_preparation(raw)?;
        Self::preparation_addresses(
            prepared.namespace,
            prepared
                .checkpoints
                .iter()
                .map(|(placement, copy)| (placement, copy)),
        )
    }

    /// Hold the chunk sets a stored preparation names for as long as its record exists. Runs under
    /// the installation barrier.
    fn hold_record(&self, addresses: Vec<Vec<u8>>) {
        for address in addresses {
            self.copy_holds.add(address);
        }
    }

    /// Release what [`Self::hold_record`] held for a record that is gone.
    fn release_record(&self, addresses: &[Vec<u8>]) {
        for address in addresses {
            self.copy_holds.release(address);
        }
    }

    /// Hold `copies`, the references a stored handoff preparation keeps, as the runtime's own
    /// copies of them while it keeps the preparation in memory.
    pub(in crate::runtime) fn hold_prepared_copies(
        &self,
        prepared: &PersistedRuntimeStateHandoffPreparation,
    ) -> Result<Vec<(RuntimeStatePlacement, HeldCopy)>, Report<RuntimePersistenceError>> {
        let writer = self.latest_snapshot_writer();
        writer.with_installation(|| {
            prepared
                .checkpoints
                .iter()
                .map(|(placement, copy)| {
                    let placement = RuntimeStatePlacement::from_remote(placement.clone())
                        .change_context(RuntimePersistenceError::DecodeState)?;
                    let held = writer.hold_in(prepared.namespace, &placement, *copy)?;
                    Ok((placement, held))
                })
                .collect()
        })
    }

    fn encode_forced_recovery_completion(
        transition: &ForcedRuntimeStateRecoveryTransition<'_>,
    ) -> Result<Vec<u8>, Report<RuntimePersistenceError>> {
        rkyv::to_bytes::<rkyv::rancor::Error>(&transition.identity())
            .map(|bytes| bytes.to_vec())
            .change_context(RuntimePersistenceError::EncodeState)
    }

    fn decode_forced_recovery_completion(
        raw: &[u8],
    ) -> Result<ForcedRuntimeStateRecoveryIdentity, Report<RuntimePersistenceError>> {
        let mut aligned = rkyv::util::AlignedVec::<16>::with_capacity(raw.len());
        aligned.extend_from_slice(raw);
        rkyv::from_bytes::<ForcedRuntimeStateRecoveryIdentity, rkyv::rancor::Error>(&aligned)
            .change_context(RuntimePersistenceError::DecodeState)
    }

    pub(in crate::runtime) fn persist_handoff_preparation(
        &self,
        transition: &RuntimeStateHandoffTransition<'_>,
        checkpoints: &[(RuntimeStatePlacement, HeldCopy)],
    ) -> Result<(), Report<RuntimePersistenceError>> {
        let key = Self::handoff_preparation_key(
            transition.coordination,
            transition.operation_id,
            &transition.entity.domain,
            transition.entity.kind(),
            transition.entity.identifier(),
            transition.unit,
        );
        let encoded = Self::encode_handoff_preparation(transition, checkpoints)?;
        let addresses = Self::handoff_record_addresses(&encoded)?;
        self.latest_snapshot_writer().with_installation(|| {
            let previous = self
                .handoff_preparations
                .get(&key)
                .change_context(RuntimePersistenceError::ReadValue)?;
            self.handoff_preparations
                .insert(key.clone(), encoded)
                .change_context(RuntimePersistenceError::WriteValue)?;
            self.hold_record(addresses);
            if let Some(previous) = previous {
                self.release_record(&Self::handoff_record_addresses(&previous)?);
            }
            Ok(())
        })?;
        self.db.persist(PersistMode::SyncAll).map_err(|cause| {
            Report::new(cause).change_context(RuntimePersistenceError::WriteValue)
        })?;
        Ok(())
    }

    pub(in crate::runtime) fn replace_handoff_preparation(
        &self,
        replaced: &RuntimeStateHandoffTransition<'_>,
        replacement: &RuntimeStateHandoffTransition<'_>,
        checkpoints: &[(RuntimeStatePlacement, HeldCopy)],
    ) -> Result<(), Report<RuntimePersistenceError>> {
        let replaced_key = Self::handoff_preparation_key(
            replaced.coordination,
            replaced.operation_id,
            &replaced.entity.domain,
            replaced.entity.kind(),
            replaced.entity.identifier(),
            replaced.unit,
        );
        let replacement_key = Self::handoff_preparation_key(
            replacement.coordination,
            replacement.operation_id,
            &replacement.entity.domain,
            replacement.entity.kind(),
            replacement.entity.identifier(),
            replacement.unit,
        );
        let encoded = Self::encode_handoff_preparation(replacement, checkpoints)?;
        let addresses = Self::handoff_record_addresses(&encoded)?;
        self.latest_snapshot_writer().with_installation(|| {
            let previous = [
                self.handoff_preparations
                    .get(&replaced_key)
                    .change_context(RuntimePersistenceError::ReadValue)?,
                if replacement_key == replaced_key {
                    None
                } else {
                    self.handoff_preparations
                        .get(&replacement_key)
                        .change_context(RuntimePersistenceError::ReadValue)?
                },
            ];
            let mut batch = self.db.batch();
            batch.remove(&self.handoff_preparations, replaced_key.clone());
            batch.remove(&self.handoff_activations, replaced_key.clone());
            batch.insert(&self.handoff_preparations, replacement_key.clone(), encoded);
            batch
                .commit()
                .change_context(RuntimePersistenceError::WriteValue)?;
            self.hold_record(addresses);
            for previous in previous.into_iter().flatten() {
                self.release_record(&Self::handoff_record_addresses(&previous)?);
            }
            Ok(())
        })?;
        self.db.persist(PersistMode::SyncAll).map_err(|cause| {
            Report::new(cause).change_context(RuntimePersistenceError::WriteValue)
        })?;
        Ok(())
    }

    pub(in crate::runtime) fn write_forced_recovery_preparation(
        &self,
        transition: &ForcedRuntimeStateRecoveryTransition<'_>,
        encoded: Vec<u8>,
    ) -> Result<bool, Report<RuntimePersistenceError>> {
        let key = Self::forced_recovery_key(
            &transition.entity.domain,
            transition.entity.kind(),
            transition.entity.identifier(),
            transition.unit,
        );
        if let Some(raw) = self
            .forced_recovery_completions
            .get(&key)
            .map_err(|cause| {
                Report::new(cause).change_context(RuntimePersistenceError::ReadValue)
            })?
        {
            let completed = Self::decode_forced_recovery_completion(raw.as_ref())?;
            if completed.matches(transition) {
                return Ok(false);
            }
        }
        let addresses = Self::forced_recovery_record_addresses(&encoded)?;
        self.latest_snapshot_writer().with_installation(|| {
            let previous = self
                .forced_recovery_preparations
                .get(&key)
                .change_context(RuntimePersistenceError::ReadValue)?;
            let mut batch = self.db.batch();
            batch.remove(&self.forced_recovery_completions, key.clone());
            batch.insert(&self.forced_recovery_preparations, key.clone(), encoded);
            batch
                .commit()
                .change_context(RuntimePersistenceError::WriteValue)?;
            self.hold_record(addresses);
            if let Some(previous) = previous {
                self.release_record(&Self::forced_recovery_record_addresses(&previous)?);
            }
            Ok(true)
        })
    }

    pub(in crate::runtime) fn synchronize_forced_recovery(
        &self,
    ) -> Result<(), Report<RuntimePersistenceError>> {
        self.db
            .persist(PersistMode::SyncAll)
            .change_context(RuntimePersistenceError::WriteValue)
    }

    #[cfg(test)]
    pub(in crate::runtime) fn persist_forced_recovery_preparation(
        &self,
        transition: &ForcedRuntimeStateRecoveryTransition<'_>,
        checkpoints: &[(RuntimeStatePlacement, HeldCopy)],
    ) -> Result<(), Report<RuntimePersistenceError>> {
        let encoded = Self::encode_forced_recovery_preparation(transition, checkpoints)?;
        if self.write_forced_recovery_preparation(transition, encoded)? {
            self.synchronize_forced_recovery()?;
        }
        Ok(())
    }

    /// The runtime holds the unit's preparation slot while comparing and removing its record.
    /// Only staging data for this exact attempt is removed. A different preparation and all
    /// activated state and completion receipts remain available.
    pub(in crate::runtime) fn delete_forced_recovery_preparation(
        &self,
        transition: &ForcedRuntimeStateRecoveryTransition<'_>,
    ) -> Result<bool, Report<RuntimePersistenceError>> {
        let key = Self::forced_recovery_key(
            &transition.entity.domain,
            transition.entity.kind(),
            transition.entity.identifier(),
            transition.unit,
        );
        let raw = self
            .forced_recovery_preparations
            .get(&key)
            .change_context(RuntimePersistenceError::ReadValue)?;
        if let Some(raw) = raw {
            let mut aligned = rkyv::util::AlignedVec::<16>::with_capacity(raw.len());
            aligned.extend_from_slice(&raw);
            let prepared = rkyv::access::<
                ArchivedStoredForcedRecoveryPreparation,
                rkyv::rancor::Error,
            >(&aligned)
            .change_context(RuntimePersistenceError::DecodeState)?;
            let recovery = rkyv::deserialize::<
                ForcedRuntimeStateRecoveryIdentity,
                rkyv::rancor::Error,
            >(&prepared.recovery)
            .change_context(RuntimePersistenceError::DecodeState)?;
            let incarnation = rkyv::deserialize::<ClusterNodeIncarnation, rkyv::rancor::Error>(
                &prepared.destination_incarnation,
            )
            .change_context(RuntimePersistenceError::DecodeState)?;
            if !recovery.matches(transition)
                || incarnation != transition.destination_incarnation
                || prepared.target_schedule_fingerprint != transition.target_schedule_fingerprint
            {
                return Ok(false);
            }
            let addresses = Self::forced_recovery_record_addresses(&raw)?;
            self.forced_recovery_preparations
                .remove(key)
                .change_context(RuntimePersistenceError::WriteValue)?;
            self.release_record(&addresses);
        }
        // Absence can also be the retry of a delete that wrote but did not synchronize.
        Ok(true)
    }

    #[cfg(test)]
    pub(in crate::runtime) fn discard_forced_recovery_preparation(
        &self,
        transition: &ForcedRuntimeStateRecoveryTransition<'_>,
    ) -> Result<(), Report<RuntimePersistenceError>> {
        if self.delete_forced_recovery_preparation(transition)? {
            self.synchronize_forced_recovery()?;
        }
        Ok(())
    }

    /// Activate the forced recovery `transition` names and publish its checkpoints in the lifetimes
    /// `generations` names, which is the committed schedule that accepted the recovery.
    pub(in crate::runtime) fn activate_forced_recovery(
        &self,
        transition: &ForcedRuntimeStateRecoveryTransition<'_>,
        authorization: ForcedRuntimeStateRecoveryAuthorization,
        generations: Option<&WasmStateGenerations>,
    ) -> Result<Option<Vec<(RuntimeStatePlacement, CheckpointMetadata)>>, Report<RuntimePersistenceError>>
    {
        let key = Self::forced_recovery_key(
            &transition.entity.domain,
            transition.entity.kind(),
            transition.entity.identifier(),
            transition.unit,
        );
        if let Some(raw) = self
            .forced_recovery_completions
            .get(&key)
            .map_err(|cause| {
                Report::new(cause).change_context(RuntimePersistenceError::ReadValue)
            })?
        {
            let completed = Self::decode_forced_recovery_completion(raw.as_ref())?;
            if completed.matches(transition) {
                return Ok(None);
            }
        }

        let prepared = self
            .forced_recovery_preparations
            .get(&key)
            .map_err(|cause| {
                Report::new(cause).change_context(RuntimePersistenceError::ReadValue)
            })?;
        let (namespace, checkpoints, addresses) = match prepared {
            Some(raw) => {
                let prepared = Self::decode_forced_recovery_preparation(raw.as_ref())?;
                if prepared.accepts(transition) {
                    let addresses = Self::forced_recovery_record_addresses(raw.as_ref())?;
                    (prepared.namespace, prepared.checkpoints, addresses)
                } else if authorization.allows_empty_inventory() {
                    (StateNamespace::Initial, Vec::new(), Vec::new())
                } else {
                    return Err(Report::new(
                        RuntimePersistenceError::ForcedRecoveryPreparationMismatch,
                    ));
                }
            }
            None if authorization.allows_empty_inventory() => {
                (StateNamespace::Initial, Vec::new(), Vec::new())
            }
            None => {
                return Err(Report::new(
                    RuntimePersistenceError::MissingForcedRecoveryPreparation,
                ));
            }
        };
        let checkpoints = checkpoints
            .into_iter()
            .map(|(placement, copy)| {
                let published = placement.clone().published_in(generations);
                ((placement, published), copy)
            })
            .collect::<Vec<_>>();
        self.replace_entity_copies(
            &transition.entity.domain,
            transition.entity.kind(),
            transition.entity.identifier(),
            transition.unit,
            namespace,
            &checkpoints,
        )?;
        let encoded = Self::encode_forced_recovery_completion(transition)?;
        let mut batch = self.db.batch();
        batch.remove(&self.forced_recovery_preparations, key.clone());
        batch.insert(&self.forced_recovery_completions, key, encoded);
        batch.commit().map_err(|cause| {
            Report::new(cause).change_context(RuntimePersistenceError::WriteValue)
        })?;
        self.release_record(&addresses);
        self.db.persist(PersistMode::SyncAll).map_err(|cause| {
            Report::new(cause).change_context(RuntimePersistenceError::WriteValue)
        })?;
        Ok(Some(
            checkpoints
                .into_iter()
                .map(|((_, published), copy)| (published, copy))
                .collect(),
        ))
    }

    pub(in crate::runtime) fn discard_handoff_preparation(
        &self,
        coordination: &CoordinationIdentity,
        operation_id: &str,
        domain: &DomainName,
        kind: ModelKind,
        identifier: &ModelName,
        unit: Unit,
    ) -> Result<(), Report<RuntimePersistenceError>> {
        let key = Self::handoff_preparation_key(
            coordination,
            operation_id,
            domain,
            kind,
            identifier,
            unit,
        );
        let previous = self
            .handoff_preparations
            .get(&key)
            .change_context(RuntimePersistenceError::ReadValue)?;
        let mut batch = self.db.batch();
        batch.remove(&self.handoff_preparations, key.clone());
        batch.remove(&self.handoff_activations, key);
        batch.commit().map_err(|cause| {
            Report::new(cause).change_context(RuntimePersistenceError::WriteValue)
        })?;
        if let Some(previous) = previous {
            self.release_record(&Self::handoff_record_addresses(&previous)?);
        }
        self.db.persist(PersistMode::SyncAll).map_err(|cause| {
            Report::new(cause).change_context(RuntimePersistenceError::WriteValue)
        })?;
        Ok(())
    }

    pub(in crate::runtime) fn handoff_preparations(
        &self,
    ) -> Result<Vec<PersistedRuntimeStateHandoffPreparation>, Report<RuntimePersistenceError>> {
        let preparations = self
            .handoff_preparations
            .iter()
            .map(|item| {
                let value = item.value().map_err(|cause| {
                    Report::new(cause).change_context(RuntimePersistenceError::ReadValue)
                })?;
                Self::decode_handoff_preparation(value.as_ref())
            })
            .collect::<Result<Vec<_>, Report<RuntimePersistenceError>>>()?;
        Ok(preparations)
    }

    pub(in crate::runtime) fn handoff_activation(
        &self,
        coordination: &CoordinationIdentity,
        operation_id: &str,
        domain: &DomainName,
        kind: ModelKind,
        identifier: &ModelName,
        unit: Unit,
    ) -> Result<Option<PersistedRuntimeStateHandoffPreparation>, Report<RuntimePersistenceError>>
    {
        let key = Self::handoff_preparation_key(
            coordination,
            operation_id,
            domain,
            kind,
            identifier,
            unit,
        );
        let Some(raw) = self.handoff_activations.get(key).map_err(|cause| {
            Report::new(cause).change_context(RuntimePersistenceError::ReadValue)
        })?
        else {
            return Ok(None);
        };
        let preparation = Self::decode_handoff_preparation(raw.as_ref())?;
        Ok(Some(preparation))
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "one admitted ownership handoff activates its stored checkpoints"
        )
    )]
    pub(in crate::runtime) fn activate_handoff_preparation(
        &self,
        transition: &RuntimeStateHandoffTransition<'_>,
        checkpoints: &[(RuntimeStatePlacement, HeldCopy)],
    ) -> Result<(), Report<RuntimePersistenceError>> {
        let _installation = self.replica_installs.lock();
        let preparation_key = Self::handoff_preparation_key(
            transition.coordination,
            transition.operation_id,
            &transition.entity.domain,
            transition.entity.kind(),
            transition.entity.identifier(),
            transition.unit,
        );
        let expected = Self::encode_handoff_preparation(transition, checkpoints)?;
        let stored = self
            .handoff_preparations
            .get(&preparation_key)
            .map_err(|cause| Report::new(cause).change_context(RuntimePersistenceError::ReadValue))?
            .ok_or(RuntimePersistenceError::MissingHandoffPreparation)?;
        if stored.as_ref() != expected {
            return Err(Report::new(
                RuntimePersistenceError::HandoffPreparationMismatch,
            ));
        }
        let addresses = Self::handoff_record_addresses(&expected)?;
        let copies = checkpoints
            .iter()
            .map(|(placement, copy)| ((placement.clone(), placement.clone()), copy.metadata()))
            .collect::<Vec<_>>();
        self.replace_unit_copies(
            &transition.entity.domain,
            transition.entity.kind(),
            transition.entity.identifier(),
            transition.unit,
            Self::prepared_namespace(checkpoints.iter().map(|(_, copy)| copy)),
            &copies,
            |batch| {
                batch.remove(&self.handoff_preparations, preparation_key.clone());
                batch.insert(
                    &self.handoff_activations,
                    preparation_key.clone(),
                    expected.clone(),
                );
            },
        )?;
        self.release_record(&addresses);
        self.db.persist(PersistMode::SyncAll).map_err(|cause| {
            Report::new(cause).change_context(RuntimePersistenceError::WriteValue)
        })?;
        Ok(())
    }

    /// Publish one sealed snapshot generation and make it durable before returning.
    ///
    /// The container and the manifest that names it are one stored value, so a reader either finds
    /// the whole generation or the one before it. Returning only after the durability barrier is
    /// what makes that true across a restart: a generation this call reported as published is on
    /// disk, and one it did not is not referenced by anything.
    pub(in crate::runtime) fn publish_sealed_snapshot(
        &self,
        placement: &RuntimeStatePlacement,
        revision: u64,
        payload: &[u8],
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        let writer = self.latest_snapshot_writer();
        writer.write_latest_snapshot(placement, revision, payload)?;
        writer.persist(PersistMode::SyncAll)
    }

    pub(in crate::runtime) fn persist_latest_snapshot(
        &self,
        placement: &RuntimeStatePlacement,
        lsm: u64,
        payload: &[u8],
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        let writer = self.latest_snapshot_writer();
        writer.write_latest_snapshot(placement, lsm, payload)?;
        writer.persist(PersistMode::Buffer)
    }

    /// Keep the caller's complete snapshot reservation until its owned payload and storage write
    /// finish. This periodic/final work may wait for memory admission or a blocking thread;
    /// dropping the caller cancels admission or the next bounded unit of an admitted job.
    pub(in crate::runtime) async fn persist_owned_snapshot(
        &self,
        placement: &RuntimeStatePlacement,
        snapshot: PersistedRuntimeStateEntry,
        reservation: Reservation,
    ) -> error_stack::Result<bool, RuntimePersistenceError> {
        let writer = self.latest_snapshot_writer();
        let placement = placement.clone();
        self.executor
            .run_blocking(reservation, move |_charge, cancellation| {
                cancellation
                    .check()
                    .change_context(RuntimePersistenceError::Cancelled)?;
                let written = writer.write_owned_snapshot(&placement, snapshot)?;
                if written {
                    writer.persist(PersistMode::Buffer)?;
                }
                Ok(written)
            })
            .await
            .change_context(RuntimePersistenceError::StorageExecution)?
    }

    /// Write the guest state a WASM processor branch checkpointed under `placement`, and return
    /// once it is on stable storage.
    ///
    /// A branch checkpoints after every guest callback, so the write runs as an ordinary blocking
    /// call instead of on the async worker driving the branch, and shares the saved buffer rather
    /// than receiving a copy of it. Its synchronization is shared with every other durable write
    /// in flight on this node.
    pub(in crate::runtime) async fn persist_wasm_checkpoint(
        &self,
        placement: &RuntimeStatePlacement,
        saved: StdArc<WasmGuestState>,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        let writer = self.latest_snapshot_writer();
        let placement = placement.clone();
        let reservation = self
            .executor
            .reserve_admission(MemoryClass::Bulk)
            .await
            .change_context(RuntimePersistenceError::StorageAdmission)?;
        self.executor
            .run_blocking(reservation, move |_charge, _cancellation| {
                writer.write_latest_snapshot(&placement, saved.revision(), saved.bytes())
            })
            .await
            .change_context(RuntimePersistenceError::StorageExecution)??;
        self.synchronize().await
    }

    /// Write the state of a key that moved here from another unit of its entity as the latest
    /// snapshot of `placement`, and return once it is on stable storage, so the unit it left can
    /// forget it.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a claimed key's state is installed once, before its branch resumes here"
        )
    )]
    pub(in crate::runtime) async fn install_moved_snapshot(
        &self,
        placement: &RuntimeStatePlacement,
        snapshot: PersistedRuntimeStateEntry,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        let writer = self.latest_snapshot_writer();
        let placement = placement.clone();
        let reservation = self
            .executor
            .reserve_admission(MemoryClass::Bulk)
            .await
            .change_context(RuntimePersistenceError::StorageAdmission)?;
        self.executor
            .run_blocking(reservation, move |_charge, _cancellation| {
                writer.replace_latest_snapshot(&placement, &snapshot)
            })
            .await
            .change_context(RuntimePersistenceError::StorageExecution)??;
        self.synchronize().await
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "one admitted forced recovery replaces an entity's stored checkpoints"
        )
    )]
    fn replace_entity_copies(
        &self,
        domain: &DomainName,
        kind: ModelKind,
        identifier: &ModelName,
        unit: Unit,
        namespace: StateNamespace,
        copies: &[(RuntimePlacementPair, CheckpointMetadata)],
    ) -> Result<(), Report<RuntimePersistenceError>> {
        let _installation = self.replica_installs.lock();
        self.replace_unit_copies(domain, kind, identifier, unit, namespace, copies, |_| {})
    }

    /// Select `copies` as the only checkpoints of one entity unit, in place of everything the
    /// unit's placements selected before, in one batch with `finish`'s writes. Each copy, written
    /// under the placement it was prepared for in `namespace`, is selected under the placement it
    /// is published under; when the two differ, as a WASM branch's generation does at a forced
    /// recovery, its chunks are copied there first, one at a time. The chunk sets the replaced
    /// headers selected are removed unless something holds them. Runs under the installation
    /// barrier.
    fn replace_unit_copies(
        &self,
        domain: &DomainName,
        kind: ModelKind,
        identifier: &ModelName,
        unit: Unit,
        namespace: StateNamespace,
        copies: &[(RuntimePlacementPair, CheckpointMetadata)],
        finish: impl FnOnce(&mut fjall::OwnedWriteBatch),
    ) -> Result<(), Report<RuntimePersistenceError>> {
        let writer = self.latest_snapshot_writer();
        let view = self.db.snapshot();
        let active = backup::active_namespace(&view, &self.restore_publications, domain)?;
        if active != namespace && !copies.is_empty() {
            return Err(Report::new(RuntimePersistenceError::StalePreparedCopies));
        }
        let domain_prefix = active.prefix(domain);
        let mut replaced = Vec::new();
        for item in view.prefix(&self.latest, domain_prefix) {
            let key = item
                .key()
                .change_context(RuntimePersistenceError::ReadValue)?
                .as_ref()
                .to_vec();
            let (_, stored) = physical_placement(&key)?;
            if stored.kind == kind && stored.identifier == *identifier && stored.unit == unit {
                let selected = writer.selected(&view, &key)?;
                replaced.push((key, selected));
            }
        }
        let mut selected = Vec::with_capacity(copies.len());
        for ((prepared, published), copy) in copies {
            let from = namespace.key(prepared)?;
            let to = active.key(published)?;
            if from != to {
                copies::copy_chunks(&view, &self.checkpoint_chunks, &from, &to, copy)?;
            }
            selected.push((to, *copy));
        }
        let mut batch = self.db.batch();
        for (key, previous) in &replaced {
            batch.remove(&self.latest, key.clone());
            if let Some(lsm) = previous.lsm {
                batch.remove(&self.lsm_index, index_key(key, lsm));
            }
        }
        for (key, copy) in &selected {
            batch.insert(
                &self.latest,
                key.clone(),
                StoredCheckpoint::Segmented(*copy).encode()?,
            );
            batch.insert(&self.lsm_index, index_key(key, copy.lsm), key.clone());
        }
        finish(&mut batch);
        batch
            .commit()
            .change_context(RuntimePersistenceError::WriteValue)?;
        for (key, previous) in replaced {
            if let Some(chunks) = previous.chunks
                && !selected
                    .iter()
                    .any(|(selected_key, copy)| *selected_key == key && *copy == chunks)
            {
                writer.release_chunks(&key, &chunks)?;
            }
        }
        Ok(())
    }

    /// Persist a replicated checkpoint unless the stored one is at least as new, and hand back the
    /// checkpoint when it was written, once it is on stable storage. The comparison and the write
    /// run together in one ordinary blocking call; the synchronization is shared with every other
    /// durable write in flight on this node.
    pub(in crate::runtime) async fn persist_replica_snapshot_if_newer(
        &self,
        placement: &RuntimeStatePlacement,
        snapshot: PersistedRuntimeStateEntry,
    ) -> error_stack::Result<Option<PersistedRuntimeStateEntry>, RuntimePersistenceError> {
        let writer = self.latest_snapshot_writer();
        let placement = placement.clone();
        let reservation = self
            .executor
            .reserve_admission(MemoryClass::Bulk)
            .await
            .change_context(RuntimePersistenceError::StorageAdmission)?;
        let installed = self
            .executor
            .run_blocking(reservation, move |_charge, _cancellation| {
                writer.install_replica_if_newer(&placement, snapshot)
            })
            .await
            .change_context(RuntimePersistenceError::StorageExecution)??;
        if installed.is_some() {
            self.synchronize().await?;
        }
        Ok(installed)
    }

    /// The revision `placement` selects, read from its index entry without its payload.
    pub(in crate::runtime) fn latest_revision(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> error_stack::Result<Option<u64>, RuntimePersistenceError> {
        let view = self.db.snapshot();
        let namespace =
            backup::active_namespace(&view, &self.restore_publications, &placement.domain)?;
        generation::latest_indexed_revision(
            &view,
            &self.latest,
            &self.lsm_index,
            &namespace.key(placement)?,
        )
    }

    pub(in crate::runtime) fn latest_snapshot(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> error_stack::Result<Option<PersistedRuntimeStateEntry>, RuntimePersistenceError> {
        let view = self.db.snapshot();
        let namespace =
            backup::active_namespace(&view, &self.restore_publications, &placement.domain)?;
        let key = namespace.key(placement)?;
        let Some(raw) = view.get(&self.latest, &key).map_err(|cause| {
            Report::new(cause).change_context(RuntimePersistenceError::ReadValue)
        })?
        else {
            return Ok(None);
        };
        let decoded = read_checkpoint(&view, &self.checkpoint_chunks, &key, &raw)?;
        Ok(Some(decoded))
    }

    /// Memory for the two bounded copies of a stored envelope while a checkpoint is opened.
    pub(in crate::runtime) fn bounded_snapshot_working_bytes(
        limit: u64,
    ) -> error_stack::Result<u64, RuntimePersistenceError> {
        let overhead = u64::try_from(
            std::mem::size_of::<generation::ArchivedStoredCheckpoint>()
                + std::mem::align_of::<generation::ArchivedStoredCheckpoint>(),
        )
        .verified("the fixed archive header size fits u64");
        let encoded = limit
            .checked_add(overhead)
            .ok_or_else(|| Report::new(RuntimePersistenceError::RestoreStagingSize))?;
        encoded
            .checked_mul(2)
            .ok_or_else(|| Report::new(RuntimePersistenceError::RestoreStagingSize))
    }

    /// Select the newest transferred or stored checkpoint from one fixed view. A superseded
    /// transfer is released before reading the stored bytes, keeping the same two-buffer bound.
    /// Inline bytes are copied from validated archived storage once; their owned envelope is never
    /// decoded just to count them. Segmented payloads retain the same view through chunk reading.
    pub(in crate::runtime) fn select_latest_snapshot(
        &self,
        placement: &RuntimeStatePlacement,
        limit: u64,
    ) -> error_stack::Result<Option<PersistedRuntimeStateEntry>, RuntimePersistenceError> {
        let view = self.db.snapshot();
        let namespace =
            backup::active_namespace(&view, &self.restore_publications, &placement.domain)?;
        let key = namespace.key(placement)?;
        let revision =
            generation::latest_indexed_revision(&view, &self.latest, &self.lsm_index, &key)?;
        let Some(revision) = revision else {
            return Ok(None);
        };
        let size = view
            .size_of(&self.latest, &key)
            .change_context(RuntimePersistenceError::ReadValue)?
            .ok_or(RuntimePersistenceError::InvalidStorageFormat)?;
        let encoded_limit = Self::bounded_snapshot_working_bytes(limit)? / 2;
        if u64::from(size) > encoded_limit {
            return Err(Report::new(RuntimePersistenceError::InferencerSnapshot));
        }
        let raw = view
            .get(&self.latest, &key)
            .change_context(RuntimePersistenceError::ReadValue)?
            .ok_or(RuntimePersistenceError::ReadValue)?;
        let mut aligned = rkyv::util::AlignedVec::<16>::with_capacity(raw.len());
        aligned.extend_from_slice(&raw);
        drop(raw);
        let header =
            rkyv::access::<generation::ArchivedStoredCheckpoint, rkyv::rancor::Error>(&aligned)
                .change_context(RuntimePersistenceError::DecodeState)?;
        match header {
            generation::ArchivedStoredCheckpoint::Inline(entry) => {
                if entry.lsm.to_native() != revision {
                    return Err(Report::new(RuntimePersistenceError::InvalidStorageFormat));
                }
                crate::inferencer_state_snapshot::check_bound(
                    u64::try_from(entry.payload.len()).verified("a stored payload length fits u64"),
                    limit,
                )
                .change_context(RuntimePersistenceError::InferencerSnapshot)?;
                Ok(Some(PersistedRuntimeStateEntry {
                    lsm: entry.lsm.to_native(),
                    payload: entry.payload.as_slice().to_vec(),
                }))
            }
            generation::ArchivedStoredCheckpoint::Segmented(metadata) => {
                if metadata.lsm.to_native() != revision {
                    return Err(Report::new(RuntimePersistenceError::InvalidStorageFormat));
                }
                crate::inferencer_state_snapshot::check_bound(metadata.length.to_native(), limit)
                    .change_context(RuntimePersistenceError::InferencerSnapshot)?;
                read_checkpoint(&view, &self.checkpoint_chunks, &key, &aligned).map(Some)
            }
        }
    }

    /// The units with a current checkpoint for this exact entity and state kind. Reading only
    /// keys keeps inspection independent of the size of the retained checkpoints.
    pub(in crate::runtime) fn stored_units(
        &self,
        domain: &DomainName,
        state: RuntimeStateKind,
        kind: ModelKind,
        identifier: &ModelName,
    ) -> error_stack::Result<Vec<Unit>, RuntimePersistenceError> {
        let view = self.db.snapshot();
        let namespace = backup::active_namespace(&view, &self.restore_publications, domain)?;
        let mut prefix = namespace.prefix(domain);
        prefix.extend_from_slice(domain.as_str().as_bytes());
        prefix.extend_from_slice(&[0, u8::from(state), 0]);
        prefix.extend_from_slice(kind.as_str().as_bytes());
        prefix.push(0);
        prefix.extend_from_slice(identifier.as_str().as_bytes());
        prefix.push(0);
        let mut units = BTreeSet::new();
        for item in view.prefix(&self.latest, prefix) {
            let key = item
                .key()
                .change_context(RuntimePersistenceError::ReadValue)?;
            let (_, placement) = physical_placement(&key)?;
            units.insert(placement.unit);
        }
        Ok(units.into_iter().collect())
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "domain activation resets the selected entity's persisted state"
        )
    )]
    pub(in crate::runtime) fn purge_entity(
        &self,
        domain: &DomainName,
        state: RuntimeStateKind,
        kind: ModelKind,
        identifier: impl Into<ModelName>,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        let _installation = self.replica_installs.lock();
        let namespace =
            backup::active_namespace(&self.db.snapshot(), &self.restore_publications, domain)?;
        let identifier = identifier.into();
        let mut prefix = namespace.prefix(domain);
        prefix.extend_from_slice(domain.as_str().as_bytes());
        prefix.push(0);
        prefix.push(u8::from(state));
        prefix.push(0);
        prefix.extend_from_slice(kind.as_str().as_bytes());
        prefix.push(0);
        prefix.extend_from_slice(identifier.as_str().as_bytes());
        prefix.push(0);
        let latest_keys = self
            .latest
            .prefix(prefix)
            .map(|item| {
                item.key()
                    .map(|key| key.as_ref().to_vec())
                    .change_context(RuntimePersistenceError::ReadValue)
            })
            .collect::<Result<Vec<_>, _>>()?;
        if latest_keys.is_empty() {
            return Ok(());
        }
        let mut lsm_keys = Vec::new();
        for latest_key in &latest_keys {
            let mut lsm_prefix = latest_key.clone();
            lsm_prefix.push(0);
            lsm_keys.extend(
                self.lsm_index
                    .prefix(lsm_prefix)
                    .map(|item| {
                        item.key()
                            .map(|key| key.as_ref().to_vec())
                            .change_context(RuntimePersistenceError::ReadValue)
                    })
                    .collect::<Result<Vec<_>, _>>()?,
            );
        }
        let mut batch = self.db.batch();
        for key in latest_keys {
            batch.remove(&self.latest, key);
        }
        for key in lsm_keys {
            batch.remove(&self.lsm_index, key);
        }
        batch
            .commit()
            .change_context(RuntimePersistenceError::WriteValue)
    }

    /// Remove every stored state of `domain` that `current` no longer names: state of a node the
    /// schedule dropped, schema-bound state written under another schema fingerprint, and WASM guest
    /// state of a generation the committed schedule has moved past. State that depends on no schema
    /// stays for as long as its node is scheduled.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a committed execution revision retires its unscheduled state identities"
        )
    )]
    pub(in crate::runtime) fn purge_stale_state_identities(
        &self,
        domain: &DomainName,
        current: &HashMap<NodeUnitRef, ScheduledStateIdentity>,
    ) -> Result<(), Report<RuntimePersistenceError>> {
        let _installation = self.replica_installs.lock();
        let namespace =
            backup::active_namespace(&self.db.snapshot(), &self.restore_publications, domain)?;
        let domain_prefix = namespace.prefix(domain);
        let mut stale_latest_keys = Vec::new();
        for item in self.latest.prefix(domain_prefix) {
            let key = {
                let mapping_input = item.key().map(|key| key.as_ref().to_vec());
                match mapping_input {
                    Ok(mapped_value) => Ok(mapped_value),
                    Err(cause) => {
                        Err(Report::new(cause).change_context(RuntimePersistenceError::ReadValue))
                    }
                }
            }?;
            let (_, stored) = physical_placement(&key)?;
            let node = NodeUnitRef::new(NodeRef::new(stored.kind, stored.identifier), stored.unit);
            let is_current = match current.get(&node) {
                Some(identity) => identity.names(stored.state, stored.branch.as_ref()),
                None => false,
            };
            if !is_current {
                stale_latest_keys.push(key);
            }
        }
        if stale_latest_keys.is_empty() {
            return Ok(());
        }

        let mut stale_lsm_keys = Vec::new();
        for latest_key in &stale_latest_keys {
            let mut lsm_prefix = latest_key.clone();
            lsm_prefix.push(0);
            stale_lsm_keys.extend(
                self.lsm_index
                    .prefix(lsm_prefix)
                    .map(|item| {
                        let key = item
                            .key()
                            .change_context(RuntimePersistenceError::ReadValue)?;
                        Ok::<_, Report<RuntimePersistenceError>>(key.as_ref().to_vec())
                    })
                    .collect::<Result<Vec<_>, _>>()?,
            );
        }

        let mut batch = self.db.batch();
        for key in stale_latest_keys {
            batch.remove(&self.latest, key);
        }
        for key in stale_lsm_keys {
            batch.remove(&self.lsm_index, key);
        }
        batch
            .commit()
            .map_err(|cause| Report::new(cause).change_context(RuntimePersistenceError::WriteValue))
    }
}

/// What one domain's selected namespace holds in a runtime state store: the checkpoints it selects,
/// one for every placement it stores, and the revision-index entries kept beside them.
#[cfg(feature = "testing")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StoredRevisionIndex {
    /// The selected checkpoints, one for every stored placement.
    pub checkpoints: usize,
    /// The revision-index entries beside those checkpoints.
    pub index_entries: usize,
}

#[cfg(feature = "testing")]
impl RuntimeStateStore {
    /// Counts what `domain`'s selected namespace holds, reading both counts from one view.
    pub(in crate::runtime) fn stored_revision_index(
        &self,
        domain: &DomainName,
    ) -> error_stack::Result<StoredRevisionIndex, RuntimePersistenceError> {
        let view = self.db.snapshot();
        let namespace = backup::active_namespace(&view, &self.restore_publications, domain)?;
        let prefix = namespace.prefix(domain);
        let checkpoints = Self::count_keys(&view, &self.latest, &prefix)?;
        let index_entries = Self::count_keys(&view, &self.lsm_index, &prefix)?;
        Ok(StoredRevisionIndex {
            checkpoints,
            index_entries,
        })
    }

    fn count_keys(
        view: &fjall::Snapshot,
        keyspace: &Keyspace,
        prefix: &[u8],
    ) -> error_stack::Result<usize, RuntimePersistenceError> {
        let mut count = 0_usize;
        for item in view.prefix(keyspace, prefix) {
            item.key()
                .change_context(RuntimePersistenceError::ReadValue)?;
            count = count
                .checked_add(1)
                .assured("a database holds fewer keys than a usize counts");
        }
        Ok(count)
    }
}

/// The placement a stored runtime-state key encodes: which state and lifetime it is, including the
/// schema fingerprint of schema-bound state, which model owns it, and the branch it belongs to.
pub(in crate::runtime) struct StoredPlacement {
    pub(in crate::runtime) state: RuntimeState,
    pub(in crate::runtime) kind: ModelKind,
    pub(in crate::runtime) identifier: ModelName,
    pub(in crate::runtime) unit: Unit,
    pub(in crate::runtime) branch: Option<BranchKeyFingerprint>,
}

fn stored_placement(key: &[u8]) -> Result<StoredPlacement, Report<RuntimePersistenceError>> {
    let domain_end = key
        .iter()
        .position(|byte| *byte == 0)
        .ok_or_else(|| StoredStateIssue::KeyDomainSeparator.decode_failure())?;
    let state_offset = domain_end
        .checked_add(1)
        .verified("the separator position is an index into this key");
    let state_kind = key
        .get(state_offset)
        .copied()
        .and_then(RuntimeStateKind::from_repr);
    let Some(state_kind) = state_kind else {
        return Err(StoredStateIssue::KeyStateKind.decode_failure());
    };
    let separator = state_offset
        .checked_add(1)
        .verified("the state-kind byte position is an index into this key");
    if key.get(separator) != Some(&0) {
        return Err(StoredStateIssue::KeyStateKindSeparator.decode_failure());
    }
    let kind_start = separator
        .checked_add(1)
        .verified("the state-kind separator read above is inside this key");
    let kind_end = key
        .get(kind_start..)
        .and_then(|rest| rest.iter().position(|byte| *byte == 0));
    let kind_end = kind_end.and_then(|offset| kind_start.checked_add(offset));
    let Some(kind_end) = kind_end else {
        return Err(StoredStateIssue::KeyModelKindSeparator.decode_failure());
    };
    let kind = std::str::from_utf8(&key[kind_start..kind_end])
        .change_context(StoredStateIssue::KeyModelKind)
        .change_context(RuntimePersistenceError::DecodeState)?;
    let kind = ModelKind::from_str(kind)
        .change_context(StoredStateIssue::KeyModelKind)
        .change_context(RuntimePersistenceError::DecodeState)?;
    let identifier_start = kind_end
        .checked_add(1)
        .verified("the model-kind separator position is an index into this key");
    let identifier_end = key
        .get(identifier_start..)
        .and_then(|rest| rest.iter().position(|byte| *byte == 0));
    let identifier_end = identifier_end.and_then(|offset| identifier_start.checked_add(offset));
    let Some(identifier_end) = identifier_end else {
        return Err(StoredStateIssue::KeyIdentifierSeparator.decode_failure());
    };
    let identifier = std::str::from_utf8(&key[identifier_start..identifier_end])
        .change_context(StoredStateIssue::KeyIdentifier)
        .change_context(RuntimePersistenceError::DecodeState)?;
    let identifier = ModelName::decode(identifier)
        .change_context(StoredStateIssue::KeyIdentifier)
        .change_context(RuntimePersistenceError::DecodeState)?;
    let unit_start = identifier_end
        .checked_add(1)
        .verified("the identifier separator position is an index into this key");
    if key.get(unit_start) != Some(&STATE_UNIT_KEY_MARKER) {
        return Err(StoredStateIssue::KeyUnitMarker.decode_failure());
    }
    let tag = key.get(unit_start + 1).copied();
    let ordinal_bytes = match tag {
        Some(0 | 1) => 4,
        Some(2) => 8,
        _ => return Err(StoredStateIssue::KeyUnitInvalid.decode_failure()),
    };
    let unit_end = unit_start
        .checked_add(3 + ordinal_bytes)
        .verified("the checked unit segment fits an allocated key");
    let unit_segment = key
        .get(unit_start..unit_end)
        .ok_or_else(|| StoredStateIssue::KeyUnitTruncated.decode_failure())?;
    if unit_segment[2 + ordinal_bytes] != 0 {
        return Err(StoredStateIssue::KeyUnitSeparator.decode_failure());
    }
    let ordinal = &unit_segment[2..2 + ordinal_bytes];
    let unit = match tag {
        Some(0) if ordinal == [0; 4] => Unit::SINGLE,
        Some(1) => Unit::partition(u32::from_be_bytes(
            ordinal
                .try_into()
                .verified("a partition ordinal has four bytes"),
        )),
        Some(2) => Unit::try_instance(u64::from_be_bytes(
            ordinal
                .try_into()
                .verified("an instance ordinal has eight bytes"),
        ))
        .map_err(|cause| {
            Report::new(cause)
                .change_context(StoredStateIssue::KeyUnitInvalid)
                .change_context(RuntimePersistenceError::DecodeState)
        })?,
        _ => return Err(StoredStateIssue::KeyUnitInvalid.decode_failure()),
    };
    let lifetime_start = unit_end;
    let StoredRuntimeState {
        state,
        branch_start,
    } = stored_runtime_state(key, state_kind, lifetime_start)?;
    let branch = match key.get(branch_start) {
        Some(0) => {
            let scope_end = branch_start
                .checked_add(1)
                .verified("the branch flag read above is inside this key");
            if key.len() != scope_end {
                return Err(StoredStateIssue::KeyAfterUnparametrizedScope.decode_failure());
            }
            None
        }
        Some(1) => {
            let text_start = branch_start
                .checked_add(1)
                .verified("the branch flag read above is inside this key");
            let text = std::str::from_utf8(&key[text_start..])
                .change_context(StoredStateIssue::KeyBranchKey)
                .change_context(RuntimePersistenceError::DecodeState)?;
            Some(BranchKeyFingerprint::of_canonical_text(text))
        }
        _ => {
            return Err(StoredStateIssue::KeyBranchScope.decode_failure());
        }
    };
    Ok(StoredPlacement {
        state,
        kind,
        identifier,
        unit,
        branch,
    })
}

/// The runtime state a stored key names, and where the key's branch scope begins after it.
struct StoredRuntimeState {
    state: RuntimeState,
    branch_start: usize,
}

/// The runtime state of `kind` a key names from `start`: nothing more for state that depends on no
/// schema, the schema fingerprint of every other kind, and after it the generation of WASM guest
/// state.
fn stored_runtime_state(
    key: &[u8],
    kind: RuntimeStateKind,
    start: usize,
) -> Result<StoredRuntimeState, Report<RuntimePersistenceError>> {
    let stored = match kind {
        RuntimeStateKind::BranchAggregated => StoredRuntimeState {
            state: RuntimeState::BranchAggregated,
            branch_start: start,
        },
        RuntimeStateKind::KafkaOffset => StoredRuntimeState {
            state: RuntimeState::KafkaOffset,
            branch_start: start,
        },
        RuntimeStateKind::Inferencer => {
            let (schema, model_start) = stored_schema_fingerprint(key, start)?;
            let digest_start = model_start + 1;
            let end = digest_start + 32;
            if key.get(model_start) != Some(&STATE_MODEL_KEY_MARKER) || key.get(end) != Some(&0) {
                return Err(StoredStateIssue::KeyModelFingerprint.decode_failure());
            }
            let digest = key
                .get(digest_start..end)
                .ok_or_else(|| StoredStateIssue::KeyModelFingerprint.decode_failure())?;
            let digest = <[u8; 32]>::try_from(digest)
                .verified("the checked range contains exactly one model fingerprint");
            StoredRuntimeState {
                state: RuntimeState::Inferencer {
                    schema,
                    model: InferencerModelFingerprint::from_digest(digest),
                },
                branch_start: end + 1,
            }
        }
        RuntimeStateKind::Correlator => {
            let (schema, branch_start) = stored_schema_fingerprint(key, start)?;
            StoredRuntimeState {
                state: RuntimeState::Correlator { schema },
                branch_start,
            }
        }
        RuntimeStateKind::Deduplicator => {
            let (schema, branch_start) = stored_schema_fingerprint(key, start)?;
            StoredRuntimeState {
                state: RuntimeState::Deduplicator { schema },
                branch_start,
            }
        }
        RuntimeStateKind::MaterializedRelay => {
            let (schema, branch_start) = stored_schema_fingerprint(key, start)?;
            StoredRuntimeState {
                state: RuntimeState::MaterializedRelay { schema },
                branch_start,
            }
        }
        RuntimeStateKind::WasmProcessor => {
            let (schema, generation_start) = stored_schema_fingerprint(key, start)?;
            let (generation, branch_start) = stored_state_generation(key, generation_start)?;
            StoredRuntimeState {
                state: RuntimeState::WasmProcessor { schema, generation },
                branch_start,
            }
        }
        RuntimeStateKind::WindowProcessor => {
            let (schema, branch_start) = stored_schema_fingerprint(key, start)?;
            StoredRuntimeState {
                state: RuntimeState::WindowProcessor { schema },
                branch_start,
            }
        }
        RuntimeStateKind::BranchLru => {
            let (schema, branch_start) = stored_schema_fingerprint(key, start)?;
            StoredRuntimeState {
                state: RuntimeState::BranchLru { schema },
                branch_start,
            }
        }
    };
    Ok(stored)
}

/// The schema fingerprint segment a key of schema-bound state carries at `start`, and where the
/// segment after it begins.
fn stored_schema_fingerprint(
    key: &[u8],
    start: usize,
) -> Result<(SchemaFingerprint, usize), Report<RuntimePersistenceError>> {
    if key.get(start) != Some(&STATE_SCHEMA_KEY_MARKER) {
        return Err(StoredStateIssue::KeySchemaFingerprint.decode_failure());
    }
    let fingerprint_start = start
        .checked_add(1)
        .verified("the schema marker read above is inside this key");
    let fingerprint_end = fingerprint_start
        .checked_add(32)
        .assured("a key index is below isize::MAX, so 32 more bytes stay within usize");
    let Some(fingerprint) = key.get(fingerprint_start..fingerprint_end) else {
        return Err(StoredStateIssue::KeySchemaFingerprintTruncated.decode_failure());
    };
    let fingerprint = <[u8; 32]>::try_from(fingerprint)
        .verified("the fingerprint slice above is exactly 32 bytes long");
    if key.get(fingerprint_end) != Some(&0) {
        return Err(StoredStateIssue::KeySchemaFingerprintSeparator.decode_failure());
    }
    let next = fingerprint_end
        .checked_add(1)
        .verified("the separator read above is inside this key");
    Ok((SchemaFingerprint::from_digest(fingerprint), next))
}

/// The generation segment a WASM guest state key carries at `start`, and where its branch scope
/// begins after it.
fn stored_state_generation(
    key: &[u8],
    start: usize,
) -> Result<(WasmStateGeneration, usize), Report<RuntimePersistenceError>> {
    if key.get(start) != Some(&STATE_GENERATION_KEY_MARKER) {
        return Err(StoredStateIssue::KeyStateGeneration.decode_failure());
    }
    let generation_start = start
        .checked_add(1)
        .verified("the generation marker read above is inside this key");
    let generation_end = generation_start
        .checked_add(8)
        .assured("a key index is below isize::MAX, so eight more bytes stay within usize");
    let Some(generation) = key.get(generation_start..generation_end) else {
        return Err(StoredStateIssue::KeyStateGenerationTruncated.decode_failure());
    };
    let generation = <[u8; 8]>::try_from(generation)
        .verified("the generation slice above is exactly eight bytes long");
    let generation = WasmStateGeneration::try_from(u64::from_be_bytes(generation))
        .change_context(StoredStateIssue::KeyStateGenerationInvalid)
        .change_context(RuntimePersistenceError::DecodeState)?;
    if key.get(generation_end) != Some(&0) {
        return Err(StoredStateIssue::KeyStateGenerationSeparator.decode_failure());
    }
    let branch_start = generation_end
        .checked_add(1)
        .verified("the generation separator read above is inside this key");
    Ok((generation, branch_start))
}

#[cfg(test)]
#[path = "../../tests/runtime/state_store.rs"]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "state_store_shuttle_tests.rs"]
mod shuttle_tests;

#[cfg(all(test, feature = "loom"))]
#[path = "state_store_loom_models.rs"]
mod loom_models;
