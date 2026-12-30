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

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
};

use ahash::HashMap;
use error_stack::{Report, ResultExt as _};
use fjall::{Database, Keyspace, KeyspaceCreateOptions, PersistMode, Readable};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::{Executor, Reservation};
pub(crate) use nervix_interconnect::{RuntimeState, RuntimeStateKind, StateSchema};
use nervix_models::{
    BranchKeyFingerprint, CheckpointLineage, CheckpointRevision, ClusterNodeIncarnation,
    ClusterNodeName, CoordinationIdentity, DomainName, DomainNodeRef, InferencerModelFingerprint,
    LocalDatabaseFailures, LocalDatabaseOperation, LocalDatabaseStore, ModelKind, ModelName,
    NodeRef, NodeUnitRef, SchemaFingerprint, Unit, WasmStateGeneration, WasmStateGenerations,
};
use nervix_primitives::{
    publication::{ArcSwap, ArcSwapOption, Guard},
    sync::atomic::{AtomicU64, AtomicUsize, Ordering},
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use thiserror::Error;

use super::{Arc, BranchKey, StdArc};
use crate::local_database::{LocalDatabaseResultExt as _, StoreFailures};

mod backup;
pub(super) mod checkpoint_reader;
mod checkpoint_stream;
pub(super) mod copies;
mod durability;
pub(super) mod generation;
mod key_segments;
mod keys;
pub(in crate::runtime) use keys::StoredPlacement;
use keys::stored_placement;
mod maintenance;
#[cfg(test)]
mod power_failure;
mod preparation_records;
pub(super) mod restored_uploads;
mod saves;
mod shared_snapshot;
pub(super) mod staging_signals;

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

use copies::HeldCopy;
use durability::DurabilityBarrier;
use generation::{
    CheckpointMetadata, RESTORE_STATE_CHUNK_BYTES, StateNamespace, StoredCheckpoint, chunk_prefix,
    physical_placement, read_checkpoint,
};
use key_segments::{
    STATE_GENERATION_KEY_MARKER, STATE_MODEL_KEY_MARKER, STATE_SCHEMA_KEY_MARKER,
    STATE_UNIT_KEY_MARKER, append_unit_key,
};

#[derive(Debug, Clone)]
pub(crate) struct RuntimeStatePlacement {
    pub(in crate::runtime) domain: DomainName,
    pub(crate) state: RuntimeState,
    pub(crate) kind: ModelKind,
    pub(crate) identifier: ModelName,
    pub(crate) unit: Unit,
    pub(in crate::runtime) branch_key: Option<BranchKey>,
    /// Checkpoint history carried with the placement, but not part of its physical state key.
    pub(in crate::runtime) checkpoint_lineage: CheckpointLineageHandle,
}

/// A placement's Raft-committed checkpoint history. Clones held by a continuing local owner share
/// updates. A former owner's handle stays on its earlier history when the runtime installs a new
/// handle for the same physical placement, so an in-flight capture retains its real provenance.
#[derive(Debug, Clone)]
pub(crate) struct CheckpointLineageHandle(Arc<AtomicU64>);

impl From<CheckpointLineage> for CheckpointLineageHandle {
    fn from(lineage: CheckpointLineage) -> Self {
        Self(Arc::new(AtomicU64::new(lineage.raft_index())))
    }
}

impl CheckpointLineageHandle {
    pub(in crate::runtime) fn current(&self) -> CheckpointLineage {
        CheckpointLineage::new(self.0.load(Ordering::SeqCst))
    }

    pub(in crate::runtime) fn store(&self, lineage: CheckpointLineage) {
        self.0.store(lineage.raft_index(), Ordering::SeqCst);
    }
}

impl PartialEq for RuntimeStatePlacement {
    fn eq(&self, other: &Self) -> bool {
        self.domain == other.domain
            && self.state == other.state
            && self.kind == other.kind
            && self.identifier == other.identifier
            && self.unit == other.unit
            && self.branch_key == other.branch_key
    }
}

impl Eq for RuntimeStatePlacement {}

impl RuntimeStatePlacement {
    /// Deterministic total order over physical state placements (excluding the mutable
    /// `checkpoint_lineage` handle), so passes over hash-keyed route tables visit states in the
    /// same order across runs.
    pub(in crate::runtime) fn canonical_order(&self, other: &Self) -> std::cmp::Ordering {
        fn state_order(left: RuntimeState, right: RuntimeState) -> std::cmp::Ordering {
            u8::from(left.kind())
                .cmp(&u8::from(right.kind()))
                .then_with(|| match (left.schema(), right.schema()) {
                    (StateSchema::Independent, StateSchema::Independent) => {
                        std::cmp::Ordering::Equal
                    }
                    (StateSchema::Independent, StateSchema::Fingerprinted(_)) => {
                        std::cmp::Ordering::Less
                    }
                    (StateSchema::Fingerprinted(_), StateSchema::Independent) => {
                        std::cmp::Ordering::Greater
                    }
                    (StateSchema::Fingerprinted(left), StateSchema::Fingerprinted(right)) => {
                        left.as_digest().cmp(right.as_digest())
                    }
                })
                .then_with(|| match (left, right) {
                    (
                        RuntimeState::Inferencer { model: left, .. },
                        RuntimeState::Inferencer { model: right, .. },
                    ) => left.as_digest().cmp(right.as_digest()),
                    (
                        RuntimeState::WasmProcessor {
                            generation: left, ..
                        },
                        RuntimeState::WasmProcessor {
                            generation: right, ..
                        },
                    ) => left.cmp(&right),
                    _ => std::cmp::Ordering::Equal,
                })
        }

        self.domain
            .cmp(&other.domain)
            .then_with(|| self.kind.as_str().cmp(other.kind.as_str()))
            .then_with(|| self.identifier.cmp(&other.identifier))
            .then_with(|| self.unit.cmp(&other.unit))
            .then_with(|| state_order(self.state, other.state))
            .then_with(|| BranchKey::canonical_order(&self.branch_key, &other.branch_key))
    }
}

impl std::hash::Hash for RuntimeStatePlacement {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.domain.hash(state);
        self.state.hash(state);
        self.kind.hash(state);
        self.identifier.hash(state);
        self.unit.hash(state);
        self.branch_key.hash(state);
    }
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
    /// Whether `state` is the state this identity currently names.
    ///
    /// State that depends on no schema is current for as long as its node is scheduled. Every other
    /// kind is current only under this identity's schema fingerprint, and WASM guest state only in
    /// a generation this identity's unit can still run, so a snapshot of a lifetime every branch
    /// has left is never current, whatever revision it carries. Which of those generations one
    /// branch runs is its partition's record, which the branch's owner and the unit's lifecycle
    /// hold; the bound is what every node checks without it.
    pub(in crate::runtime) fn names(&self, state: RuntimeState) -> bool {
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
        generations.admits(generation)
    }

    /// The state of `kind` in the lifetime this identity names, or `None` for WASM
    /// guest state when this identity names no guest-state generation. WASM guest state is named
    /// in the generation of every branch that has not started one of its own; a branch that did
    /// places its state in that generation through `Runtime::wasm_state_placement_for_branch`.
    pub(in crate::runtime) fn state_of(&self, kind: RuntimeStateKind) -> Option<RuntimeState> {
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
                    generation: generations.default_generation(),
                }
            }
            RuntimeStateKind::WindowProcessor => RuntimeState::WindowProcessor { schema },
            RuntimeStateKind::BranchLru => RuntimeState::BranchLru { schema },
            RuntimeStateKind::Reorderer => RuntimeState::Reorderer { schema },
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

    /// How many assignments of the state this process has made, this one included. It orders the
    /// assignments of one state object on this node. Another node counts its own, and so does this
    /// one after a restart, so it never becomes part of a copy that leaves the process.
    pub(in crate::runtime) fn generation(self) -> u64 {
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

    /// Whether this node installs another node's copies of the state, rather than changing the
    /// state itself.
    pub(in crate::runtime) fn installs_copies(self) -> bool {
        self.grants(StateCapability::InstallSnapshot)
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

/// The binding a rebind issued, and the one it superseded.
#[derive(Debug, Clone, Copy)]
pub(in crate::runtime) struct StateRebinding {
    superseded: StateAssignmentBinding,
    pub(in crate::runtime) issued: StateAssignmentBinding,
}

impl StateRebinding {
    /// Whether this node changed the state itself until now and does so no longer.
    pub(in crate::runtime) fn ends_origination(self) -> bool {
        self.superseded.grants(StateCapability::Originate)
            && !self.issued.grants(StateCapability::Originate)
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
    /// Issue the binding `roles` give this node, and run `publish` with it and the binding it
    /// supersedes before the barrier is released.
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
    pub(in crate::runtime) fn rebind(
        &self,
        roles: StateReplicationRoles,
        local_node: Option<&ClusterNodeName>,
        parallelism: usize,
        publish: impl FnOnce(StateRebinding),
    ) -> StateAssignmentBinding {
        let _barrier = self.barrier.lock();
        let superseded = self.current_binding();
        let binding = superseded.successor(roles.local_capability(local_node));
        self.roles.store(StdArc::new(roles));
        // Release: a reader that loads this binding also observes the roles published with it.
        self.binding.store(binding.packed, Ordering::Release);
        self.admissions
            .wait_until_finished(superseded.generation(), parallelism);
        publish(StateRebinding {
            superseded,
            issued: binding,
        });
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
    /// A capture that must record which assignment it observed reads the binding in the same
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
    SchemaFingerprint {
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
    GuestGeneration {
        domain: DomainName,
        kind: ModelKind,
        identifier: ModelName,
    },
    #[error(
        "{} '{}' in domain '{}' has no committed checkpoint owner run",
        .kind.as_str(),
        .identifier.as_str(),
        .domain.as_str()
    )]
    CheckpointLineage {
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
    pub(crate) lineage: CheckpointLineage,
    pub(crate) lsm: u64,
    pub(crate) payload: Vec<u8>,
}

impl PersistedRuntimeStateEntry {
    pub(in crate::runtime) fn revision(&self) -> nervix_models::CheckpointRevision {
        nervix_models::CheckpointRevision::new(self.lineage, self.lsm)
    }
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
    #[error("the upload of this restored checkpoint is not in progress on this node")]
    RestoredUploadNotInProgress,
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
    #[error("failed to seal or restore a correlator's waiting records")]
    CorrelatorSnapshot,
    #[error("failed to seal or restore the rows a reorderer holds")]
    ReordererSnapshot,
    #[error("deduplicator snapshot has an invalid format header")]
    InvalidDeduplicatorSnapshotHeader,
    #[error("prepared ownership handoff state is unavailable")]
    MissingHandoffPreparation,
    #[error(
        "prepared checkpoint copies belong to a namespace their domain no longer selects; a \
         restore replaced the domain's state since they were prepared"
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

/// The database a state store keeps its state in.
#[cfg(not(test))]
type StoreDatabase = Database;
/// The database a state store keeps its state in, on a disk a test can cut the power of.
#[cfg(test)]
type StoreDatabase = power_failure::TestDatabase;

pub(in crate::runtime) struct RuntimeStateStore {
    db: StoreDatabase,
    latest: Keyspace,
    lsm_index: Keyspace,
    restore_staging: Keyspace,
    restore_publications: Keyspace,
    checkpoint_chunks: Keyspace,
    restore_staging_max_bytes: u64,
    /// What the unpublished restore namespaces held when they were last measured, kept while that
    /// stays exact. Read and changed only under the installation barrier.
    restore_staging_usage: maintenance::StagedUsageMeasurement,
    /// The checkpoint each domain's restore uploads into this store now.
    restored_uploads: restored_uploads::RestoredUploads,
    handoff_preparations: Keyspace,
    handoff_activations: Keyspace,
    forced_recovery_preparations: Keyspace,
    forced_recovery_completions: Keyspace,
    forced_recovery_acknowledgement_holds: Keyspace,
    /// Serializes checkpoint writes, replica installation and complete restore publication.
    replica_installs: Arc<nervix_primitives::sync::blocking::Mutex<()>>,
    /// The chunk sets a receive, a preparation or an offered copy holds beyond the headers that
    /// select them. Added to only under the installation barrier.
    copy_holds: Arc<copies::CopyHolds>,
    /// The bytes of replaced chunk sets a header switch removed since the last completed sweep.
    replaced_chunk_bytes: Arc<copies::ReplacedChunkBytes>,
    /// What this store announces to its restore staging maintenance.
    staging_signals: Arc<staging_signals::RestoreStagingSignals>,
    /// Makes applied writes durable, one synchronization for every writer waiting at once. The
    /// storage job that synchronizes holds its own handle.
    durability: Arc<DurabilityBarrier>,
    /// Runs the writes that must not occupy an async worker.
    executor: Executor,
    /// Reports the runtime state's genuine failures, which stop the node, as each storage call
    /// meets one.
    failures: StoreFailures,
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
    db: StoreDatabase,
    latest: Keyspace,
    lsm_index: Keyspace,
    restore_publications: Keyspace,
    checkpoint_chunks: Keyspace,
    namespace_view: fjall::Snapshot,
    replica_installs: Arc<nervix_primitives::sync::blocking::Mutex<()>>,
    copy_holds: Arc<copies::CopyHolds>,
    replaced_chunk_bytes: Arc<copies::ReplacedChunkBytes>,
    staging_signals: Arc<staging_signals::RestoreStagingSignals>,
    failures: StoreFailures,
}

/// The placement a prepared copy was written under, and the one it is published under.
type RuntimePlacementPair = (RuntimeStatePlacement, RuntimeStatePlacement);

/// What a placement's header selects: its revision, and the chunk set it selects when the
/// checkpoint is stored in pieces.
#[derive(Debug, Clone, Copy, Default)]
struct SelectedCheckpoint {
    revision: Option<CheckpointRevision>,
    chunks: Option<CheckpointMetadata>,
}

/// Where a placement takes a new checkpoint: its key in the domain's active namespace, and what
/// the header there selects now.
struct ReplaceableCheckpoint {
    key: Vec<u8>,
    selected: SelectedCheckpoint,
}

impl LatestSnapshotWriter {
    fn write_owned_snapshot(
        &self,
        placement: &RuntimeStatePlacement,
        snapshot: PersistedRuntimeStateEntry,
    ) -> error_stack::Result<bool, RuntimePersistenceError> {
        self.with_installation(|| self.replace_owned_snapshot(placement, snapshot))
    }

    /// Store `snapshot` as the checkpoint of `placement` unless the placement takes none, and
    /// return whether it was stored. Runs under the installation barrier.
    fn replace_owned_snapshot(
        &self,
        placement: &RuntimeStatePlacement,
        snapshot: PersistedRuntimeStateEntry,
    ) -> error_stack::Result<bool, RuntimePersistenceError> {
        let Some(replaced) = self.replaceable(placement, snapshot.revision())? else {
            return Ok(false);
        };
        self.select_payload(&replaced.key, replaced.selected, snapshot)?;
        Ok(true)
    }

    /// Where `placement` takes a checkpoint at `revision`, or `None` when it takes none: the
    /// stored one is newer, or a restore published another namespace for the domain after this
    /// writer pinned its own. A periodic write can finish after a backup's forced publication, so
    /// the greater revision stays even when their blocking calls complete in the opposite order.
    /// Runs under the installation barrier.
    fn replaceable(
        &self,
        placement: &RuntimeStatePlacement,
        revision: CheckpointRevision,
    ) -> error_stack::Result<Option<ReplaceableCheckpoint>, RuntimePersistenceError> {
        let namespace = self.active_namespace(&self.namespace_view, &placement.domain)?;
        let view = self.db.snapshot();
        if namespace != self.active_namespace(&view, &placement.domain)? {
            return Ok(None);
        }
        let key = namespace.key(placement)?;
        let selected = self.selected(&view, &key)?;
        if selected.revision.is_some_and(|stored| stored > revision) {
            return Ok(None);
        }
        Ok(Some(ReplaceableCheckpoint { key, selected }))
    }

    #[cfg(test)]
    fn write_latest_snapshot(
        &self,
        placement: &RuntimeStatePlacement,
        lsm: u64,
        payload: &[u8],
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        self.write_latest_snapshot_in_line(
            placement,
            CheckpointRevision::new(placement.checkpoint_lineage.current(), lsm),
            payload,
        )
        .map(|_| ())
    }

    fn write_latest_snapshot_in_line(
        &self,
        placement: &RuntimeStatePlacement,
        revision: CheckpointRevision,
        payload: &[u8],
    ) -> error_stack::Result<bool, RuntimePersistenceError> {
        self.with_installation(|| {
            let Some(replaced) = self.replaceable(placement, revision)? else {
                return Ok(false);
            };
            self.select_payload(
                &replaced.key,
                replaced.selected,
                PersistedRuntimeStateEntry {
                    lineage: revision.lineage,
                    lsm: revision.lsm,
                    payload: payload.to_vec(),
                },
            )?;
            Ok(true)
        })
    }

    /// Remove the checkpoint `placement` selects, with its revision index entry and its chunk set,
    /// so the placement holds no state. A placement that holds none is left as it is.
    fn remove_latest_snapshot(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        self.with_installation(|| {
            let view = self.db.snapshot();
            let namespace = self.active_namespace(&view, &placement.domain)?;
            let placement_key = namespace.key(placement)?;
            let current = self.selected(&view, &placement_key)?;
            let Some(revision) = current.revision else {
                return Ok(());
            };
            let mut batch = self.db.batch();
            batch.remove(&self.latest, placement_key.clone());
            batch.remove(
                &self.lsm_index,
                generation::revision_index_key(&placement_key, revision),
            );
            batch
                .commit()
                .stop_on_failure(&self.failures, LocalDatabaseOperation::Write)
                .change_context(RuntimePersistenceError::WriteValue)?;
            if let Some(chunks) = current.chunks {
                self.release_chunks(&placement_key, &chunks)?;
            }
            Ok(())
        })
    }

    /// What `view` selects for `placement_key`: the selected revision, and the chunk set it
    /// selects when it is stored in pieces. Neither reads an inline payload.
    fn selected(
        &self,
        view: &fjall::Snapshot,
        placement_key: &[u8],
    ) -> error_stack::Result<SelectedCheckpoint, RuntimePersistenceError> {
        let revision = generation::latest_indexed_revision(
            &self.failures,
            view,
            &self.latest,
            &self.lsm_index,
            placement_key,
        )?;
        let chunks = self.selected_chunks(view, placement_key)?;
        Ok(SelectedCheckpoint { revision, chunks })
    }

    /// The chunk set `view` selects for `placement_key`, or `None` when it selects no checkpoint or
    /// one that lies beside its header, which this never reads.
    fn selected_chunks(
        &self,
        view: &fjall::Snapshot,
        placement_key: &[u8],
    ) -> error_stack::Result<Option<CheckpointMetadata>, RuntimePersistenceError> {
        let stored_bytes = view
            .size_of(&self.latest, placement_key)
            .stop_on_failure(&self.failures, LocalDatabaseOperation::Read)
            .change_context(RuntimePersistenceError::ReadValue)?;
        let Some(stored_bytes) = stored_bytes else {
            return Ok(None);
        };
        let header_bytes = u64::try_from(StoredCheckpoint::SEGMENTED_BYTES)
            .verified("the fixed archived header size fits u64");
        if u64::from(stored_bytes) != header_bytes {
            return Ok(None);
        }
        let raw = view
            .get(&self.latest, placement_key)
            .stop_on_failure(&self.failures, LocalDatabaseOperation::Read)
            .change_context(RuntimePersistenceError::ReadValue)?
            .ok_or(RuntimePersistenceError::ReadValue)?;
        Ok(match StoredCheckpoint::decode(&raw)? {
            StoredCheckpoint::Segmented(metadata) => Some(metadata),
            StoredCheckpoint::Inline(_) => None,
        })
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
            let revision = entry.revision();
            return self.select_header(
                placement_key,
                current,
                revision,
                StoredCheckpoint::encode_owned(entry)?,
                None,
            );
        }
        let metadata = CheckpointMetadata::of(&entry);
        copies::write_chunks(
            &self.failures,
            &self.checkpoint_chunks,
            &chunk_prefix(placement_key, &metadata),
            &entry.payload,
            &mut || Ok(()),
        )?;
        self.select_header(
            placement_key,
            current,
            metadata.revision(),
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
        revision: CheckpointRevision,
        header: Vec<u8>,
        chunks: Option<CheckpointMetadata>,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        let mut batch = self.db.batch();
        batch.insert(&self.latest, placement_key.to_vec(), header);
        if let Some(previous) = current.revision
            && previous != revision
        {
            batch.remove(
                &self.lsm_index,
                generation::revision_index_key(placement_key, previous),
            );
        }
        batch.insert(
            &self.lsm_index,
            generation::revision_index_key(placement_key, revision),
            placement_key.to_vec(),
        );
        batch
            .commit()
            .stop_on_failure(&self.failures, LocalDatabaseOperation::Write)
            .change_context(RuntimePersistenceError::WriteValue)?;
        if let Some(replaced) = current.chunks
            && chunks.is_none_or(|next| replaced.lsm != next.lsm || replaced.digest != next.digest)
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
        let removed = generation::remove_bounded(
            &self.failures,
            &self.db,
            &self.checkpoint_chunks,
            &prefix,
            |_| Ok(true),
            &mut || Ok(()),
        )?;
        self.replaced_chunk_bytes.add(removed);
        if removed > 0 {
            self.staging_signals.chunks_replaced();
        }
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
        // Handing buffered writes to the operating system is part of writing them; any other mode
        // makes them durable.
        let operation = match mode {
            PersistMode::Buffer => LocalDatabaseOperation::Write,
            PersistMode::SyncData | PersistMode::SyncAll => LocalDatabaseOperation::Sync,
        };
        self.db
            .persist(mode)
            .stop_on_failure(&self.failures, operation)
            .map_err(|cause| Report::new(cause).change_context(RuntimePersistenceError::WriteValue))
    }

    /// Replace the stored snapshot of `placement` with `snapshot` unless the stored one is as new,
    /// and hand back the snapshot it installed.
    fn install_replica_if_newer(
        &self,
        placement: &RuntimeStatePlacement,
        snapshot: PersistedRuntimeStateEntry,
    ) -> error_stack::Result<Option<PersistedRuntimeStateEntry>, RuntimePersistenceError> {
        let installed = self.with_installation(|| {
            let namespace = self.active_namespace(&self.namespace_view, &placement.domain)?;
            if namespace != self.active_namespace(&self.db.snapshot(), &placement.domain)? {
                return Ok(false);
            }
            let key = namespace.key(placement)?;
            let current = self.selected(&self.db.snapshot(), &key)?;
            if current
                .revision
                .is_some_and(|revision| revision >= snapshot.revision())
            {
                return Ok(false);
            }
            self.select_payload(&key, current, snapshot.clone())?;
            Ok(true)
        })?;
        Ok(installed.then_some(snapshot))
    }
}

/// The copies one preparation selects for an entity unit, each under the placement it was prepared
/// for in `namespace` and the placement it is published under.
struct UnitCopies<'a> {
    entity: &'a DomainNodeRef,
    unit: Unit,
    namespace: StateNamespace,
    copies: &'a [(RuntimePlacementPair, CheckpointMetadata)],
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
    /// Whether this places what one branch keeps of the state `unit` places, or `unit` itself.
    pub(in crate::runtime) fn is_of_unit(&self, unit: &Self) -> bool {
        self.domain == unit.domain
            && self.state == unit.state
            && self.kind == unit.kind
            && self.identifier == unit.identifier
            && self.unit == unit.unit
    }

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
    /// state moves to the generation `generations` names for every branch, which a forced recovery
    /// begins anew for its unit; every other kind of state has a single lifetime and keeps its
    /// placement.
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
        Self {
            state: RuntimeState::WasmProcessor {
                schema,
                generation: generations.default_generation(),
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
            checkpoint_lineage: CheckpointLineage::new(0).into(),
        })
    }
}

/// The options a keyspace of this store is created with. The engine records them on creation
/// and reuses the recorded memtable size on every later open.
fn keyspace_options() -> KeyspaceCreateOptions {
    KeyspaceCreateOptions::default().max_memtable_size(nervix_models::KEYSPACE_MEMTABLE_BYTES)
}

impl RuntimeStateStore {
    /// The runtime state store the node database `db` holds, whose genuine failures `failures`
    /// reports.
    pub(in crate::runtime) fn from_database(
        db: Database,
        executor: Executor,
        restore_staging_max_bytes: u64,
        failures: LocalDatabaseFailures,
    ) -> error_stack::Result<Self, RuntimePersistenceError> {
        let failures = &StoreFailures::new(failures, LocalDatabaseStore::RuntimeState);
        let latest = db
            .keyspace("runtime_state_latest", keyspace_options)
            .stop_on_failure(failures, LocalDatabaseOperation::Open)
            .change_context(RuntimePersistenceError::OpenKeyspace)?;
        let lsm_index = db
            .keyspace("runtime_state_lsm", keyspace_options)
            .stop_on_failure(failures, LocalDatabaseOperation::Open)
            .change_context(RuntimePersistenceError::OpenKeyspace)?;
        let restore_staging = db
            .keyspace("runtime_state_restore_staging", keyspace_options)
            .stop_on_failure(failures, LocalDatabaseOperation::Open)
            .change_context(RuntimePersistenceError::OpenKeyspace)?;
        let restore_publications = db
            .keyspace("runtime_state_restore_publications", keyspace_options)
            .stop_on_failure(failures, LocalDatabaseOperation::Open)
            .change_context(RuntimePersistenceError::OpenKeyspace)?;
        let checkpoint_chunks = db
            .keyspace("runtime_state_checkpoint_chunks", keyspace_options)
            .stop_on_failure(failures, LocalDatabaseOperation::Open)
            .change_context(RuntimePersistenceError::OpenKeyspace)?;
        let format = db
            .keyspace("runtime_state_format", keyspace_options)
            .stop_on_failure(failures, LocalDatabaseOperation::Open)
            .change_context(RuntimePersistenceError::OpenKeyspace)?;
        match format
            .get(b"encoding")
            .stop_on_failure(failures, LocalDatabaseOperation::Read)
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
                        .stop_on_failure(failures, LocalDatabaseOperation::Read)
                        .change_context(RuntimePersistenceError::ReadValue)?
                    {
                        return Err(Report::new(RuntimePersistenceError::InvalidStorageFormat));
                    }
                }
                format
                    .insert(b"encoding", generation::STORAGE_FORMAT)
                    .stop_on_failure(failures, LocalDatabaseOperation::Write)
                    .change_context(RuntimePersistenceError::WriteValue)?;
                db.persist(PersistMode::SyncAll)
                    .stop_on_failure(failures, LocalDatabaseOperation::Sync)
                    .change_context(RuntimePersistenceError::Synchronize)?;
            }
        }
        let handoff_preparations = db
            .keyspace("runtime_state_handoff_preparations", keyspace_options)
            .stop_on_failure(failures, LocalDatabaseOperation::Open)
            .change_context(RuntimePersistenceError::OpenKeyspace)?;
        let handoff_activations = db
            .keyspace("runtime_state_handoff_activations", keyspace_options)
            .stop_on_failure(failures, LocalDatabaseOperation::Open)
            .change_context(RuntimePersistenceError::OpenKeyspace)?;
        let forced_recovery_preparations = db
            .keyspace(
                "runtime_state_forced_recovery_preparations",
                keyspace_options,
            )
            .stop_on_failure(failures, LocalDatabaseOperation::Open)
            .change_context(RuntimePersistenceError::OpenKeyspace)?;
        let forced_recovery_completions = db
            .keyspace(
                "runtime_state_forced_recovery_completions",
                keyspace_options,
            )
            .stop_on_failure(failures, LocalDatabaseOperation::Open)
            .change_context(RuntimePersistenceError::OpenKeyspace)?;
        let forced_recovery_acknowledgement_holds = db
            .keyspace(
                "runtime_state_forced_recovery_acknowledgement_holds",
                keyspace_options,
            )
            .stop_on_failure(failures, LocalDatabaseOperation::Open)
            .change_context(RuntimePersistenceError::OpenKeyspace)?;
        // A stored preparation holds the copies it references for as long as its record exists,
        // across restarts too.
        let staging_signals = Arc::new(staging_signals::RestoreStagingSignals::default());
        let copy_holds = copies::CopyHolds::new(staging_signals.clone());
        for item in handoff_preparations.iter() {
            let raw = item
                .value()
                .stop_on_failure(failures, LocalDatabaseOperation::Iterate)
                .change_context(RuntimePersistenceError::ReadValue)?;
            for address in Self::handoff_record_addresses(&raw)? {
                copy_holds.add(address);
            }
        }
        for item in forced_recovery_preparations.iter() {
            let raw = item
                .value()
                .stop_on_failure(failures, LocalDatabaseOperation::Iterate)
                .change_context(RuntimePersistenceError::ReadValue)?;
            for address in Self::forced_recovery_record_addresses(&raw)? {
                copy_holds.add(address);
            }
        }
        #[cfg(test)]
        let db = StoreDatabase::from(db);
        Ok(Self {
            db,
            latest,
            lsm_index,
            restore_staging,
            restore_publications,
            checkpoint_chunks,
            restore_staging_max_bytes,
            restore_staging_usage: maintenance::StagedUsageMeasurement::default(),
            restored_uploads: restored_uploads::RestoredUploads::default(),
            handoff_preparations,
            handoff_activations,
            forced_recovery_preparations,
            forced_recovery_completions,
            forced_recovery_acknowledgement_holds,
            replica_installs: Arc::new(nervix_primitives::sync::blocking::Mutex::new(())),
            copy_holds: Arc::new(copy_holds),
            replaced_chunk_bytes: Arc::new(copies::ReplacedChunkBytes::default()),
            staging_signals,
            durability: Arc::new(DurabilityBarrier::new()),
            executor,
            failures: failures.clone(),
        })
    }

    /// Commits `batch` to the node database. A failure is the runtime state's failed write, which
    /// stops the node.
    fn commit(
        &self,
        batch: fjall::OwnedWriteBatch,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        batch
            .commit()
            .stop_on_failure(&self.failures, LocalDatabaseOperation::Write)
            .change_context(RuntimePersistenceError::WriteValue)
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
            replaced_chunk_bytes: self.replaced_chunk_bytes.clone(),
            staging_signals: self.staging_signals.clone(),
            failures: self.failures.clone(),
        }
    }

    /// What this store announces to its restore staging maintenance.
    pub(in crate::runtime) fn staging_signals(&self) -> &staging_signals::RestoreStagingSignals {
        &self.staging_signals
    }

    /// The bytes of the chunk sets header switches replaced since they were last taken.
    pub(in crate::runtime) fn take_replaced_chunk_bytes(&self) -> u64 {
        self.replaced_chunk_bytes.take()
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
                .stop_on_failure(&self.failures, LocalDatabaseOperation::Read)
                .change_context(RuntimePersistenceError::ReadValue)?;
            self.handoff_preparations
                .insert(key.clone(), encoded)
                .stop_on_failure(&self.failures, LocalDatabaseOperation::Write)
                .change_context(RuntimePersistenceError::WriteValue)?;
            self.hold_record(addresses);
            if let Some(previous) = previous {
                self.release_record(&Self::handoff_record_addresses(&previous)?);
            }
            Ok(())
        })?;
        self.sync_now()?;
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
                    .stop_on_failure(&self.failures, LocalDatabaseOperation::Read)
                    .change_context(RuntimePersistenceError::ReadValue)?,
                if replacement_key == replaced_key {
                    None
                } else {
                    self.handoff_preparations
                        .get(&replacement_key)
                        .stop_on_failure(&self.failures, LocalDatabaseOperation::Read)
                        .change_context(RuntimePersistenceError::ReadValue)?
                },
            ];
            let mut batch = self.db.batch();
            batch.remove(&self.handoff_preparations, replaced_key.clone());
            batch.remove(&self.handoff_activations, replaced_key.clone());
            batch.insert(&self.handoff_preparations, replacement_key.clone(), encoded);
            self.commit(batch)?;
            self.hold_record(addresses);
            for previous in previous.into_iter().flatten() {
                self.release_record(&Self::handoff_record_addresses(&previous)?);
            }
            Ok(())
        })?;
        self.sync_now()?;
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
            .stop_on_failure(&self.failures, LocalDatabaseOperation::Read)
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
                .stop_on_failure(&self.failures, LocalDatabaseOperation::Read)
                .change_context(RuntimePersistenceError::ReadValue)?;
            let mut batch = self.db.batch();
            batch.remove(&self.forced_recovery_completions, key.clone());
            batch.insert(&self.forced_recovery_preparations, key.clone(), encoded);
            self.commit(batch)?;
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
        self.sync_now()
    }

    /// Save a participant's hold before telling the coordinator its preparation is ready. The
    /// record is separate from the destination's staged checkpoint selection.
    pub(in crate::runtime) fn persist_forced_recovery_acknowledgement_hold(
        &self,
        request: &nervix_interconnect::PrepareForcedOwnershipRecoveryRequest,
        source_lineage: CheckpointLineage,
        rejected: impl Fn() -> bool,
    ) -> Result<bool, Report<RuntimePersistenceError>> {
        let key = Self::forced_recovery_key(
            &request.domain,
            request.entity.kind,
            &request.entity.identifier,
            request.unit,
        );
        let encoded = Self::encode_forced_recovery_acknowledgement_hold(request, source_lineage)?;
        let written = self.latest_snapshot_writer().with_installation(|| {
            // Discard records its rejected round before taking this same installation barrier.
            // A cancelled prepare cannot rewrite the record after that discard deletes it.
            if rejected() {
                return Ok(false);
            }
            if let Some(raw) = self
                .forced_recovery_acknowledgement_holds
                .get(&key)
                .stop_on_failure(&self.failures, LocalDatabaseOperation::Read)
                .change_context(RuntimePersistenceError::ReadValue)?
            {
                let stored = Self::decode_forced_recovery_acknowledgement_hold(&raw)?;
                let previous = (
                    stored.request.round.leader_term,
                    stored.request.round.coordination.sequence(),
                );
                let incoming = (
                    request.round.leader_term,
                    request.round.coordination.sequence(),
                );
                if previous > incoming {
                    return Ok(false);
                }
            }
            self.forced_recovery_acknowledgement_holds
                .insert(key, encoded.as_slice())
                .stop_on_failure(&self.failures, LocalDatabaseOperation::Write)
                .change_context(RuntimePersistenceError::WriteValue)?;
            Ok(true)
        })?;
        if written {
            self.sync_now()?;
        }
        Ok(written)
    }

    /// Remove only the hold for this exact attempt. A later round on the same unit stays.
    pub(in crate::runtime) fn discard_forced_recovery_acknowledgement_hold(
        &self,
        request: &nervix_interconnect::PrepareForcedOwnershipRecoveryRequest,
    ) -> Result<(), Report<RuntimePersistenceError>> {
        let key = Self::forced_recovery_key(
            &request.domain,
            request.entity.kind,
            &request.entity.identifier,
            request.unit,
        );
        let removed = self.latest_snapshot_writer().with_installation(|| {
            let raw = self
                .forced_recovery_acknowledgement_holds
                .get(&key)
                .stop_on_failure(&self.failures, LocalDatabaseOperation::Read)
                .change_context(RuntimePersistenceError::ReadValue)?;
            let Some(raw) = raw else {
                return Ok(false);
            };
            let stored = Self::decode_forced_recovery_acknowledgement_hold(&raw)?;
            if stored.request != *request {
                return Ok(false);
            }
            self.forced_recovery_acknowledgement_holds
                .remove(key)
                .stop_on_failure(&self.failures, LocalDatabaseOperation::Write)
                .change_context(RuntimePersistenceError::WriteValue)?;
            Ok(true)
        })?;
        if removed {
            self.sync_now()?;
        }
        Ok(())
    }

    /// Rebuild confirmation holds before restarted replica tasks can acknowledge their copies.
    pub(in crate::runtime) fn forced_recovery_acknowledgement_holds(
        &self,
    ) -> Result<
        Vec<(
            nervix_interconnect::PrepareForcedOwnershipRecoveryRequest,
            CheckpointLineage,
        )>,
        Report<RuntimePersistenceError>,
    > {
        self.forced_recovery_acknowledgement_holds
            .iter()
            .map(|item| {
                let raw = item
                    .value()
                    .stop_on_failure(&self.failures, LocalDatabaseOperation::Iterate)
                    .change_context(RuntimePersistenceError::ReadValue)?;
                let stored = Self::decode_forced_recovery_acknowledgement_hold(&raw)?;
                Ok((stored.request, stored.source_lineage))
            })
            .collect()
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
            .stop_on_failure(&self.failures, LocalDatabaseOperation::Read)
            .change_context(RuntimePersistenceError::ReadValue)?;
        if let Some(raw) = raw {
            let mut aligned = rkyv::util::AlignedVec::<16>::with_capacity(raw.len());
            aligned.extend_from_slice(&raw);
            let prepared = rkyv::access::<
                preparation_records::ArchivedStoredForcedRecoveryPreparation,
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
                .stop_on_failure(&self.failures, LocalDatabaseOperation::Write)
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
    ) -> Result<
        Option<Vec<(RuntimeStatePlacement, CheckpointMetadata)>>,
        Report<RuntimePersistenceError>,
    > {
        let key = Self::forced_recovery_key(
            &transition.entity.domain,
            transition.entity.kind(),
            transition.entity.identifier(),
            transition.unit,
        );
        if let Some(raw) = self
            .forced_recovery_completions
            .get(&key)
            .stop_on_failure(&self.failures, LocalDatabaseOperation::Read)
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
            .stop_on_failure(&self.failures, LocalDatabaseOperation::Read)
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
        self.replace_entity_copies(UnitCopies {
            entity: transition.entity,
            unit: transition.unit,
            namespace,
            copies: &checkpoints,
        })?;
        let encoded = Self::encode_forced_recovery_completion(transition)?;
        let mut batch = self.db.batch();
        batch.remove(&self.forced_recovery_preparations, key.clone());
        batch.insert(&self.forced_recovery_completions, key, encoded);
        self.commit(batch)?;
        self.release_record(&addresses);
        self.sync_now()?;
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
            .stop_on_failure(&self.failures, LocalDatabaseOperation::Read)
            .change_context(RuntimePersistenceError::ReadValue)?;
        let mut batch = self.db.batch();
        batch.remove(&self.handoff_preparations, key.clone());
        batch.remove(&self.handoff_activations, key);
        self.commit(batch)?;
        if let Some(previous) = previous {
            self.release_record(&Self::handoff_record_addresses(&previous)?);
        }
        self.sync_now()?;
        Ok(())
    }

    pub(in crate::runtime) fn handoff_preparations(
        &self,
    ) -> Result<Vec<PersistedRuntimeStateHandoffPreparation>, Report<RuntimePersistenceError>> {
        let preparations = self
            .handoff_preparations
            .iter()
            .map(|item| {
                let value = item
                    .value()
                    .stop_on_failure(&self.failures, LocalDatabaseOperation::Iterate)
                    .change_context(RuntimePersistenceError::ReadValue)?;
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
        let Some(raw) = self
            .handoff_activations
            .get(key)
            .stop_on_failure(&self.failures, LocalDatabaseOperation::Read)
            .change_context(RuntimePersistenceError::ReadValue)?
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
            .stop_on_failure(&self.failures, LocalDatabaseOperation::Read)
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
        let unit_copies = UnitCopies {
            entity: transition.entity,
            unit: transition.unit,
            namespace: Self::prepared_namespace(checkpoints.iter().map(|(_, copy)| copy)),
            copies: &copies,
        };
        self.replace_unit_copies(unit_copies, |batch| {
            batch.remove(&self.handoff_preparations, preparation_key.clone());
            batch.insert(
                &self.handoff_activations,
                preparation_key.clone(),
                expected.clone(),
            );
        })?;
        self.release_record(&addresses);
        self.sync_now()?;
        Ok(())
    }

    /// Publish one sealed snapshot generation and make it durable before returning.
    ///
    /// The container and the manifest that names it are one stored value, so a reader either finds
    /// the whole generation or the one before it. Returning only after the durability barrier is
    /// what makes that true across a restart: a generation this call reported as published is on
    /// disk, and one it did not is not referenced by anything.
    #[cfg(test)]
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

    #[cfg(test)]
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

    /// Persist a snapshot under the owner history stamped when its contents were captured.
    /// A schedule change racing the storage write must not relabel the earlier owner's bytes.
    /// Returns whether it was written: the store keeps a checkpoint of a later revision instead.
    pub(in crate::runtime) fn persist_captured_snapshot(
        &self,
        placement: &RuntimeStatePlacement,
        snapshot: &PersistedRuntimeStateEntry,
    ) -> error_stack::Result<bool, RuntimePersistenceError> {
        let writer = self.latest_snapshot_writer();
        let written = writer.write_latest_snapshot_in_line(
            placement,
            snapshot.revision(),
            &snapshot.payload,
        )?;
        writer.persist(PersistMode::Buffer)?;
        Ok(written)
    }

    /// Publish a captured checkpoint durably without changing its owner history.
    pub(in crate::runtime) fn publish_captured_snapshot(
        &self,
        placement: &RuntimeStatePlacement,
        snapshot: &PersistedRuntimeStateEntry,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        let writer = self.latest_snapshot_writer();
        writer.write_latest_snapshot_in_line(placement, snapshot.revision(), &snapshot.payload)?;
        writer.persist(PersistMode::SyncAll)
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
        self.persist_owned_snapshot_in_turn(placement, snapshot, reservation, ())
            .await
    }

    /// [`Self::persist_owned_snapshot`] under `turn`, which ends with the write. A write that has
    /// begun goes on after its caller left, so what waits for the turn finds that write landed.
    pub(in crate::runtime) async fn persist_owned_snapshot_in_turn<T: Send + 'static>(
        &self,
        placement: &RuntimeStatePlacement,
        snapshot: PersistedRuntimeStateEntry,
        reservation: Reservation,
        turn: T,
    ) -> error_stack::Result<bool, RuntimePersistenceError> {
        let writer = self.latest_snapshot_writer();
        let placement = placement.clone();
        self.executor
            .run_blocking(reservation, move |_charge, cancellation| {
                let _turn = turn;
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

    /// Remove the guest state a WASM processor branch saved under `placement`, once the branch
    /// ended and its state with it, and return once the removal is on stable storage.
    pub(in crate::runtime) fn remove_wasm_guest_state(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        let writer = self.latest_snapshot_writer();
        writer.remove_latest_snapshot(placement)?;
        writer.persist(PersistMode::Buffer)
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
        unit_copies: UnitCopies<'_>,
    ) -> Result<(), Report<RuntimePersistenceError>> {
        let _installation = self.replica_installs.lock();
        self.replace_unit_copies(unit_copies, |_| {})
    }

    /// Select the copies of `unit_copies` as the only checkpoints of its entity unit, in place of
    /// everything the unit's placements selected before, in one batch with `finish`'s writes. Each
    /// copy, written under the placement it was prepared for, is selected under the placement it is
    /// published under; when the two differ, as a WASM branch's generation does at a forced
    /// recovery, its chunks are copied there first, one at a time. The chunk sets the replaced
    /// headers selected are removed unless something holds them. Runs under the installation
    /// barrier.
    fn replace_unit_copies(
        &self,
        unit_copies: UnitCopies<'_>,
        finish: impl FnOnce(&mut fjall::OwnedWriteBatch),
    ) -> Result<(), Report<RuntimePersistenceError>> {
        let UnitCopies {
            entity,
            unit,
            namespace,
            copies,
        } = unit_copies;
        let domain = &entity.domain;
        let kind = entity.kind();
        let identifier = entity.identifier();
        let writer = self.latest_snapshot_writer();
        let view = self.db.snapshot();
        let active = self.active_namespace(&view, domain)?;
        if active != namespace && !copies.is_empty() {
            return Err(Report::new(RuntimePersistenceError::StalePreparedCopies));
        }
        let domain_prefix = active.prefix(domain);
        let mut replaced = Vec::new();
        for item in view.prefix(&self.latest, domain_prefix) {
            let key = item
                .key()
                .stop_on_failure(&self.failures, LocalDatabaseOperation::Iterate)
                .change_context(RuntimePersistenceError::ReadValue)?
                .as_ref()
                .to_vec();
            let (_, stored) = physical_placement(&key)?;
            if stored.kind == kind && stored.identifier == *identifier && stored.unit == unit {
                let selected = writer.selected(&view, &key)?;
                replaced.push((key, selected));
            }
        }
        let mut selected = BTreeMap::new();
        for ((prepared, published), copy) in copies {
            let from = namespace.key(prepared)?;
            let to = active.key(published)?;
            if from != to {
                copies::copy_chunks(
                    &self.failures,
                    &view,
                    &self.checkpoint_chunks,
                    &from,
                    &to,
                    copy,
                )?;
            }
            selected.insert(to, *copy);
        }
        let mut batch = self.db.batch();
        for (key, previous) in &replaced {
            batch.remove(&self.latest, key.clone());
            if let Some(revision) = previous.revision {
                batch.remove(
                    &self.lsm_index,
                    generation::revision_index_key(key, revision),
                );
            }
        }
        for (key, copy) in &selected {
            batch.insert(
                &self.latest,
                key.clone(),
                StoredCheckpoint::Segmented(*copy).encode()?,
            );
            batch.insert(
                &self.lsm_index,
                generation::revision_index_key(key, copy.revision()),
                key.clone(),
            );
        }
        finish(&mut batch);
        self.commit(batch)?;
        // A header that already selected the very copy it is switched to keeps its chunks.
        for (key, previous) in replaced {
            let Some(chunks) = previous.chunks else {
                continue;
            };
            if selected.get(&key) != Some(&chunks) {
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
            .reserve_admission(nervix_execution::DataKind::Quiesce)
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

    /// The selected checkpoint's complete order, read from its one small index key.
    pub(in crate::runtime) fn latest_checkpoint_revision(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> error_stack::Result<Option<CheckpointRevision>, RuntimePersistenceError> {
        let view = self.db.snapshot();
        let namespace = self.active_namespace(&view, &placement.domain)?;
        generation::latest_indexed_revision(
            &self.failures,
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
        let namespace = self.active_namespace(&view, &placement.domain)?;
        let key = namespace.key(placement)?;
        let Some(raw) = view
            .get(&self.latest, &key)
            .stop_on_failure(&self.failures, LocalDatabaseOperation::Read)
            .change_context(RuntimePersistenceError::ReadValue)?
        else {
            return Ok(None);
        };
        let decoded = read_checkpoint(&self.failures, &view, &self.checkpoint_chunks, &key, &raw)?;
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
        let namespace = self.active_namespace(&view, &placement.domain)?;
        let key = namespace.key(placement)?;
        let revision = generation::latest_indexed_revision(
            &self.failures,
            &view,
            &self.latest,
            &self.lsm_index,
            &key,
        )?;
        let Some(revision) = revision else {
            return Ok(None);
        };
        let size = view
            .size_of(&self.latest, &key)
            .stop_on_failure(&self.failures, LocalDatabaseOperation::Read)
            .change_context(RuntimePersistenceError::ReadValue)?
            .ok_or(RuntimePersistenceError::InvalidStorageFormat)?;
        let encoded_limit = Self::bounded_snapshot_working_bytes(limit)? / 2;
        if u64::from(size) > encoded_limit {
            return Err(Report::new(RuntimePersistenceError::InferencerSnapshot));
        }
        let raw = view
            .get(&self.latest, &key)
            .stop_on_failure(&self.failures, LocalDatabaseOperation::Read)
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
                if entry.lsm.to_native() != revision.lsm
                    || entry.lineage.0.to_native() != revision.lineage.raft_index()
                {
                    return Err(Report::new(RuntimePersistenceError::InvalidStorageFormat));
                }
                crate::inferencer_state_snapshot::check_bound(
                    u64::try_from(entry.payload.len()).verified("a stored payload length fits u64"),
                    limit,
                )
                .change_context(RuntimePersistenceError::InferencerSnapshot)?;
                Ok(Some(PersistedRuntimeStateEntry {
                    lineage: revision.lineage,
                    lsm: entry.lsm.to_native(),
                    payload: entry.payload.as_slice().to_vec(),
                }))
            }
            generation::ArchivedStoredCheckpoint::Segmented(metadata) => {
                if metadata.lsm.to_native() != revision.lsm
                    || metadata.lineage.0.to_native() != revision.lineage.raft_index()
                {
                    return Err(Report::new(RuntimePersistenceError::InvalidStorageFormat));
                }
                crate::inferencer_state_snapshot::check_bound(metadata.length.to_native(), limit)
                    .change_context(RuntimePersistenceError::InferencerSnapshot)?;
                read_checkpoint(
                    &self.failures,
                    &view,
                    &self.checkpoint_chunks,
                    &key,
                    &aligned,
                )
                .map(Some)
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
        let namespace = self.active_namespace(&view, domain)?;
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
                .stop_on_failure(&self.failures, LocalDatabaseOperation::Iterate)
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
        let namespace = self.active_namespace(&self.db.snapshot(), domain)?;
        let identifier = identifier.into();
        let mut prefix = namespace.kind_prefix(domain, state);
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
                    .stop_on_failure(&self.failures, LocalDatabaseOperation::Iterate)
                    .change_context(RuntimePersistenceError::ReadValue)
            })
            .collect::<Result<Vec<_>, _>>()?;
        self.remove_checkpoints(latest_keys)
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
        let namespace = self.active_namespace(&self.db.snapshot(), domain)?;
        let domain_prefix = namespace.prefix(domain);
        let mut stale_latest_keys = Vec::new();
        for item in self.latest.prefix(domain_prefix) {
            let key = {
                let mapping_input = item
                    .key()
                    .stop_on_failure(&self.failures, LocalDatabaseOperation::Iterate)
                    .map(|key| key.as_ref().to_vec());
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
                Some(identity) => identity.names(stored.state),
                None => false,
            };
            if !is_current {
                stale_latest_keys.push(key);
            }
        }
        self.remove_checkpoints(stale_latest_keys)
    }

    /// Remove the checkpoints stored under `placement_keys` with the revision-index entries kept
    /// beside them, and announce the chunk sets their headers selected, which the restore staging
    /// maintenance then reclaims. Runs under the installation barrier.
    ///
    /// A header that does not decode is removed too, since no other step frees its placement again.
    /// It names no chunk set, so what it selected waits for the maintenance's next whole sweep.
    fn remove_checkpoints(
        &self,
        placement_keys: Vec<Vec<u8>>,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        if placement_keys.is_empty() {
            return Ok(());
        }
        let writer = self.latest_snapshot_writer();
        let view = self.db.snapshot();
        let mut batch = self.db.batch();
        let mut unselected = Vec::new();
        for placement_key in placement_keys {
            match writer.selected_chunks(&view, &placement_key) {
                Ok(Some(chunks)) => unselected.push(chunk_prefix(&placement_key, &chunks)),
                Ok(None) => {}
                Err(error)
                    if matches!(
                        error.current_context(),
                        RuntimePersistenceError::DecodeState
                    ) =>
                {
                    tracing::warn!(
                        error = %format_args!("{error:#}"),
                        "purging a stored checkpoint whose header does not decode"
                    );
                }
                Err(error) => return Err(error),
            }
            let mut index_prefix = placement_key.clone();
            index_prefix.push(0);
            for entry in view.prefix(&self.lsm_index, index_prefix) {
                let index_key = entry
                    .key()
                    .stop_on_failure(&self.failures, LocalDatabaseOperation::Iterate)
                    .change_context(RuntimePersistenceError::ReadValue)?;
                batch.remove(&self.lsm_index, index_key);
            }
            batch.remove(&self.latest, placement_key);
        }
        self.commit(batch)?;
        self.staging_signals.headers_purged(unselected);
        Ok(())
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
        let namespace = self.active_namespace(&view, domain)?;
        let prefix = namespace.prefix(domain);
        let checkpoints = Self::count_keys(&self.failures, &view, &self.latest, &prefix)?;
        let index_entries = Self::count_keys(&self.failures, &view, &self.lsm_index, &prefix)?;
        Ok(StoredRevisionIndex {
            checkpoints,
            index_entries,
        })
    }

    fn count_keys(
        failures: &StoreFailures,
        view: &fjall::Snapshot,
        keyspace: &Keyspace,
        prefix: &[u8],
    ) -> error_stack::Result<usize, RuntimePersistenceError> {
        let mut count = 0_usize;
        for item in view.prefix(keyspace, prefix) {
            item.key()
                .stop_on_failure(failures, LocalDatabaseOperation::Iterate)
                .change_context(RuntimePersistenceError::ReadValue)?;
            count = count
                .checked_add(1)
                .assured("a database holds fewer keys than a usize counts");
        }
        Ok(count)
    }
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
