//! The branch lifecycle of one branch-keyed entity, as one node holds and replicates it.
//!
//! Layer: data plane.
//! - **Owns.** The newest branch lifecycle checkpoint this node holds for one entity and the one it
//!   tells the entity's replicas of, the branches a checkpoint names, decoded once, this node's part
//!   in replicating the lifecycle, the catalog of the entity's branch checkpoints this node owns,
//!   and the owner's announcements a replica has not acted on yet.
//! - **Depends on.** Runtime-state snapshots, the branch lifecycle codec, typed branch keys, the
//!   branch checkpoint catalog, the primitive publication and synchronization boundary and
//!   checkpoint replication.
//! - **Must not know.** Branch tasks, schedules, how a checkpoint is persisted or fetched, or Plexus.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use ahash::HashMap;
use imbl::{GenericHashMap, shared_ptr::DefaultSharedPtr};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_checkpoint_replication::CheckpointReplication;
use nervix_interconnect::{BranchCheckpointCursor, RuntimeState};
use nervix_models::{BranchWasmStates, CheckpointRevision};
use nervix_primitives::{
    publication::{ArcSwap, ArcSwapOption},
    sync::{
        Arc, CancellationToken, StdArc,
        atomic::{AtomicBool, Ordering},
        blocking::{Mutex, MutexGuard, OnceLock},
    },
};
use nervix_recovery::Discarded as _;

use super::{
    BranchKey, CheckpointLineageHandle, PersistedRuntimeStateEntry, RuntimeStatePlacement,
    SharedStateAssignment,
    branch_checkpoint_catalog::BranchCheckpointCatalog,
    branch_lru_state::{BranchLruSnapshotError, decode_branch_lru_snapshot},
    state_replication::BranchOfferLedger,
};

/// The branch lifecycle of one branch-keyed entity as this node holds it.
///
/// On the entity's owner it holds the newest lifecycle the owner saved, the one the owner tells its
/// replicas of, which they synchronize, the owner's replication of it to them, and the catalog of
/// the branch checkpoints the owner's branch states publish. On a replica it holds the newest
/// lifecycle the replica installed, whose branches decide which branch checkpoints the replica
/// accepts, and the owner's announcements that wake the replica task keeping the entity current,
/// until that task takes them.
#[derive(Debug)]
pub(super) struct ReplicatedBranchLifecycle {
    assignment: SharedStateAssignment,
    /// Passive copies belong to this entity. The replica task publishes complete immutable
    /// values; pruning cannot acquire another entity's registry shard.
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
        )
    )]
    passive: ArcSwap<PassiveCheckpoints>,
    /// Replaced whole, so a reader keeps what it loaded without holding anything, and never sees
    /// the newest checkpoint of one moment beside the offered one of another.
    held: ArcSwapOption<HeldLifecycles>,
    replication: CheckpointReplication,
    catalog: BranchCheckpointCatalog,
    /// Changed under a short lock that belongs to this one entity and is never held across an
    /// await: an announcement adds to it, and the replica task takes everything at once.
    announcements: Mutex<AnnouncedCheckpoints>,
    /// Ends the task that offers the entity's changes to its replicas when this node lets go of the
    /// lifecycle.
    offers_end: CancellationToken,
    /// Per-replica state ensuring at most one changed-branch offer or return wait runs per replica
    /// of this entity at a time. Held as a separate `Arc` so sender tasks never retain a cycle back
    /// to this lifecycle across an await.
    branch_offers: Arc<BranchOfferLedger>,
    /// Whether that task started, which happens once: with the first branch of the entity that
    /// publishes state on this node, or with the first lifecycle that a save beside the unit's loop
    /// stored for the replicas.
    offers_started: AtomicBool,
    /// Whether a branch of the entity published state on this node, so that the entity's replicas
    /// keep copies of its branches.
    publishes_branch_states: AtomicBool,
}

impl Drop for ReplicatedBranchLifecycle {
    fn drop(&mut self) {
        self.offers_end.cancel();
    }
}

/// The revision of every branch checkpoint this replica installed in its store and has not yet
/// taken over. The checkpoints themselves stay in the store; nothing holds them in memory.
type PassiveCheckpoints =
    GenericHashMap<RuntimeStatePlacement, CheckpointRevision, ahash::RandomState, DefaultSharedPtr>;

impl Default for ReplicatedBranchLifecycle {
    fn default() -> Self {
        Self::assigned(
            Arc::new(ArcSwapOption::empty()),
            usize::try_from(nervix_models::DataPlaneSettings::default().retained_removals())
                .assured("the declared collection bound fits usize"),
        )
    }
}

impl ReplicatedBranchLifecycle {
    pub(super) fn assigned(assignment: SharedStateAssignment, retained_removals: usize) -> Self {
        Self {
            assignment,
            passive: ArcSwap::from_pointee(PassiveCheckpoints::default()),
            held: ArcSwapOption::empty(),
            replication: CheckpointReplication::new(),
            catalog: BranchCheckpointCatalog::new(retained_removals),
            announcements: Mutex::default(),
            offers_end: CancellationToken::new(),
            branch_offers: Arc::new(BranchOfferLedger::default()),
            offers_started: AtomicBool::new(false),
            publishes_branch_states: AtomicBool::new(false),
        }
    }

    /// Carry the lifecycles already held and every idle branch into a newer committed history.
    /// Their bytes and local numbers remain the same; the owner history changes their order.
    pub(super) fn advance_lineage(&self, lineage: nervix_models::CheckpointLineage) {
        self.held.rcu(|current| {
            let Some(current) = current else {
                return None;
            };
            Some(StdArc::new(current.in_lineage(lineage)))
        });
        self.catalog.advance_lineage(lineage);
    }

    /// Whether the caller is the first to start the task offering the entity's changes.
    pub(super) fn claim_changed_branch_offers(&self) -> bool {
        !self.offers_started.swap(true, Ordering::AcqRel)
    }

    /// Notes that a branch of the entity publishes state on this node.
    pub(super) fn note_published_branch_state(&self) {
        self.publishes_branch_states.store(true, Ordering::Release);
    }

    /// Whether a branch of the entity published state on this node. The branches of a junction, for
    /// one, never do, and its replicas keep nothing of it but its lifecycle.
    pub(super) fn publishes_branch_states(&self) -> bool {
        self.publishes_branch_states.load(Ordering::Acquire)
    }

    /// What this node tells the entity's replicas now, as the entity's owner: the lifecycle to go by
    /// and how far the changes among the entity's branches have come.
    pub(super) fn changed_branches(&self) -> ChangedBranches {
        ChangedBranches {
            lifecycle: self.offered().map(|offered| offered.revision()),
            catalog: self.catalog.cursor(),
        }
    }

    /// What ends the task offering the entity's changes: this node letting go of the lifecycle.
    pub(super) fn offers_ended(&self) -> CancellationToken {
        self.offers_end.clone()
    }

    /// The per-replica ledger coordinating changed-branch offers for this entity.
    pub(super) fn branch_offers(&self) -> &Arc<BranchOfferLedger> {
        &self.branch_offers
    }

    pub(super) fn placement_is_current(&self, placement: &RuntimeStatePlacement) -> bool {
        let assignment = self.assignment.load();
        let Some(assignment) = assignment.as_deref() else {
            return false;
        };
        assignment.names(placement)
    }

    pub(super) fn replicates_from(
        &self,
        placement: &RuntimeStatePlacement,
        local: &nervix_models::ClusterNodeName,
        owner: &nervix_models::ClusterNodeName,
    ) -> bool {
        let assignment = self.assignment.load();
        let Some(assignment) = assignment.as_deref() else {
            return false;
        };
        assignment.names(placement) && assignment.replicates_from(local, owner)
    }

    /// The revision of the copy of `placement` this replica installed and holds passively.
    pub(super) fn passive_checkpoint(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> Option<CheckpointRevision> {
        self.passive.load().get(placement).copied()
    }

    /// The newest revision this replica holds of `placement`, which places the entity's branch
    /// lifecycle or the state of one of its branches. Nothing for a branch that the lifecycle no
    /// longer names, or whose copy this replica has found only in its store.
    pub(super) fn held_revision(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> Option<CheckpointRevision> {
        if matches!(placement.state, RuntimeState::BranchLru { .. }) {
            return self.latest().map(|held| held.revision());
        }
        self.passive_checkpoint(placement)
    }

    /// Record that this replica's store holds revision `lsm` of `placement`, only when the
    /// revision advances.
    pub(super) fn hold_passive_checkpoint(
        &self,
        placement: &RuntimeStatePlacement,
        revision: CheckpointRevision,
    ) {
        self.passive.rcu(|current| {
            if let Some(held) = current.get(placement)
                && *held >= revision
            {
                return current.clone();
            }
            #[cfg_attr(nervix_lint, expect(nervix::branch_inversion, reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"))]
            let mut next = current.as_ref().clone();
            next.insert(placement.clone(), revision);
            StdArc::new(next)
        });
    }

    /// Stop holding the copies of every branch `branches` does not name, and of every generation
    /// of WASM guest state older than the one `branches` lists for its branch, and return the
    /// placements of those copies.
    pub(super) fn prune_passive_checkpoints(
        &self,
        branches: &NamedBranches,
    ) -> Vec<RuntimeStatePlacement> {
        let named = |placement: &RuntimeStatePlacement| {
            placement.branch_key.is_none() || branches.holds(placement)
        };
        let previous = self.passive.rcu(|current| {
            #[cfg_attr(nervix_lint, expect(nervix::branch_inversion, reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"))]
            let mut next = current.as_ref().clone();
            next.retain(|placement, _| named(placement));
            next
        });
        previous
            .keys()
            .filter(|placement| !named(placement))
            .cloned()
            .collect()
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "assignment replacement discards superseded passive state"
        )
    )]
    pub(super) fn purge_stale_passive_checkpoints(&self) {
        let assignment = self.assignment.load();
        self.passive.rcu(|current| {
            #[cfg_attr(nervix_lint, expect(nervix::branch_inversion, reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"))]
            let mut next = current.as_ref().clone();
            next.retain(|placement, _| {
                assignment
                    .as_deref()
                    .is_some_and(|assignment| assignment.names(placement))
            });
            next
        });
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "ownership activation consumes the entity's passive checkpoint once"
        )
    )]
    pub(super) fn take_passive_checkpoint(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> Option<CheckpointRevision> {
        let previous = self.passive.rcu(|current| {
            #[cfg_attr(nervix_lint, expect(nervix::branch_inversion, reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"))]
            let mut next = current.as_ref().clone();
            next.remove(placement);
            next
        });
        previous.get(placement).copied()
    }
}

/// The owner's announcements a replica task has not taken yet, the newest one of each checkpoint.
#[derive(Debug, Default)]
pub(super) struct AnnouncedCheckpoints {
    /// The newest branch lifecycle revision the owner announced.
    pub(super) lifecycle: Option<CheckpointRevision>,
    /// The newest checkpoint the owner announced for each branch. Unparametrized work is the absent
    /// key.
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
        )
    )]
    pub(super) branches: HashMap<Option<BranchKey>, AnnouncedCheckpoint>,
    /// The newest offer of what changed among the entity's branches, when the owner made one.
    pub(super) changed: Option<ChangedBranches>,
    /// Whether a sync wants the newest of everything the owner holds of the entity. An offer names
    /// what the owner held when it made it, so it does not say what such a round has to ask for.
    pub(super) newest_wanted: bool,
}

/// An owner's offer of what changed among the branches of an entity: the revision of the lifecycle
/// it tells the entity's replicas of and how far its catalog of the entity's branch checkpoints
/// reached.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ChangedBranches {
    /// The revision of the lifecycle the owner told its replicas of, or nothing before it told them
    /// of one.
    pub(super) lifecycle: Option<CheckpointRevision>,
    pub(super) catalog: BranchCheckpointCursor,
}

/// One branch checkpoint an owner announced.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct AnnouncedCheckpoint {
    /// The state the checkpoint belongs to, which names the lifetime of guest state for a WASM
    /// processor branch.
    pub(super) state: RuntimeState,
    pub(super) revision: CheckpointRevision,
}

/// One branch lifecycle checkpoint, with the branches it names.
#[derive(Debug)]
pub(super) struct BranchLifecycleCheckpoint {
    snapshot: PersistedRuntimeStateEntry,
    /// Decoded from the snapshot the first time a reader needs it, and never again.
    #[cfg_attr(
        nervix_lint,
        nervix::state(
            installed,
            reason = "branch topology is installed once before admission"
        )
    )]
    branches: OnceLock<NamedBranches>,
}

/// The branches one lifecycle checkpoint names, with what each records about its WASM guest
/// state.
#[derive(Debug, Default)]
pub(super) struct NamedBranches {
    /// Whether the entity held unparametrized work, which has no branch key.
    unparametrized: bool,
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
        )
    )]
    concrete: HashMap<BranchKey, BranchWasmStates>,
}

impl RuntimeStatePlacement {
    /// The placement of the branch lifecycle that names this placement's branch, when this
    /// places the state one branch of a replicated branch-keyed entity keeps. The lifecycle is laid
    /// out by the same schemas as the branch state, and is kept once for the whole entity.
    pub(super) fn branch_lifecycle(&self) -> Option<Self> {
        let schema = match self.state {
            RuntimeState::Inferencer { schema, .. }
            | RuntimeState::Correlator { schema }
            | RuntimeState::Deduplicator { schema }
            | RuntimeState::Reorderer { schema }
            | RuntimeState::WindowProcessor { schema }
            | RuntimeState::WasmProcessor { schema, .. } => schema,
            RuntimeState::BranchAggregated
            | RuntimeState::KafkaOffset
            | RuntimeState::MaterializedRelay { .. }
            | RuntimeState::BranchLru { .. } => return None,
        };
        Some(Self {
            domain: self.domain.clone(),
            state: RuntimeState::BranchLru { schema },
            kind: self.kind,
            identifier: self.identifier.clone(),
            unit: self.unit,
            branch_key: None,
            checkpoint_lineage: self.checkpoint_lineage.clone(),
        })
    }
}

/// What keeps a lifecycle this node already holds in its place when another one arrives.
#[derive(Debug, Clone, Copy)]
enum HeldPrecedence {
    /// It belongs to a later owner history than the one that arrived.
    LaterHistory,
    /// It has a newer revision than the one that arrived.
    NewerRevision,
    /// It has the same revision as the one that arrived, or a newer one.
    SameOrNewerRevision,
}

impl HeldPrecedence {
    /// Whether the lifecycle held at revision `held` stays, and not the one that arrived at
    /// `arrived`.
    fn keeps(self, held: CheckpointRevision, arrived: CheckpointRevision) -> bool {
        match self {
            Self::LaterHistory => held.lineage > arrived.lineage,
            Self::NewerRevision => held > arrived,
            Self::SameOrNewerRevision => held >= arrived,
        }
    }

    /// The one that is held from now on, of `held` and `arrived`.
    fn choose(
        self,
        held: Option<&StdArc<BranchLifecycleCheckpoint>>,
        arrived: &StdArc<BranchLifecycleCheckpoint>,
    ) -> StdArc<BranchLifecycleCheckpoint> {
        match held {
            Some(held) if self.keeps(held.revision(), arrived.revision()) => StdArc::clone(held),
            Some(_) | None => StdArc::clone(arrived),
        }
    }
}

/// Who goes on from a lifecycle that this node's own run of a unit saved beside its loop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LifecycleReach {
    /// This node alone. The unit's replicas stay with the one they were told of before, until the
    /// unit saves one for them.
    Node,
    /// The unit's replicas too. They take a branch's state only once the lifecycle they were told
    /// of names the branch.
    Replicas,
}

/// The lifecycles this node holds for one entity.
///
/// Both are the same one, unless the node's own run of a unit has just saved a lifecycle only
/// because an older record waited until the unit had forgotten its key. The store needs that
/// lifecycle at once, since a crash brings the forgotten key back until it has it. The replicas do
/// not: the unit that took the key over asked before its own replicas had the key, so if its node
/// is lost, this unit's replicas are the only ones left with it. They are told of the lifecycle once
/// the claim of the key has settled, or with the unit's next regular save, and this node keeps the
/// one before for them until then.
#[derive(Debug)]
pub(super) struct HeldLifecycles {
    /// The newest one, which a unit started again in this process goes on from.
    pub(super) newest: StdArc<BranchLifecycleCheckpoint>,
    /// The one the replicas are told of, or nothing while this node has told them of none.
    pub(super) offered: Option<StdArc<BranchLifecycleCheckpoint>>,
}

impl HeldLifecycles {
    /// What is held once `arrived` has taken the place of the newest one in `held`, and of the
    /// offered one too when it reaches the replicas. Either stays where it takes `precedence`.
    fn after(
        held: Option<&Self>,
        arrived: &StdArc<BranchLifecycleCheckpoint>,
        precedence: HeldPrecedence,
        reach: LifecycleReach,
    ) -> Self {
        let mut newest = None;
        let mut offered = None;
        if let Some(held) = held {
            newest = Some(&held.newest);
            offered = held.offered.as_ref();
        }
        Self {
            newest: precedence.choose(newest, arrived),
            offered: match reach {
                LifecycleReach::Node => offered.cloned(),
                LifecycleReach::Replicas => Some(precedence.choose(offered, arrived)),
            },
        }
    }

    /// The same lifecycles in the owner history `lineage`. Two that are one stay one.
    fn in_lineage(&self, lineage: nervix_models::CheckpointLineage) -> Self {
        let newest = BranchLifecycleCheckpoint::in_lineage(&self.newest, lineage);
        let offered = match &self.offered {
            Some(offered) if StdArc::ptr_eq(offered, &self.newest) => Some(StdArc::clone(&newest)),
            Some(offered) => Some(BranchLifecycleCheckpoint::in_lineage(offered, lineage)),
            None => None,
        };
        Self { newest, offered }
    }
}

impl ReplicatedBranchLifecycle {
    /// The lifecycles this node holds, as they are together at this moment, or nothing before it
    /// holds one.
    pub(super) fn held(&self) -> Option<StdArc<HeldLifecycles>> {
        self.held.load_full()
    }

    /// The newest lifecycle checkpoint this node holds, or nothing before it holds one.
    pub(super) fn latest(&self) -> Option<StdArc<BranchLifecycleCheckpoint>> {
        let held = self.held.load();
        let held = held.as_deref()?;
        Some(StdArc::clone(&held.newest))
    }

    /// The lifecycle checkpoint this node tells the entity's replicas of, or nothing while it has
    /// told them of none.
    pub(super) fn offered(&self) -> Option<StdArc<BranchLifecycleCheckpoint>> {
        let held = self.held.load();
        let held = held.as_deref()?;
        held.offered.clone()
    }

    /// Replace the lifecycles this node holds with `snapshot`, as an ownership transfer activates
    /// one.
    pub(super) fn publish(&self, snapshot: PersistedRuntimeStateEntry) {
        let checkpoint = StdArc::new(BranchLifecycleCheckpoint::new(snapshot));
        self.held.store(Some(StdArc::new(HeldLifecycles {
            newest: StdArc::clone(&checkpoint),
            offered: Some(checkpoint),
        })));
    }

    /// Hold `checkpoint` unless this node already holds the same revision or a newer one, as a
    /// replica installs what its owner sent or reads what its own storage kept, and return the
    /// checkpoint held afterwards.
    pub(super) fn install(
        &self,
        checkpoint: StdArc<BranchLifecycleCheckpoint>,
    ) -> StdArc<BranchLifecycleCheckpoint> {
        let precedence = HeldPrecedence::SameOrNewerRevision;
        let previous = self.held.rcu(|current| {
            Some(StdArc::new(HeldLifecycles::after(
                current.as_deref(),
                &checkpoint,
                precedence,
                LifecycleReach::Replicas,
            )))
        });
        match previous {
            Some(previous) => precedence.choose(Some(&previous.newest), &checkpoint),
            None => checkpoint,
        }
    }

    /// Hold `checkpoint`, which this node's own run of the unit saved, in the history `lineage`
    /// names for that run, and tell the replicas of it from now on. Returns whether it is held.
    ///
    /// Only the lifecycle of a later owner stays held instead. This node keeps the copy for that
    /// owner then, and confirms to it what it holds. Within its own history the run alone says what
    /// is held, whatever the numbers: one that begins again can number its lifecycles below those
    /// an abandoned attempt left here.
    pub(super) fn publish_own(
        &self,
        checkpoint: &StdArc<BranchLifecycleCheckpoint>,
        lineage: &CheckpointLineageHandle,
    ) -> bool {
        self.hold_own(
            checkpoint,
            lineage,
            HeldPrecedence::LaterHistory,
            LifecycleReach::Replicas,
        )
    }

    /// Hold `checkpoint`, which one of an entry point's routes saved, as [`Self::publish_own`] does,
    /// unless another route saved a newer one. The routes keep one lifecycle between them and
    /// number their saves apart, so a save can come after a newer one. Returns whether a lifecycle
    /// of this run is held, and not a later owner's.
    pub(super) fn publish_newest_own(
        &self,
        checkpoint: &StdArc<BranchLifecycleCheckpoint>,
        lineage: &CheckpointLineageHandle,
    ) -> bool {
        self.hold_own(
            checkpoint,
            lineage,
            HeldPrecedence::NewerRevision,
            LifecycleReach::Replicas,
        )
    }

    /// Hold `checkpoint`, a lifecycle this node's own unit formed beside its loop, as far as `reach`
    /// says, unless this node already holds the same revision or a newer one.
    pub(super) fn install_own(
        &self,
        checkpoint: &StdArc<BranchLifecycleCheckpoint>,
        lineage: &CheckpointLineageHandle,
        reach: LifecycleReach,
    ) {
        self.hold_own(
            checkpoint,
            lineage,
            HeldPrecedence::SameOrNewerRevision,
            reach,
        );
    }

    /// Put `checkpoint`, which this node's own run of the unit formed, in the place of what is held,
    /// as far as `reach` says, unless that takes `precedence` over it. Returns whether the newest
    /// one held afterwards is the run's own, and not of a later history.
    ///
    /// The run's owner history can have gone on since `checkpoint` was formed, and the lifecycles
    /// held here went on with it ([`Self::advance_lineage`]). So `checkpoint` is held in the
    /// history that `lineage` names by now, and never loses to its own predecessor. A history that
    /// begins while nothing is held yet has nothing here to carry along, so the history is read
    /// once more after `checkpoint` is held.
    fn hold_own(
        &self,
        checkpoint: &StdArc<BranchLifecycleCheckpoint>,
        lineage: &CheckpointLineageHandle,
        precedence: HeldPrecedence,
        reach: LifecycleReach,
    ) -> bool {
        loop {
            let history = lineage.current();
            let own = BranchLifecycleCheckpoint::in_lineage(checkpoint, history);
            let previous = self.held.rcu(|current| {
                Some(StdArc::new(HeldLifecycles::after(
                    current.as_deref(),
                    &own,
                    precedence,
                    reach,
                )))
            });
            if lineage.current() != history {
                continue;
            }
            return match previous {
                Some(held) if precedence.keeps(held.newest.revision(), own.revision()) => {
                    held.newest.revision().lineage <= history
                }
                Some(_) | None => true,
            };
        }
    }

    /// Whether the newest lifecycle checkpoint this node holds holds the state `placement` names:
    /// its branch, in no older generation of WASM guest state than the one it lists for the
    /// branch. A node that holds no lifecycle yet holds no branch's state.
    pub(super) fn holds(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> error_stack::Result<bool, BranchLruSnapshotError> {
        let Some(held) = self.latest() else {
            return Ok(false);
        };
        Ok(held.branches()?.holds(placement))
    }

    pub(super) fn replication(&self) -> &CheckpointReplication {
        &self.replication
    }

    /// The catalog of the branch checkpoints this node's branch states of the entity publish.
    pub(super) fn catalog(&self) -> &BranchCheckpointCatalog {
        &self.catalog
    }

    /// Record the owner's announcement of lifecycle revision `lsm`, and wake the replica task.
    pub(super) fn announce_lifecycle(&self, revision: CheckpointRevision) {
        {
            let mut announced = self.announcements();
            let newest = match announced.lifecycle {
                Some(earlier) => earlier.max(revision),
                None => revision,
            };
            announced.lifecycle = Some(newest);
        }
        self.replication.announced();
    }

    /// Record the owner's announcement of `checkpoint` of `branch`, and wake the replica task. An
    /// older announcement of the branch never replaces a newer one.
    pub(super) fn announce_branch(
        &self,
        branch: Option<BranchKey>,
        checkpoint: AnnouncedCheckpoint,
    ) {
        {
            let mut announced = self.announcements();
            let newer = match announced.branches.get(&branch) {
                Some(earlier) => earlier.revision < checkpoint.revision,
                None => true,
            };
            if newer {
                announced.branches.insert(branch, checkpoint);
            }
        }
        self.replication.announced();
    }

    /// Record the owner's offer of what changed among the entity's branches, and wake the replica
    /// task. Of two offers of one catalog, the one that reached further is kept.
    pub(super) fn announce_branches_changed(
        &self,
        lifecycle: Option<CheckpointRevision>,
        catalog: BranchCheckpointCursor,
    ) {
        {
            let mut announced = self.announcements();
            let offered = ChangedBranches { lifecycle, catalog };
            let newer = match announced.changed {
                Some(earlier) => {
                    earlier.catalog.epoch != catalog.epoch
                        || earlier.catalog.sequence < catalog.sequence
                        || earlier.lifecycle < lifecycle
                }
                None => true,
            };
            if newer {
                announced.changed = Some(offered);
            }
        }
        self.replication.announced();
    }

    /// Have the replica task ask the owner for the newest of everything it holds of the entity, and
    /// wake it. A sync wants that once the owner saved: an offer the owner made before may arrive
    /// after the sync did, and names nothing of what was saved.
    pub(super) fn ask_for_newest(&self) {
        self.announcements().newest_wanted = true;
        self.replication.announced();
    }

    /// Take every announcement the replica task has not taken yet.
    pub(super) fn take_announcements(&self) -> AnnouncedCheckpoints {
        std::mem::take(&mut *self.announcements())
    }

    /// The announcements not taken yet, locked for one short change that never crosses an await.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the entity's lifecycle handle keeps the owner's pending announcements for \
                      the one replica task that takes them",
            key = "one entity's branch lifecycle handle",
            bound = "one synchronous insertion or take; the guard never crosses an await"
        )
    )]
    fn announcements(&self) -> MutexGuard<'_, AnnouncedCheckpoints> {
        self.announcements.lock()
    }
}

impl BranchLifecycleCheckpoint {
    pub(super) fn new(snapshot: PersistedRuntimeStateEntry) -> Self {
        Self {
            snapshot,
            branches: OnceLock::new(),
        }
    }

    /// `checkpoint` in the owner history `lineage`, which changes its order, and neither its bytes
    /// nor its local number.
    pub(super) fn in_lineage(
        checkpoint: &StdArc<Self>,
        lineage: nervix_models::CheckpointLineage,
    ) -> StdArc<Self> {
        if checkpoint.revision().lineage == lineage {
            return StdArc::clone(checkpoint);
        }
        let mut snapshot = checkpoint.snapshot().clone();
        snapshot.lineage = lineage;
        StdArc::new(Self::new(snapshot))
    }

    pub(super) fn lsm(&self) -> u64 {
        self.snapshot.lsm
    }

    pub(super) fn revision(&self) -> CheckpointRevision {
        self.snapshot.revision()
    }

    pub(super) fn snapshot(&self) -> &PersistedRuntimeStateEntry {
        &self.snapshot
    }

    /// The branches this checkpoint names, decoded the first time they are read.
    pub(super) fn branches(&self) -> error_stack::Result<&NamedBranches, BranchLruSnapshotError> {
        if let Some(branches) = self.branches.get() {
            return Ok(branches);
        }
        let entries = decode_branch_lru_snapshot(&self.snapshot.payload)?;
        let mut named = NamedBranches::default();
        for entry in entries {
            match entry.key {
                Some(key) => {
                    named.concrete.insert(key, entry.wasm);
                }
                None => named.unparametrized = true,
            }
        }
        self.branches.set(named).discarded(
            "a reader that decoded the same checkpoint concurrently kept the same branches first",
        );
        let branches = self
            .branches
            .get()
            .verified("this reader or a concurrent one set the branches just above");
        Ok(branches)
    }
}

impl NamedBranches {
    /// Whether the checkpoint names the branch `key` identifies. An absent key names unparametrized
    /// work.
    pub(super) fn names(&self, key: Option<&BranchKey>) -> bool {
        match key {
            Some(key) => self.concrete.contains_key(key),
            None => self.unparametrized,
        }
    }

    /// Whether the checkpoint names the branch `placement` keeps state for, and, for WASM guest
    /// state, lists no later generation for that branch than the one `placement` holds. A
    /// generation older than the listed one was replaced by a reset of the branch.
    pub(super) fn holds(&self, placement: &RuntimeStatePlacement) -> bool {
        let Some(key) = placement.branch_key.as_ref() else {
            return self.unparametrized;
        };
        let Some(record) = self.concrete.get(key) else {
            return false;
        };
        let RuntimeState::WasmProcessor { generation, .. } = placement.state else {
            return true;
        };
        record
            .generation_of(&placement.identifier)
            .is_none_or(|listed| generation >= listed)
    }

    /// The branches a lifecycle names, for a test that plans against a lifecycle it made up.
    #[cfg(test)]
    pub(super) fn from_keys(keys: impl IntoIterator<Item = Option<BranchKey>>) -> Self {
        let mut named = Self::default();
        for key in keys {
            match key {
                Some(key) => {
                    named.concrete.insert(key, BranchWasmStates::none());
                }
                None => named.unparametrized = true,
            }
        }
        named
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[path = "branch_lifecycle_state_shuttle_tests.rs"]
mod shuttle_tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use nervix_branches::BranchSnapshotEntry;
    use nervix_models::{
        DomainName, ModelKind, ModelName, SchemaFingerprint, Timestamp, Unit, WasmProcessorName,
        WasmStateGeneration,
    };

    use super::*;
    use crate::runtime::branch_lru_state::encode_branch_lru_snapshot;

    fn generation(value: u64) -> WasmStateGeneration {
        WasmStateGeneration::try_from(value).assured("a positive test generation")
    }

    fn processor() -> ModelName {
        ModelName::from(&WasmProcessorName::parse("guest").assured("a valid processor name"))
    }

    fn placement(key: Option<BranchKey>, generation: WasmStateGeneration) -> RuntimeStatePlacement {
        RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: DomainName::parse("default").assured("a valid domain name"),
            state: RuntimeState::WasmProcessor {
                schema: SchemaFingerprint::from_digest([1; 32]),
                generation,
            },
            kind: ModelKind::WasmProcessor,
            identifier: processor(),
            unit: Unit::SINGLE,
            branch_key: key,
        }
    }

    /// A replica holds a branch's guest state only in a generation no older than the one its
    /// lifecycle lists for the branch: a reset of that one branch replaced every older one. A
    /// branch the lifecycle lists no generation for, or does not name, is judged by its name.
    #[test]
    fn a_lifecycle_holds_no_generation_older_than_the_one_it_lists_for_a_branch() {
        let reset = super::super::string_branch_key("tenant", "reset");
        let plain = super::super::string_branch_key("tenant", "plain");
        let evicted = super::super::string_branch_key("tenant", "evicted");
        let mut record = BranchWasmStates::none();
        record.begin_generation(processor(), generation(3));
        let entries = [
            BranchSnapshotEntry {
                key: reset.clone(),
                last_ingestion: Timestamp::from_unix_nanos(1),
                incarnation: 1,
                wasm: record,
                claimed_in: None,
            },
            BranchSnapshotEntry {
                key: plain.clone(),
                last_ingestion: Timestamp::from_unix_nanos(2),
                incarnation: 2,
                wasm: BranchWasmStates::none(),
                claimed_in: None,
            },
        ];
        let checkpoint = BranchLifecycleCheckpoint::new(PersistedRuntimeStateEntry {
            lineage: nervix_models::CheckpointLineage::new(0),
            lsm: 2,
            payload: encode_branch_lru_snapshot(&entries, None)
                .assured("a current lifecycle encodes"),
        });
        let named = checkpoint.branches().assured("the lifecycle decodes");

        assert!(!named.holds(&placement(reset.clone(), generation(2))));
        assert!(named.holds(&placement(reset.clone(), generation(3))));
        assert!(named.holds(&placement(reset, generation(4))));
        assert!(named.holds(&placement(plain.clone(), generation(1))));
        assert!(!named.holds(&placement(evicted, generation(3))));
        assert!(named.names(plain.as_ref()));
    }
}
