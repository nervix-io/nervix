//! Branch-owned materialized relay rows and immutable snapshot generations.
//!
//! Layer: data plane.
//! - **Owns.** Exclusive branch records and immutable row and membership publications,
//!   assignment-fenced installation, exact branch-generation capture and sealed artifact retention.
//! - **Depends on.** Typed placements, assignment fences, Arrow row views, codecs and admission.
//! - **Must not know.** Models, Plexus text, archive layouts or consensus restore policies.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "materialized assignment and snapshot installation establish state generations; \
                  record operations override this default"
    )
)]

use ahash::RandomState;
use error_stack::{Report, ResultExt as _};
use imbl::{GenericHashMap, shared_ptr::DefaultSharedPtr};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_branches::ClaimOrigin;
use nervix_checkpoint_replication::CheckpointReplication;
use nervix_execution::{Executor, MemoryClass, Reservation};
use nervix_models::{
    CheckpointLineage, CheckpointRevision, ClusterNodeName, InheritedCopyStanding,
};
use nervix_primitives::{
    publication::{ArcSwap, ArcSwapOption},
    sync::{
        Arc, Notify, StdArc,
        atomic::{AtomicU64, Ordering},
        watch,
    },
};

use super::{
    BranchKey, RuntimeStateOperationError, RuntimeStatePlacement, StateAssignmentAuthority,
    StateAssignmentBinding, StateAssignmentToken, StateCapability, StateRebinding,
    StateReplicationRoles,
    branch_listing::ConfirmationTurn,
    lsm_sequence::LsmSequence,
    materialized_snapshot::{
        MaterializedGeneration, MaterializedGenerationRecord, MaterializedSnapshotError,
        RestoredMaterializedSnapshot, SealedMaterializedSnapshot,
    },
};
use crate::runtime_schema::RuntimeRow;

#[cfg(test)]
#[path = "materialized_state_publication_tests.rs"]
mod publication_tests;

#[cfg(test)]
#[path = "materialized_state_cost_tests.rs"]
mod cost_tests;

pub(super) fn materialized_identity_bytes(key: &Option<BranchKey>) -> u64 {
    let slot = super::state_memory::slots::<(
        Option<BranchKey>,
        Arc<ArcSwapOption<ResidentMaterializedRow>>,
    )>(1);
    let key = match key {
        Some(key) => key
            .retained_bytes()
            .assured("the branch identity fits in memory"),
        None => 0,
    };
    slot + key
}

type MaterializedBranches = GenericHashMap<
    Option<BranchKey>,
    Arc<ArcSwapOption<ResidentMaterializedRow>>,
    RandomState,
    DefaultSharedPtr,
>;

/// One task's mutable record. Readers and captured generations hold the published Arrow view;
/// the owner retains its selection so a replacement never discovers state through the index.
#[derive(Debug)]
struct MaterializedBranchRecord {
    record: StdArc<ResidentMaterializedRow>,
    /// Also retained by readers and the membership publication after this owner's borrow ends.
    published: Arc<ArcSwapOption<ResidentMaterializedRow>>,
    /// What the unit noted about the record since this owner began, for the few records it has to
    /// note something about. It ends with the record or with its owner.
    notes: Option<Box<RecordNotes>>,
}

/// What a unit noted about one record that it keeps.
#[derive(Debug, Default)]
struct RecordNotes {
    /// What a partition transition did with the record, if one moved it.
    moved: Option<RecordMove>,
    /// The confirmation that the record's branch waits for, if no list on this node named the
    /// branch as the unit took the record. The lists say nothing about the branch before.
    unlisted: Option<ConfirmationTurn>,
}

/// What a partition transition did with one record that its unit still keeps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RecordMove {
    /// The unit released the record to the unit that claims its key, whose copy is the branch's
    /// record from then on. This copy stays until that unit and its replicas have stored theirs.
    Released,
    /// The unit claimed the record from another one.
    Claimed {
        origin: ClaimOrigin,
        /// Whether the holder forgot its copy, as every unit with an older one did before it. Until
        /// then a reader that finds no record here still finds that one.
        forgotten: bool,
    },
    /// The unit had the record all along, and a lookup of the branch showed that other units have
    /// older ones, which they are to forget, `last` after all others. Until then a reader that
    /// finds no record here still finds one of those.
    Newest { last: nervix_models::Unit },
}

#[derive(Debug)]
struct ResidentMaterializedRow {
    row: RuntimeRow,
    standing: InheritedCopyStanding,
    identity: Option<Arc<nervix_execution::HeldBytes>>,
    _private: Option<nervix_execution::HeldBytes>,
}

impl ResidentMaterializedRow {
    fn new(
        row: RuntimeRow,
        standing: InheritedCopyStanding,
        identity: Option<Arc<nervix_execution::HeldBytes>>,
        line: Option<&nervix_execution::HeldLine>,
    ) -> StdArc<Self> {
        let size = crate::std_collection_memory::std_shared_allocation_bytes::<Self>()
            .assured("a resident row header fits in memory");
        let private = line.map(|line| line.hold(super::state_memory::slots::<u8>(size)));
        StdArc::new(Self {
            row,
            standing,
            identity,
            _private: private,
        })
    }
}

impl MaterializedBranchRecord {
    fn new(
        record: RuntimeRow,
        standing: InheritedCopyStanding,
        key: &Option<BranchKey>,
        line: Option<&nervix_execution::HeldLine>,
    ) -> Self {
        let identity = line.map(|line| Arc::new(line.hold(materialized_identity_bytes(key))));
        let record = ResidentMaterializedRow::new(record, standing, identity, line);
        Self {
            published: Arc::new(ArcSwapOption::from(Some(record.clone()))),
            record,
            notes: None,
        }
    }

    fn replace(&mut self, record: RuntimeRow, line: Option<&nervix_execution::HeldLine>) -> bool {
        if !record.metadata().is_newer_than(self.record.row.metadata()) {
            return false;
        }
        self.store(record, line);
        true
    }

    /// Publishes `record` as the branch's record, whatever the age of the one it had.
    fn store(&mut self, record: RuntimeRow, line: Option<&nervix_execution::HeldLine>) {
        self.record = ResidentMaterializedRow::new(
            record,
            self.record.standing,
            self.record.identity.clone(),
            line,
        );
        self.published.store(Some(self.record.clone()));
    }

    /// Updates the same-epoch standing of this branch's published row, returning whether it changed.
    fn set_standing(
        &mut self,
        standing: InheritedCopyStanding,
        line: Option<&nervix_execution::HeldLine>,
    ) -> bool {
        if self.record.standing == standing {
            return false;
        }
        self.record = ResidentMaterializedRow::new(
            self.record.row.clone(),
            standing,
            self.record.identity.clone(),
            line,
        );
        self.published.store(Some(self.record.clone()));
        true
    }
}

/// Lifecycle changes publish a persistent index under the assignment barrier. Established branch
/// updates publish their rows separately. A memory observer can borrow the index while it lives.
#[derive(Debug)]
struct MaterializedPublications {
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "materialized or emitter state groups its data by branch; move it to the branch in https://app.clickup.com/t/86bd1z3bd"
        )
    )]
    entries: ArcSwap<MaterializedBranches>,
}

#[derive(Debug)]
pub(super) struct ReplicatedMaterializedRelayState {
    /// Which of the states this node's run constructed this one is. Another node that waits for
    /// a change of its branches names it, so a state that replaced it is never taken for it.
    instance: u64,
    placement: RuntimeStatePlacement,
    schema: StdArc<arrow_schema::Schema>,
    assignment: StateAssignmentAuthority,
    publications: StdArc<MaterializedPublications>,
    held_state: Option<nervix_execution::HeldLine>,
    arrow: Option<crate::runtime_schema::HeldArrowPool>,
    observations: Option<super::state_memory::StateMemoryObservations>,
    _observe: Option<super::state_memory::ObserveStateMemory>,
    /// Advances whenever a branch appears in or leaves this state. A capture records it, so a
    /// snapshot sealed before an eviction cannot resurrect the branch that eviction dropped.
    branch_generation: AtomicU64,
    /// The owner history that numbers the rows held here: the one whose snapshot was restored or
    /// installed last. An owner that goes on in a later history keeps numbering on in this one.
    installed_lineage: AtomicU64,
    current_lsm: LsmSequence,
    /// How far this node has saved the state, which only its checkpoint writer raises. Each raise
    /// wakes the unit's moves: a claimed row's holder is asked to forget the row once the state's
    /// replicas were offered a revision with it, and a row given away counts as forgotten once this
    /// node has stored a revision without it.
    saves: watch::Sender<SaveProgress>,
    /// What the state's unit waits to see saved, which this state's checkpoint writer does at once
    /// instead of at its next interval.
    requested_saves: watch::Sender<RequestedRevisions>,
    /// Counts and announces, once it is published, each change of which branches hold a row here:
    /// a branch's first row, its removal, a rebound origin or an installed snapshot of another
    /// branch generation or owner run. A message that `REQUIRED WAIT` parks for a row of this unit
    /// waits for it, so a newer row of a branch that already holds one wakes nobody and costs
    /// nothing. A branch's first row still wakes the messages parked for this unit's other
    /// branches, until each branch keeps its row in its own part and the wake moves there with it:
    /// <https://app.clickup.com/t/86bd1z3bd>.
    held_branch_changes: HeldBranchChanges,
    /// The most recent generation sealed here, retained so that a requester already holding this
    /// revision, or a second requester arriving for it, is answered without scanning or encoding
    /// the state again. Exactly one generation is retained, so no build pins unbounded history;
    /// a reader that took a copy keeps its own charge until it releases it.
    sealed: nervix_primitives::sync::blocking::Mutex<Option<SealedMaterializedSnapshot>>,
    /// Admits one snapshot build per placement. Requesters that arrive while a build is running
    /// wait for its result instead of starting a second scan of the same state.
    build: nervix_primitives::sync::Mutex<()>,
    /// What each replica reported holding and the offer of the newest snapshot to them while this
    /// node originates the state, and the owner's announcements while it replicates it.
    replication: CheckpointReplication,
}

/// A revision of a materialized state that this node stored, or offered the state's replicas.
#[derive(Debug, Clone, Copy)]
struct SavedRevision {
    /// The owner history that numbered the rows as they were captured. It says nothing about rows
    /// another history numbers, which a replica may have installed since.
    rows: CheckpointLineage,
    /// The revision under the owner history it was saved in. An owner that goes on in a later
    /// history saves the same rows again in that one.
    revision: CheckpointRevision,
}

impl SavedRevision {
    /// What a state holds as saved whose rows are the ones of `revision`: the snapshot it was
    /// restored from, or nothing at all.
    fn restored(revision: CheckpointRevision) -> Self {
        Self {
            rows: revision.lineage,
            revision,
        }
    }

    /// How far the save reaches among the rows that the owner history `rows` numbers, or nothing
    /// when it was made of another history's.
    fn number_in(self, rows: CheckpointLineage) -> Option<u64> {
        (self.rows == rows).then_some(self.revision.lsm)
    }

    /// Whether the save holds what the rows were at `awaited`, a revision in the history that
    /// numbers them.
    fn covers(self, awaited: CheckpointRevision) -> bool {
        CheckpointRevision::new(self.rows, self.revision.lsm) >= awaited
    }
}

/// How far a node has saved a materialized state.
#[derive(Debug, Clone, Copy)]
pub(super) struct SaveProgress {
    /// The newest revision this node stored.
    stored: SavedRevision,
    /// The newest revision the state's replicas were offered. Every regular save offers what is
    /// stored by then. A save that something asked for ahead of it stores more than was offered.
    offered: SavedRevision,
}

impl SaveProgress {
    /// The progress of a state whose rows are the ones of `revision`. Replicas synchronize with the
    /// state as they start, so what it begins with needs no offer.
    fn restored(revision: CheckpointRevision) -> Self {
        Self {
            stored: SavedRevision::restored(revision),
            offered: SavedRevision::restored(revision),
        }
    }
}

/// How a branch's row leaves its unit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RowRemoval {
    /// The branch or its row ended.
    Ended,
    /// Another unit took the row over.
    GivenAway,
}

/// Read-only access to materialized records and snapshots.
#[derive(Debug, Clone)]
pub struct MaterializedRelayStateRead {
    state: Arc<ReplicatedMaterializedRelayState>,
}

/// One published row and the branch origin read with it.
pub(super) struct PublishedMaterializedRow {
    branch: Option<BranchKey>,
    row: StdArc<ResidentMaterializedRow>,
}

impl PublishedMaterializedRow {
    pub(super) fn row(&self) -> &RuntimeRow {
        &self.row.row
    }

    /// The key the row is stored under, with the origin it was established with.
    pub(super) fn branch(&self) -> &Option<BranchKey> {
        &self.branch
    }

    pub(super) fn same_publication(&self, other: &Self) -> bool {
        self.same_record(other) && BranchKey::same_origin(&self.branch, &other.branch)
    }

    /// Whether both are the one record a branch took in, under whichever origin its key was read.
    pub(super) fn same_record(&self, other: &Self) -> bool {
        StdArc::ptr_eq(&self.row, &other.row)
    }
}

/// A record a statement corrected.
pub(super) struct CorrectedRecord {
    /// The record as the statement read it.
    pub(super) of: PublishedMaterializedRow,
    /// The row that takes its place, computed from it, with its metadata.
    pub(super) row: RuntimeRow,
}

/// Which branches one materialized relay state holds a row for, as one comparable value: the
/// state it was read from, by its instance in this node's run, and how many changes of its
/// branches this node counted there. The value changes whenever a branch's first row or its
/// removal is published there, or a snapshot of other branches is installed, and two equal values
/// describe the same branches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct MaterializedHeldBranches {
    pub(super) instance: u64,
    pub(super) changes: u64,
}

/// Authoritative materialization access for one concrete assignment generation.
#[derive(Debug)]
pub struct MaterializedRelayStateOriginator {
    read: MaterializedRelayStateRead,
    assignment: StateAssignmentToken,
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "materialized or emitter state groups its data by branch; move it to the branch in https://app.clickup.com/t/86bd1z3bd"
        )
    )]
    branches: super::HashMap<Option<BranchKey>, MaterializedBranchRecord>,
}

/// Replica snapshot installation access for one concrete assignment generation.
#[derive(Debug, Clone)]
pub struct MaterializedRelaySnapshotInstaller {
    read: MaterializedRelayStateRead,
    assignment: StateAssignmentToken,
}

/// Local snapshot persistence access shared by owners and replicas.
#[derive(Debug, Clone)]
pub(super) struct MaterializedRelayStatePersistence {
    read: MaterializedRelayStateRead,
}

#[derive(Debug)]
pub(super) struct MaterializedRelayStateAssignment {
    pub(super) originator: Option<MaterializedRelayStateOriginator>,
    pub(super) installer: Option<MaterializedRelaySnapshotInstaller>,
    pub(super) persistence: MaterializedRelayStatePersistence,
}

impl ReplicatedMaterializedRelayState {
    /// Build this state from a snapshot that has already been opened. The rows become the state's,
    /// and the memory they were opened in goes back to its class.
    ///
    /// A restored state adopts the revision and branch lifecycle its snapshot was captured at, so
    /// it continues that history instead of starting a new one beside it.
    #[cfg(test)]
    pub(super) fn restored(
        instance: u64,
        placement: RuntimeStatePlacement,
        schema: StdArc<arrow_schema::Schema>,
        restored: RestoredMaterializedSnapshot,
    ) -> Self {
        Self::new(instance, placement, schema).install_restored(restored)
    }

    pub(super) fn restored_counted(
        instance: u64,
        placement: RuntimeStatePlacement,
        schema: StdArc<arrow_schema::Schema>,
        restored: RestoredMaterializedSnapshot,
        runtime: &super::Runtime,
    ) -> Self {
        Self::new(instance, placement, schema)
            .account(runtime)
            .install_restored(restored)
    }

    fn account(mut self, runtime: &super::Runtime) -> Self {
        let measures = runtime.state_memory_observations();
        let read = StdArc::downgrade(&self.publications);
        self._observe = Some(
            measures.observe(Some(self.placement.entity()), move |memory| {
                if let Some(publications) = read.upgrade() {
                    publications.measure_memory(memory);
                }
            }),
        );
        self.held_state = Some(super::state_memory::line(runtime.executor()));
        self.arrow = Some(crate::runtime_schema::HeldArrowPool::of(runtime.executor()));
        self.observations = Some(measures);
        self
    }

    fn install_restored(self, restored: RestoredMaterializedSnapshot) -> Self {
        let state = self;
        state.claim_restored_buffers(&restored);
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "materialized or emitter state groups its data by branch; move it to the branch in https://app.clickup.com/t/86bd1z3bd"
            )
        )]
        let mut entries = MaterializedBranches::default();
        for record in restored.records {
            let branch = MaterializedBranchRecord::new(
                record.row,
                record.standing,
                &record.branch,
                state.held_state.as_ref(),
            );
            entries.insert(record.branch, branch.published);
        }
        state.publications.entries.store(StdArc::new(entries));
        state
            .branch_generation
            .store(restored.branch_generation, Ordering::SeqCst);
        state
            .installed_lineage
            .store(restored.lineage.raft_index(), Ordering::SeqCst);
        state.current_lsm.adopt(restored.revision);
        state
            .saves
            .send_replace(SaveProgress::restored(CheckpointRevision::new(
                restored.lineage,
                restored.revision,
            )));
        state
    }

    pub(super) fn counted(
        instance: u64,
        placement: RuntimeStatePlacement,
        schema: StdArc<arrow_schema::Schema>,
        runtime: &super::Runtime,
    ) -> Self {
        Self::new(instance, placement, schema).account(runtime)
    }

    fn claim_restored_buffers(&self, restored: &RestoredMaterializedSnapshot) {
        if let Some(pool) = &self.arrow {
            let mut allocation = crate::runtime_schema::ArrowBackings::default();
            let mut batches = ahash::HashSet::default();
            for record in &restored.records {
                let batch = record.row.batch();
                if batches.insert(Arc::as_ptr(batch)) {
                    allocation.include_batch(batch.batch());
                }
            }
            allocation.claim(pool);
        }
    }

    pub(super) fn new(
        instance: u64,
        placement: RuntimeStatePlacement,
        schema: StdArc<arrow_schema::Schema>,
    ) -> Self {
        let nothing = CheckpointRevision::new(CheckpointLineage::new(0), 0);
        Self {
            instance,
            placement,
            schema,
            assignment: StateAssignmentAuthority::default(),
            publications: StdArc::new(MaterializedPublications {
                entries: ArcSwap::from_pointee(MaterializedBranches::default()),
            }),
            held_state: None,
            arrow: None,
            observations: None,
            _observe: None,
            branch_generation: AtomicU64::new(0),
            installed_lineage: AtomicU64::new(nothing.lineage.raft_index()),
            current_lsm: LsmSequence::restored(nothing.lsm),
            saves: watch::Sender::new(SaveProgress::restored(nothing)),
            requested_saves: watch::Sender::new(RequestedRevisions::up_to(nothing)),
            held_branch_changes: HeldBranchChanges::new(),
            sealed: nervix_primitives::sync::blocking::Mutex::new(None),
            build: nervix_primitives::sync::Mutex::new(()),
            replication: CheckpointReplication::new(),
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "running branches read or advance the retained materialized assignment"
        )
    )]
    pub(super) fn replication(&self) -> &CheckpointReplication {
        &self.replication
    }

    /// Rows this node applied itself belong to the owner run it applied them in. Once `rebinding`
    /// ends that, they are the copy this node holds, and a copy of the next owner's run supersedes
    /// them whatever its number.
    fn keep_originated_run(&self, rebinding: StateRebinding) {
        if rebinding.ends_origination() {
            self.installed_lineage.store(
                self.placement.checkpoint_lineage.current().raft_index(),
                Ordering::SeqCst,
            );
        }
    }

    /// The owner run the rows this node holds under `binding` were applied in: the run its
    /// installed copy came from on a replica, whichever run the owner is in by now, and this
    /// placement's own run anywhere else.
    fn held_run(&self, binding: StateAssignmentBinding) -> nervix_models::CheckpointLineage {
        if binding.installs_copies() {
            nervix_models::CheckpointLineage::new(self.installed_lineage.load(Ordering::SeqCst))
        } else {
            self.placement.checkpoint_lineage.current()
        }
    }

    pub(super) fn bind(
        state: &Arc<Self>,
        roles: StateReplicationRoles,
        local_node: Option<&ClusterNodeName>,
        parallelism: usize,
    ) -> MaterializedRelayStateAssignment {
        let binding = state
            .assignment
            .rebind(roles, local_node, parallelism, |rebinding| {
                state.keep_originated_run(rebinding);
            });
        let read = MaterializedRelayStateRead {
            state: state.clone(),
        };
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "materialized or emitter state groups its data by branch; move it to the branch in https://app.clickup.com/t/86bd1z3bd"
            )
        )]
        let mut branches = super::HashMap::default();
        if binding.token_for(StateCapability::Originate).is_some() {
            for (key, published) in state.publications.entries.load().iter() {
                if let Some(record) = published.load_full() {
                    branches.insert(
                        key.clone(),
                        MaterializedBranchRecord {
                            record,
                            published: published.clone(),
                            notes: None,
                        },
                    );
                }
            }
        }
        MaterializedRelayStateAssignment {
            originator: binding
                .token_for(StateCapability::Originate)
                .map(|assignment| MaterializedRelayStateOriginator {
                    read: read.clone(),
                    assignment,
                    branches,
                }),
            installer: binding
                .token_for(StateCapability::InstallSnapshot)
                .map(|assignment| MaterializedRelaySnapshotInstaller {
                    read: read.clone(),
                    assignment,
                }),
            persistence: MaterializedRelayStatePersistence { read: read.clone() },
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "running branches read or advance the retained materialized assignment"
        )
    )]
    pub(super) fn read(state: &Arc<Self>) -> MaterializedRelayStateRead {
        MaterializedRelayStateRead {
            state: state.clone(),
        }
    }

    pub(super) fn current_installer(
        state: &Arc<Self>,
    ) -> Option<MaterializedRelaySnapshotInstaller> {
        let assignment = state
            .assignment
            .current_binding()
            .token_for(StateCapability::InstallSnapshot)?;
        Some(MaterializedRelaySnapshotInstaller {
            read: Self::read(state),
            assignment,
        })
    }
}

impl MaterializedRelayStateRead {
    pub(super) fn placement(&self) -> &RuntimeStatePlacement {
        &self.state.placement
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "running branches read or advance the retained materialized assignment"
        )
    )]
    pub(super) fn replication(&self) -> &CheckpointReplication {
        &self.state.replication
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "running branches read or advance the retained materialized assignment"
        )
    )]
    pub(super) fn schema(&self) -> &StdArc<arrow_schema::Schema> {
        &self.state.schema
    }

    pub(super) fn current_lsm(&self) -> u64 {
        self.state.current_lsm.current()
    }

    pub(super) fn current_revision(&self) -> nervix_models::CheckpointRevision {
        CheckpointRevision::new(self.rows_lineage(), self.current_lsm())
    }

    /// The owner history that numbers the rows held here.
    pub(super) fn rows_lineage(&self) -> CheckpointLineage {
        CheckpointLineage::new(self.state.installed_lineage.load(Ordering::SeqCst))
    }

    /// The newest revision persisted on this node, with the owner history it was saved in.
    pub(super) fn last_persisted_revision(&self) -> CheckpointRevision {
        self.state.saves.borrow().stored.revision
    }

    /// The newest revision of the rows held here that this node persisted, the one the state was
    /// restored from included. `None` while it persisted only rows that another owner history
    /// numbered, whose numbers say nothing about these.
    pub(super) fn persisted_lsm(&self) -> Option<u64> {
        let stored = self.state.saves.borrow().stored;
        stored.number_in(self.rows_lineage())
    }

    /// The newest revision of the rows held here that this state's replicas were offered, or
    /// started from, and `None` as for [`Self::persisted_lsm`].
    pub(super) fn offered_lsm(&self) -> Option<u64> {
        let offered = self.state.saves.borrow().offered;
        offered.number_in(self.rows_lineage())
    }

    /// The announcements of every raise of what this node stored of the state and offered its
    /// replicas. A waiter subscribes before it reads [`Self::persisted_lsm`] or
    /// [`Self::offered_lsm`].
    pub(super) fn save_progress(&self) -> watch::Receiver<SaveProgress> {
        self.state.saves.subscribe()
    }

    /// Whether `other` reads the same state.
    pub(super) fn is_same_state(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.state, &other.state)
    }

    /// How many changes of which branches hold a row here this node counted: the count advances
    /// once each is published. A waiter takes it before it reads the rows it waits for and waits
    /// with [`Self::held_branches_changed_since`].
    pub(super) fn held_branch_changes(&self) -> u64 {
        self.state.held_branch_changes.count()
    }

    /// Resolves once which branches hold a row here changed after `seen` was taken from
    /// [`Self::held_branch_changes`], at once when one already did.
    pub(super) async fn held_branches_changed_since(&self, seen: u64) {
        self.state.held_branch_changes.since(seen).await;
    }

    /// Which branches hold a row here, as one value that changes whenever a branch's first row or
    /// its removal is published, or a snapshot of other branches is installed.
    pub(super) fn held_branches(&self) -> MaterializedHeldBranches {
        MaterializedHeldBranches {
            instance: self.state.instance,
            changes: self.held_branch_changes(),
        }
    }

    pub(super) fn primary_node(&self) -> Option<ClusterNodeName> {
        self.state.assignment.roles().primary_node.clone()
    }

    /// Take one immutable generation of this state: its records, the revision they stand at, and the
    /// branch lifecycle they belong to.
    ///
    /// The barrier excludes every change to which branches exist, so the records and the branch
    /// lifecycle describe the same moment exactly. Replacing an existing branch's record is
    /// admitted without the barrier and may land while the records are read. The revision is read
    /// first, so such a replacement is either inside that revision or ahead of it, and a later
    /// generation carries it again.
    ///
    /// The barrier is held only for the clone of the row views, which share the carrier columns
    /// rather than copying them. Encoding happens afterwards, against a value no later update can
    /// change, so updates and deletions proceed while a snapshot is being written out.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "running branches read or advance the retained materialized assignment"
        )
    )]
    pub(super) fn capture(&self) -> MaterializedGeneration {
        self.state
            .assignment
            .serialize(|| self.capture_generation())
    }

    /// What [`Self::capture_for_backup`] would charge now: the row-view and grouping arrays of
    /// the current entries, or `None` when they are beyond counting.
    pub(super) fn backup_capture_bytes(&self) -> Option<u64> {
        let bytes = self.state.publications.entries.load().len().checked_mul(
            std::mem::size_of::<MaterializedGenerationRecord>()
                + std::mem::size_of::<std::ops::Range<usize>>(),
        )?;
        u64::try_from(bytes).ok()
    }

    /// Admit the row-view and grouping arrays before capturing a backup cut. Carrier columns and
    /// branch identities remain shared; the charge follows the immutable generation until its
    /// archive sections have been staged. One capture cannot monopolize the bulk memory budget.
    pub(super) fn capture_for_backup(
        &self,
        executor: &Executor,
    ) -> Result<(MaterializedGeneration, Reservation), Report<MaterializedSnapshotError>> {
        self.state.assignment.serialize(|| {
            let bytes = self
                .state
                .publications
                .entries
                .load()
                .len()
                .checked_mul(
                    std::mem::size_of::<MaterializedGenerationRecord>()
                        + std::mem::size_of::<std::ops::Range<usize>>(),
                )
                .ok_or_else(|| Report::new(MaterializedSnapshotError::MetadataTooLarge))?;
            let bytes = u64::try_from(bytes)
                .map_err(|_| Report::new(MaterializedSnapshotError::MetadataTooLarge))?;
            if bytes > executor.data_limits().data.as_u64() {
                return Err(Report::new(MaterializedSnapshotError::MetadataTooLarge));
            }
            let charge = executor
                .try_reserve(MemoryClass::Bulk, bytes.max(1))
                .map_err(|error| error.change_context(MaterializedSnapshotError::Admission))?;
            Ok((self.capture_generation(), charge))
        })
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "snapshot callers hold the assignment barrier while sharing branch row views"
        )
    )]
    fn capture_generation(&self) -> MaterializedGeneration {
        let revision = self.state.current_lsm.current();
        let branch_generation = self.state.branch_generation.load(Ordering::SeqCst);
        let entries = self.state.publications.entries.load();
        let mut records = Vec::with_capacity(entries.len());
        for (branch, published) in entries.iter() {
            if let Some(row) = published.load_full() {
                records.push(MaterializedGenerationRecord {
                    branch: branch.clone(),
                    row: row.row.clone(),
                    standing: row.standing,
                    _identity: row.identity.clone(),
                });
            }
        }
        records.sort_unstable_by(|left, right| {
            BranchKey::canonical_order(&left.branch, &right.branch)
        });
        MaterializedGeneration::new(
            revision,
            branch_generation,
            self.state.schema.clone(),
            records,
        )
        .account(
            self.state.held_state.as_ref(),
            self.state.observations.as_ref(),
        )
    }

    /// Seal a generation of this state that is newer than `after_revision`, or report that the
    /// requester already holds the current one.
    ///
    /// One build runs per placement: a requester arriving while another build is in flight waits
    /// for it and takes its result when it covers the same revision. A requester that is already
    /// current causes no scan of the entries and no encoding at all.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the retained materialized assignment serializes snapshot publication",
            key = "materialized state assignment and sealed revision",
            bound = "one assignment builds or installs one monotonically selected sealed \
                     generation"
        )
    )]
    pub(super) async fn seal_after(
        &self,
        executor: &Executor,
        staging: &super::snapshot_staging::SnapshotStaging,
        after_revision: Option<nervix_models::CheckpointRevision>,
    ) -> Result<Option<SealedMaterializedSnapshot>, Report<MaterializedSnapshotError>> {
        self.seal_after_in_run(executor, staging, after_revision, SealedRun::Committed)
            .await
    }

    /// Seal what this node's own save writes: like [`Self::seal_after`], but a replica's rows stay
    /// under the owner run its installed copy came from.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the retained materialized assignment serializes snapshot publication",
            key = "materialized state assignment and sealed revision",
            bound = "one assignment builds or installs one monotonically selected sealed \
                     generation"
        )
    )]
    pub(super) async fn seal_held_after(
        &self,
        executor: &Executor,
        staging: &super::snapshot_staging::SnapshotStaging,
        after_revision: Option<nervix_models::CheckpointRevision>,
    ) -> Result<Option<SealedMaterializedSnapshot>, Report<MaterializedSnapshotError>> {
        self.seal_after_in_run(executor, staging, after_revision, SealedRun::Held)
            .await
    }

    pub(super) async fn seal_after_installed(
        &self,
        executor: &Executor,
        staging: &super::snapshot_staging::SnapshotStaging,
        after_revision: Option<nervix_models::CheckpointRevision>,
    ) -> Result<Option<SealedMaterializedSnapshot>, Report<MaterializedSnapshotError>> {
        self.seal_after_in_run(executor, staging, after_revision, SealedRun::Installed)
            .await
    }

    /// The owner run `run` stands for while `binding` is in force. A caller that holds the
    /// assignment barrier reads it together with the rows it stamps.
    fn sealed_run(
        &self,
        run: SealedRun,
        binding: StateAssignmentBinding,
    ) -> nervix_models::CheckpointLineage {
        match run {
            SealedRun::Committed => self.state.placement.checkpoint_lineage.current(),
            SealedRun::Installed => self.current_revision().lineage,
            SealedRun::Held => self.state.held_run(binding),
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the retained materialized assignment serializes snapshot publication",
            key = "materialized state assignment and sealed revision",
            bound = "one assignment builds or installs one monotonically selected sealed \
                     generation"
        )
    )]
    async fn seal_after_in_run(
        &self,
        executor: &Executor,
        staging: &super::snapshot_staging::SnapshotStaging,
        after_revision: Option<nervix_models::CheckpointRevision>,
        run: SealedRun,
    ) -> Result<Option<SealedMaterializedSnapshot>, Report<MaterializedSnapshotError>> {
        if let Some(usable) = self.usable_sealed(after_revision, run) {
            return Ok(usable.sealed);
        }
        let _build = self.state.build.lock().await;
        // A build that finished while this requester waited may already answer it.
        if let Some(usable) = self.usable_sealed(after_revision, run) {
            return Ok(usable.sealed);
        }
        // A replica can install a copy of another run at any moment, so the run is read in the
        // critical section that captures the rows.
        let CapturedRun {
            lineage,
            assignment,
            generation,
        } = self.state.assignment.serialize_with(|binding| CapturedRun {
            lineage: self.sealed_run(run, binding),
            assignment: binding,
            generation: self.capture_generation(),
        });
        if after_revision.is_some_and(|after| {
            nervix_models::CheckpointRevision::new(lineage, generation.revision()) <= after
        }) {
            return Ok(None);
        }
        let mut sealed = generation.seal(executor, staging).await?;
        sealed.descriptor.lineage = lineage;
        // Sealing runs outside the barrier, so the assignment that authorized this capture may
        // have been superseded while it ran. Serving that generation would present state this
        // node no longer owns as current.
        let current = self.state.assignment.current_binding();
        if current != assignment {
            return Err(Report::new(MaterializedSnapshotError::OwnershipChanged {
                captured: assignment.generation(),
                current: current.generation(),
            }));
        }
        *self.state.sealed.lock() = Some(sealed.clone());
        Ok(Some(sealed))
    }

    /// The retained sealed generation, when it is exactly the one asked for.
    ///
    /// A transfer names the revision it was described, so an owner that has moved on refuses
    /// instead of substituting a different generation under that description.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the retained materialized assignment serializes snapshot publication",
            key = "materialized state assignment and sealed revision",
            bound = "one assignment builds or installs one monotonically selected sealed \
                     generation"
        )
    )]
    pub(super) fn sealed_at(
        &self,
        revision: nervix_models::CheckpointRevision,
    ) -> Option<SealedMaterializedSnapshot> {
        self.state.sealed.lock().clone().filter(|sealed| {
            nervix_models::CheckpointRevision::new(
                sealed.descriptor.lineage,
                sealed.descriptor.revision,
            ) == revision
        })
    }

    /// What the retained generation answers for `after_revision`, when it answers at all.
    ///
    /// It answers only while it is still the current revision. A retained generation older than
    /// the live state would report stale contents as current, so it is rebuilt instead.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the retained materialized assignment serializes snapshot publication",
            key = "materialized state assignment and sealed revision",
            bound = "one assignment builds or installs one monotonically selected sealed \
                     generation"
        )
    )]
    fn usable_sealed(
        &self,
        after_revision: Option<nervix_models::CheckpointRevision>,
        run: SealedRun,
    ) -> Option<UsableSealedSnapshot> {
        let sealed = self.state.sealed.lock().clone()?;
        let binding = self.state.assignment.current_binding();
        if sealed.descriptor.lineage != self.sealed_run(run, binding)
            || sealed.descriptor.revision != self.state.current_lsm.current()
        {
            return None;
        }
        if after_revision.is_some_and(|after| {
            nervix_models::CheckpointRevision::new(
                sealed.descriptor.lineage,
                sealed.descriptor.revision,
            ) <= after
        }) {
            return Some(UsableSealedSnapshot { sealed: None });
        }
        Some(UsableSealedSnapshot {
            sealed: Some(sealed),
        })
    }

    /// Every record this state holds, each with the branch it belongs to.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "running branches read or advance the retained materialized assignment"
        )
    )]
    pub(super) fn records(&self) -> Vec<MaterializedGenerationRecord> {
        self.capture().records().to_vec()
    }

    /// The record of exactly one branch. An absent key names the unparametrized record, never every
    /// branch; a branch without a record simply has none.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "this owner is reached by recurring record, frame, acknowledgement or \
                      state-poll work"
        )
    )]
    pub(super) fn record(&self, key: &Option<BranchKey>) -> Option<MaterializedGenerationRecord> {
        let published = self.published_record(key)?;
        Some(MaterializedGenerationRecord {
            branch: published.branch,
            row: published.row.row.clone(),
            standing: published.row.standing,
            _identity: published.row.identity.clone(),
        })
    }

    /// Reads one published row with its identity intact so a release can confirm the same row
    /// and branch origin after encoding.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "one keyed read of the branch's current published row"
        )
    )]
    pub(super) fn published_record(
        &self,
        key: &Option<BranchKey>,
    ) -> Option<PublishedMaterializedRow> {
        let entries = self.state.publications.entries.load();
        let (stored, published) = entries.get_key_value(key)?;
        let row = published.load_full()?;
        Some(PublishedMaterializedRow {
            branch: stored.clone(),
            row,
        })
    }

    /// Whether this unit holds a published row for `key`.
    pub(super) fn holds_row(&self, key: &Option<BranchKey>) -> bool {
        self.state
            .publications
            .entries
            .load()
            .get(key)
            .is_some_and(|published| published.load().is_some())
    }

    /// Whether the unit holds the row of a branch.
    pub(super) fn holds_branches(&self) -> bool {
        self.with_held_keys(|held| {
            for key in held {
                if key.is_some() {
                    return true;
                }
            }
            false
        })
    }

    /// Calls `with` with the key of every row this unit holds, read from one immutable publication
    /// of them, so the rows can change while their keys are read.
    pub(super) fn with_held_keys<R>(
        &self,
        with: impl FnOnce(&mut dyn Iterator<Item = &Option<BranchKey>>) -> R,
    ) -> R {
        with(
            &mut self
                .state
                .publications
                .entries
                .load_full()
                .iter()
                .filter(|(_, published)| published.load().is_some())
                .map(|(key, _)| key),
        )
    }

    /// Calls `with` with the key and same-epoch standing of every row this unit holds, read from
    /// one immutable publication of them.
    pub(super) fn with_held_standings<R>(
        &self,
        with: impl FnOnce(&mut dyn Iterator<Item = (&Option<BranchKey>, InheritedCopyStanding)>) -> R,
    ) -> R {
        with(
            &mut self
                .state
                .publications
                .entries
                .load_full()
                .iter()
                .filter_map(|(key, published)| {
                    published.load().as_ref().map(|row| (key, row.standing))
                }),
        )
    }

    /// Calls `with` with every row this unit holds, each with its branch, and with the most rows
    /// there are. They are read from one immutable publication of the unit's branches: no branch
    /// appears or leaves while they are read, and a row that is replaced meanwhile is read as it
    /// stands when its turn comes.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            observer,
            reason = "operator inspection reads published rows without holding up their owner"
        )
    )]
    pub(super) fn with_rows<R>(
        &self,
        with: impl FnOnce(usize, &mut dyn Iterator<Item = (&Option<BranchKey>, RuntimeRow)>) -> R,
    ) -> R {
        let entries = self.state.publications.entries.load_full();
        let mut rows = entries.iter().filter_map(|(key, published)| {
            let resident = published.load_full()?;
            Some((key, resident.row.clone()))
        });
        with(entries.len(), &mut rows)
    }
}

/// The owner run a sealed generation is stamped with.
#[derive(Debug, Clone, Copy)]
enum SealedRun {
    /// The run this placement is committed under, in which its owner serves the rows it applies.
    Committed,
    /// The run the installed copy came from, in which a node that does not own the rows serves
    /// them.
    Installed,
    /// The run that applied the rows this node holds in the role it is bound in now, in which it
    /// saves them.
    Held,
}

/// One generation, the owner run whose rows it holds and the assignment of this node that
/// authorized the capture, read in one critical section.
struct CapturedRun {
    lineage: nervix_models::CheckpointLineage,
    assignment: StateAssignmentBinding,
    generation: MaterializedGeneration,
}

/// Whether the retained generation answers a requester, and with what. An answer of `None` inside
/// means the requester is already current: no scan, no encoding, nothing to send.
struct UsableSealedSnapshot {
    sealed: Option<SealedMaterializedSnapshot>,
}

impl MaterializedRelayStateOriginator {
    /// Asks this state's checkpoint writer to save `revision` now, because something waits to see
    /// it persisted. Everything asked for before a save starts shares that save.
    pub(super) fn request_save(&self, revision: u64) {
        let awaited = CheckpointRevision::new(self.read.rows_lineage(), revision);
        self.read
            .state
            .requested_saves
            .send_if_modified(|requested| raise(&mut requested.stored, awaited));
    }

    /// Asks this state's checkpoint writer to save `revision` now and to offer the state's replicas
    /// what it stored, because something waits for that offer. An unsettled row given away keeps
    /// this request behind the regular offer.
    pub(super) fn request_offer(&self, revision: u64) {
        let awaited = CheckpointRevision::new(self.read.rows_lineage(), revision);
        self.read
            .state
            .requested_saves
            .send_if_modified(|requested| raise(&mut requested.offered, awaited));
    }

    /// Offers the saved removal once every claimant whose row it could remove has a recoverable
    /// replica. The holder's partition-move owner establishes that condition across all pending
    /// removals before calling this method. Request the local save and replica offer together so
    /// the writer cannot leave the removal waiting behind its former safety guard.
    pub(super) fn request_settled_offer(&self, revision: u64) {
        let awaited = CheckpointRevision::new(self.read.rows_lineage(), revision);
        self.read
            .state
            .requested_saves
            .send_if_modified(|requested| {
                let guard_cleared = requested.gave_away.take().is_some();
                let stored_raised = raise(&mut requested.stored, awaited);
                let offered_raised = raise(&mut requested.offered, awaited);
                guard_cleared || stored_raised || offered_raised
            });
    }

    /// Replaces only the immutable origin of an established key. Captured generations keep their
    /// original key handle, while the current membership publication advances as one generation.
    pub(super) fn rebind_key(
        &mut self,
        key: &Option<BranchKey>,
    ) -> Result<(), Report<super::StateAuthorityError>> {
        let state = &self.read.state;
        let rebound = state.assignment.authorize_exclusive(
            self.assignment,
            StateCapability::Originate,
            || {
                let Some((previous, mut branch)) = self.branches.remove_entry(key) else {
                    return false;
                };
                if let Some(previous_key) = previous.as_ref()
                    && let Some(next_key) = key.as_ref()
                    && let Some(previous_origin) = previous_key.inherited_origin()
                    && let Some(next_origin) = next_key.inherited_origin()
                    && next_origin.epoch > previous_origin.epoch
                {
                    branch.set_standing(
                        InheritedCopyStanding::Retained,
                        state.held_state.as_ref(),
                    );
                }
                #[cfg_attr(nervix_lint, expect(nervix::branch_inversion, reason = "materialized or emitter state groups its data by branch; move it to the branch in https://app.clickup.com/t/86bd1z3bd"))]
                let mut entries = (**state.publications.entries.load()).clone();
                entries.remove(&previous);
                entries.insert(key.clone(), branch.published.clone());
                self.branches.insert(key.clone(), branch);
                state.advance_branch_generation();
                state.publications.entries.store(StdArc::new(entries));
                state.advance_revision();
                true
            },
        )?;
        if rebound {
            state.announce_held_branches();
        }
        Ok(())
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "running branches read or advance the retained materialized assignment"
        )
    )]
    pub(super) fn read(&self) -> &MaterializedRelayStateRead {
        &self.read
    }

    /// Keep `record` as its branch's record when it is newer than the one held, returning the
    /// revision the change is stamped with.
    ///
    /// Replacing an existing branch's record is admitted without the barrier. A branch's first
    /// record changes which branches exist, so it is kept under the barrier, where no capture can
    /// observe the branch apart from the branch lifecycle it belongs to.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "the originating task updates its own branch record and row publication"
        )
    )]
    pub(super) fn update_last_by_timestamp(
        &mut self,
        key: &Option<BranchKey>,
        record: RuntimeRow,
    ) -> Result<Option<u64>, Report<super::StateAuthorityError>> {
        let state = &self.read.state;
        if let Some(branch) = self.branches.get_mut(key) {
            return state
                .assignment
                .authorize(self.assignment, StateCapability::Originate, || {
                    if branch.replace(record, state.held_state.as_ref()) {
                        Some(state.advance_revision())
                    } else {
                        None
                    }
                });
        }
        let first_row = state.assignment.authorize_exclusive(
            self.assignment,
            StateCapability::Originate,
            || {
                let branch = MaterializedBranchRecord::new(
                    record,
                    InheritedCopyStanding::Begun,
                    key,
                    state.held_state.as_ref(),
                );
                #[cfg_attr(nervix_lint, expect(nervix::branch_inversion, reason = "materialized or emitter state groups its data by branch; move it to the branch in https://app.clickup.com/t/86bd1z3bd"))]
                let mut entries = (**state.publications.entries.load()).clone();
                entries.insert(key.clone(), branch.published.clone());
                self.branches.insert(key.clone(), branch);
                state.advance_branch_generation();
                state.publications.entries.store(StdArc::new(entries));
                state.advance_revision()
            },
        )?;
        // A branch's first row changes which branches hold one, so it wakes the messages that
        // `REQUIRED WAIT` parked for this unit; a newer row of a branch that holds one does not.
        state.announce_held_branches();
        Ok(Some(first_row))
    }

    /// Installs a row claimed from another partition during a partition change. A branch that has
    /// no row yet is marked [`InheritedCopyStanding::Claimed`] under that initial revision; a
    /// branch that already holds the claimed (or a newer) row keeps its stored revision unchanged
    /// so re-claims after a restart can offer the already-stored revision without waiting for
    /// another save.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "a claimed row installs through the same bounded record update path as \
                      ordinary materialized updates"
        )
    )]
    pub(super) fn install_claimed_row(
        &mut self,
        key: &Option<BranchKey>,
        record: RuntimeRow,
    ) -> Result<Option<u64>, Report<super::StateAuthorityError>> {
        if let Some(branch) = self.branches.get_mut(key) {
            let state = &self.read.state;
            return state
                .assignment
                .authorize(self.assignment, StateCapability::Originate, || {
                    let replaced = branch.replace(record, state.held_state.as_ref());
                    branch.set_standing(InheritedCopyStanding::Claimed, state.held_state.as_ref());
                    if replaced {
                        Some(state.advance_revision())
                    } else {
                        None
                    }
                });
        }
        let first_row = self.update_last_by_timestamp(key, record)?;
        if let Some(branch) = self.branches.get_mut(key) {
            let state = &self.read.state;
            state
                .assignment
                .authorize(self.assignment, StateCapability::Originate, || {
                    branch.set_standing(InheritedCopyStanding::Claimed, state.held_state.as_ref());
                })?;
        }
        Ok(first_row)
    }

    /// Puts each of `corrected` in place of the record it was computed from. A branch that took in
    /// another record since, or that has none any more, stays as it is.
    ///
    /// A corrected record has the timestamps of the one it replaces, so a newer record replaces it
    /// in turn. The records share one admission and one revision: all of them are in place once
    /// this returns, or none is.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a statement corrects the records it selected a chunk at a time"
        )
    )]
    pub(super) fn correct(
        &mut self,
        corrected: Vec<CorrectedRecord>,
    ) -> Result<(), Report<super::StateAuthorityError>> {
        let state = &self.read.state;
        state
            .assignment
            .authorize(self.assignment, StateCapability::Originate, || {
                let mut stored = false;
                for CorrectedRecord { of, row } in corrected {
                    if let Some(branch) = self.branches.get_mut(&of.branch)
                        && StdArc::ptr_eq(&branch.record, &of.row)
                    {
                        branch.store(row, state.held_state.as_ref());
                        stored = true;
                    }
                }
                if stored {
                    state.advance_revision();
                }
            })
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "this owner is reached by recurring record, frame, acknowledgement or \
                      state-poll work"
        )
    )]
    pub(super) fn remove_key(
        &mut self,
        key: &Option<BranchKey>,
    ) -> Result<Option<u64>, Report<super::StateAuthorityError>> {
        self.remove(key, RowRemoval::Ended)
    }

    /// Removes the row of `key`, which another unit took over. A save that something waits for never
    /// tells the state's replicas of that; the next regular one does.
    pub(super) fn forget_key(
        &mut self,
        key: &Option<BranchKey>,
    ) -> Result<Option<u64>, Report<super::StateAuthorityError>> {
        self.remove(key, RowRemoval::GivenAway)
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "this owner is reached by recurring record, frame, acknowledgement or \
                      state-poll work"
        )
    )]
    fn remove(
        &mut self,
        key: &Option<BranchKey>,
        removal: RowRemoval,
    ) -> Result<Option<u64>, Report<super::StateAuthorityError>> {
        let state = &self.read.state;
        let removed = state.assignment.authorize_exclusive(
            self.assignment,
            StateCapability::Originate,
            || {
                let branch = self.branches.remove(key)?;
                branch.published.store(None);
                #[cfg_attr(nervix_lint, expect(nervix::branch_inversion, reason = "materialized or emitter state groups its data by branch; move it to the branch in https://app.clickup.com/t/86bd1z3bd"))]
                let mut entries = (**state.publications.entries.load()).clone();
                entries.remove(key);
                state.publications.entries.store(StdArc::new(entries));
                state.advance_branch_generation();
                let removed_at = state.advance_revision();
                if removal == RowRemoval::GivenAway {
                    state.note_given_away(CheckpointRevision::new(
                        self.read.rows_lineage(),
                        removed_at,
                    ));
                }
                Some(removed_at)
            },
        )?;
        if removed.is_some() {
            state.announce_held_branches();
        }
        Ok(removed)
    }

    /// What a partition transition did with the record this unit keeps for `key`.
    pub(super) fn record_move(&self, key: &Option<BranchKey>) -> Option<RecordMove> {
        self.branches.get(key)?.notes.as_deref()?.moved
    }

    /// Notes what a partition transition did with the record this unit keeps for `key`. A branch
    /// without a record has nothing to note.
    pub(super) fn note_move(&mut self, key: &Option<BranchKey>, moved: RecordMove) {
        if let Some(branch) = self.branches.get_mut(key) {
            branch.notes.get_or_insert_default().moved = Some(moved);
        }
    }

    /// Notes that `holder` forgot its copy of the record this unit has for `key`. The last holder to
    /// do so leaves this record as the branch's only one.
    pub(super) fn note_forgotten(&mut self, key: &Option<BranchKey>, holder: nervix_models::Unit) {
        let Some(branch) = self.branches.get_mut(key) else {
            return;
        };
        let Some(notes) = branch.notes.as_deref_mut() else {
            return;
        };
        match &mut notes.moved {
            Some(RecordMove::Claimed { origin, forgotten }) if origin.holder == holder => {
                *forgotten = true;
            }
            Some(RecordMove::Newest { last }) if *last == holder => notes.moved = None,
            Some(RecordMove::Claimed { .. } | RecordMove::Newest { .. } | RecordMove::Released)
            | None => {}
        }
    }

    /// The confirmation that the branch of the record this unit keeps for `key` waits for, if no
    /// list has named the branch since the unit took the record.
    pub(super) fn awaited_listing(&self, key: &Option<BranchKey>) -> Option<ConfirmationTurn> {
        self.branches.get(key)?.notes.as_deref()?.unlisted
    }

    /// Notes that no list on this node named the branch as the unit took the record it keeps for
    /// `key`, so that they say something about it only from `awaited` on.
    pub(super) fn note_unlisted(&mut self, key: &Option<BranchKey>, awaited: ConfirmationTurn) {
        if let Some(branch) = self.branches.get_mut(key) {
            branch.notes.get_or_insert_default().unlisted = Some(awaited);
        }
    }

    /// Notes that a list on this node names the branch of the record this unit keeps for `key`.
    pub(super) fn note_listed(&mut self, key: &Option<BranchKey>) {
        if let Some(branch) = self.branches.get_mut(key)
            && let Some(notes) = branch.notes.as_deref_mut()
        {
            notes.unlisted = None;
        }
    }
}

impl ReplicatedMaterializedRelayState {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "running branches read or advance the retained materialized assignment"
        )
    )]
    fn advance_revision(&self) -> u64 {
        self.current_lsm.advance()
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "running branches read or advance the retained materialized assignment"
        )
    )]
    fn advance_branch_generation(&self) {
        self.branch_generation
            .checked_advance("one process cannot apply 2^64 branch lifecycle changes to one relay");
    }

    /// Notes that `revision` removed a row the unit gave away. The removal notes it before any
    /// capture can hold that revision, so the writer reads the note once it stored the capture. The
    /// note asks for no save, so it wakes nobody. A settled claimant can release the guard before
    /// the regular offer.
    fn note_given_away(&self, revision: CheckpointRevision) {
        self.requested_saves.send_if_modified(|requested| {
            requested.gave_away = Some(revision);
            false
        });
    }

    /// Counts a change of which branches hold a row here and wakes its waiters. It is called once
    /// the changed membership is published, so a waiter that reads the new count, or that the
    /// announcement wakes, reads the change.
    fn announce_held_branches(&self) {
        self.held_branch_changes.announce();
    }
}

/// The changes of which branches hold a row in one materialized relay state, counted on this node
/// and announced once each is published.
///
/// The branch generation cannot serve for the count: a snapshot of a later owner run installs its
/// own generation, which may be lower, so a number seen before can return with other branches.
/// The count is this node's own and only grows, so two equal counts of one state describe the same
/// branches.
#[derive(Debug)]
struct HeldBranchChanges {
    count: AtomicU64,
    announced: Notify,
}

impl HeldBranchChanges {
    fn new() -> Self {
        Self {
            count: AtomicU64::new(0),
            announced: Notify::new(),
        }
    }

    fn count(&self) -> u64 {
        self.count.load(Ordering::SeqCst)
    }

    /// Counts one published change, then wakes the waiters registered before the count advanced.
    fn announce(&self) {
        self.count.checked_advance(
            "one process cannot publish 2^64 changes of which branches hold a row in one relay",
        );
        self.announced.notify_waiters();
    }

    /// Resolves once a change was counted after `seen`, at once when one already was.
    ///
    /// The announcement is registered before the count is read again. A change counted before
    /// that read is in the count it reads, and one counted after it wakes the registration, which
    /// the announcement reaches because it notifies after it counts.
    async fn since(&self, seen: u64) {
        loop {
            nervix_primitives::task::consume_budget().await;
            let announced = self.announced.notified();
            if self.count() != seen {
                return;
            }
            announced.await;
        }
    }
}

/// Advancing a counter that cannot wrap without the process having outlived the universe. The
/// bound is stated at every call rather than being assumed by a bare addition.
trait CheckedAdvance {
    fn checked_advance(&self, reason: &'static str);
}

impl CheckedAdvance for AtomicU64 {
    fn checked_advance(&self, reason: &'static str) {
        use meticulous::OptionExt as _;

        let mut current = self.load(Ordering::SeqCst);
        loop {
            let next = current.checked_add(1).assured(reason);
            match self.compare_exchange_weak(current, next, Ordering::SeqCst, Ordering::SeqCst) {
                Ok(_) => return,
                Err(observed) => current = observed,
            }
        }
    }
}

impl MaterializedRelaySnapshotInstaller {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "running branches read or advance the retained materialized assignment"
        )
    )]
    pub(super) fn read(&self) -> &MaterializedRelayStateRead {
        &self.read
    }

    /// Replace this state with a restored snapshot, or refuse it.
    ///
    /// Decoding already happened. Captures serialize with this publication; point readers may
    /// finish a borrowed row or observe absence while the preceding members end. A snapshot from
    /// an earlier branch lifecycle is refused, so eviction cannot be undone by a preceding capture.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the retained materialized assignment serializes snapshot publication",
            key = "materialized state assignment and sealed revision",
            bound = "one assignment builds or installs one monotonically selected sealed \
                     generation"
        )
    )]
    pub(super) fn install(
        &self,
        restored: RestoredMaterializedSnapshot,
    ) -> error_stack::Result<(), RuntimeStateOperationError> {
        let installation = self.read.state.assignment.authorize_exclusive(
            self.assignment,
            StateCapability::InstallSnapshot,
            || {
                let installed_revision = self.read.state.current_lsm.current();
                let installed_lineage = nervix_models::CheckpointLineage::new(self.read.state.installed_lineage.load(Ordering::SeqCst));
                if nervix_models::CheckpointRevision::new(restored.lineage, restored.revision)
                    < nervix_models::CheckpointRevision::new(installed_lineage, installed_revision) {
                    return Err(Report::new(
                        RuntimeStateOperationError::MaterializedSnapshotRevision {
                            received: restored.revision,
                            current: installed_revision,
                        },
                    ));
                }
                let installed_branch_generation =
                    self.read.state.branch_generation.load(Ordering::SeqCst);
                if restored.lineage == installed_lineage && restored.branch_generation < installed_branch_generation {
                    return Err(Report::new(
                        RuntimeStateOperationError::MaterializedSnapshotBranchGeneration {
                            received: restored.branch_generation,
                            current: installed_branch_generation,
                        },
                    ));
                }
                // Within one owner run a branch generation names one set of branches, so only a
                // snapshot of another generation or of another run may hold other branches than
                // the one it replaces.
                let held_branches_changed = restored.lineage != installed_lineage
                    || restored.branch_generation != installed_branch_generation;
                let state = &self.read.state;
                state.claim_restored_buffers(&restored);
                #[cfg_attr(nervix_lint, expect(nervix::branch_inversion, reason = "a restored unit installs its materialized records together; move the relay's state to its branches in https://app.clickup.com/t/86bd1z3bd"))]
                let mut entries = MaterializedBranches::default();
                for record in restored.records {
                    let branch = MaterializedBranchRecord::new(
                        record.row,
                        record.standing,
                        &record.branch,
                        state.held_state.as_ref(),
                    );
                    entries.insert(record.branch, branch.published);
                }
                for published in self.read.state.publications.entries.load().values() {
                    published.store(None);
                }
                self.read.state.publications.entries.store(StdArc::new(entries));
                self.read.state.branch_generation.store(restored.branch_generation, Ordering::SeqCst);
                self.read.state.installed_lineage.store(restored.lineage.raft_index(), Ordering::SeqCst);
                self.read.state.current_lsm.adopt(restored.revision);
                *self.read.state.sealed.lock() = None;
                Ok(held_branches_changed)
            },
        );
        let held_branches_changed =
            installation.change_context(RuntimeStateOperationError::Authority)??;
        if held_branches_changed {
            self.read.state.announce_held_branches();
        }
        Ok(())
    }
}

impl MaterializedRelayStatePersistence {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "running branches read or advance the retained materialized assignment"
        )
    )]
    pub(super) fn read(&self) -> &MaterializedRelayStateRead {
        &self.read
    }

    /// Whether this state holds a revision it has not persisted yet.
    pub(super) fn is_dirty(&self) -> bool {
        self.held_revision() > self.last_persisted_revision()
    }

    /// The revision a save of this state writes now: how far the rows it holds have come in the
    /// owner run that applied them.
    fn held_revision(&self) -> nervix_models::CheckpointRevision {
        let state = &self.read.state;
        state.assignment.serialize_with(|binding| {
            nervix_models::CheckpointRevision::new(
                state.held_run(binding),
                state.current_lsm.current(),
            )
        })
    }

    pub(super) fn last_persisted_revision(&self) -> nervix_models::CheckpointRevision {
        self.read.last_persisted_revision()
    }

    /// The saves something asks for ahead of the writer's interval.
    pub(super) fn requested_saves(&self) -> RequestedSaves {
        RequestedSaves {
            read: self.read.clone(),
            requested: self.read.state.requested_saves.subscribe(),
        }
    }

    /// Whether something waits for the state's replicas to be offered what this node stored, and
    /// they would hear of no row the unit gave away with it.
    pub(super) fn offer_is_requested(&self) -> bool {
        let state = &self.read.state;
        let requested = *state.requested_saves.borrow();
        let saved = *state.saves.borrow();
        requested.wants_offer_beyond(saved)
    }

    /// Records that this node stored `revision`. `rows` is the owner history that numbered the
    /// rows, read before they were captured: were it read later, a snapshot of another history
    /// installed meanwhile would pass for stored.
    pub(super) fn record_persisted(&self, revision: CheckpointRevision, rows: CheckpointLineage) {
        let stored = SavedRevision { rows, revision };
        self.read
            .state
            .saves
            .send_modify(|saves| saves.stored = stored);
    }

    /// The newest revision this node stored, unless the state's replicas were offered it already.
    pub(super) fn unoffered_lsm(&self) -> Option<u64> {
        let saves = *self.read.state.saves.borrow();
        (saves.stored.revision > saves.offered.revision).then_some(saves.stored.revision.lsm)
    }

    /// Records that the state's replicas were offered the newest revision this node stored.
    pub(super) fn record_offered(&self) {
        self.read
            .state
            .saves
            .send_modify(|saves| saves.offered = saves.stored);
    }
}

/// What a unit waits to see saved of its materialized state, ahead of the regular saves, as
/// revisions in the history that numbers the rows.
#[derive(Debug, Clone, Copy)]
struct RequestedRevisions {
    /// The newest revision something waits to see stored on this node.
    stored: CheckpointRevision,
    /// The newest revision something waits to see offered to the state's replicas.
    offered: CheckpointRevision,
    /// The newest revision that removed a row the unit gave away, once one did. The state's
    /// replicas hear of it with the regular save or after the claimant's replicas confirm their
    /// copy: until then a holder replica can keep the last recoverable copy of the row.
    gave_away: Option<CheckpointRevision>,
}

impl RequestedRevisions {
    /// Nothing beyond `revision`, which the state begins with.
    fn up_to(revision: CheckpointRevision) -> Self {
        Self {
            stored: revision,
            offered: revision,
            gave_away: None,
        }
    }

    /// Whether something waits for more than `saved`, and a save ahead of the regular one can serve
    /// it.
    fn wants_save_beyond(self, saved: SaveProgress) -> bool {
        !saved.stored.covers(self.stored) || self.wants_offer_beyond(saved)
    }

    /// Whether something waits for the replicas to be offered more than `saved` says they were, and
    /// they would hear of no row the unit gave away with it.
    fn wants_offer_beyond(self, saved: SaveProgress) -> bool {
        if saved.offered.covers(self.offered) {
            return false;
        }
        match self.gave_away {
            Some(removed) => saved.offered.covers(removed),
            None => true,
        }
    }
}

/// Raises `newest` to `revision` and returns whether that is newer than what it was.
fn raise(newest: &mut CheckpointRevision, revision: CheckpointRevision) -> bool {
    if revision <= *newest {
        return false;
    }
    *newest = revision;
    true
}

/// The saves of one materialized state that something waits for, as its checkpoint writer takes
/// them.
pub(super) struct RequestedSaves {
    read: MaterializedRelayStateRead,
    requested: watch::Receiver<RequestedRevisions>,
}

impl RequestedSaves {
    /// Waits until a save is asked for that no save has served yet. A request the writer's last
    /// save already covered asks for nothing more.
    pub(super) async fn next(&mut self) {
        loop {
            nervix_primitives::task::consume_budget().await;
            self.requested
                .changed()
                .await
                .assured("the state this handle reads keeps the sender of its requests");
            let requested = *self.requested.borrow_and_update();
            let saved = *self.read.state.saves.borrow();
            if requested.wants_save_beyond(saved) {
                return;
            }
        }
    }
}

impl MaterializedPublications {
    fn measure_memory(&self, memory: &mut super::state_memory::StateMemoryMeasure) {
        let header =
            crate::std_collection_memory::std_shared_allocation_bytes::<ResidentMaterializedRow>()
                .assured("a resident row header fits in memory");
        let header = super::state_memory::slots::<u8>(header);
        let mut batches = ahash::HashSet::default();
        for (key, entry) in self.entries.load().iter() {
            if let Some(record) = entry.load_full() {
                memory.add_private(materialized_identity_bytes(key) + header);
                let batch = record.row.batch();
                if batches.insert(Arc::as_ptr(batch)) {
                    memory.include_input(batch);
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
#[path = "materialized_state_tests.rs"]
mod tests;
