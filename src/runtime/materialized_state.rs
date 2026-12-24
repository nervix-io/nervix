//! Branch-owned materialized relay rows and immutable snapshot generations.
//!
//! Layer: data plane.
//! - **Owns.** Exclusive branch records and immutable row and membership publications,
//!   assignment-fenced installation, exact branch-generation capture and sealed artifact retention.
//! - **Depends on.** Typed placements, assignment fences, Arrow row views, codecs, admission and the
//!   state store that saves a captured generation.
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
use nervix_models::{CheckpointLineage, CheckpointRevision, ClusterNodeName};
use nervix_primitives::{
    publication::{ArcSwap, ArcSwapOption},
    sync::{
        Arc, Notify, StdArc,
        atomic::{AtomicU64, Ordering},
        watch,
    },
};
use nervix_staging_room::KeptRoom;

use super::{
    BranchKey, CopySelection, RuntimePersistenceError, RuntimeStateOperationError,
    RuntimeStatePlacement, RuntimeStateStore, StateAssignmentAuthority, StateAssignmentToken,
    StateCapability, StateReplicationRoles,
    lsm_sequence::LsmSequence,
    materialized_snapshot::{
        ContainerParts, LaidOutGeneration, MaterializedGeneration, MaterializedGenerationRecord,
        MaterializedSnapshotError, RestoredMaterializedSnapshot, SealedMaterializedSnapshot,
        SealedSnapshotDescriptor,
    },
    snapshot_staging::{
        LaidOutCheckpoint, SnapshotStaging, StagedArtifact, StagedDestination,
        StagedSnapshotWriter, StagingReservation,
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
    /// What a partition transition did with the record since this owner began, for the few records
    /// one moved. It ends with the record or with its owner.
    moved: Option<Box<RecordMove>>,
}

/// What a partition transition did with one record that its unit still keeps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RecordMove {
    /// The unit released the record to the unit that claims its key, whose copy is the branch's
    /// record from then on. This copy stays until that unit has stored its own.
    Released,
    /// The unit claimed the record from another one.
    Claimed {
        origin: ClaimOrigin,
        /// Whether the holder forgot its copy. Until then a reader that finds no record here still
        /// finds that one.
        forgotten: bool,
    },
}

#[derive(Debug)]
struct ResidentMaterializedRow {
    row: RuntimeRow,
    identity: Option<Arc<nervix_execution::HeldBytes>>,
    _private: Option<nervix_execution::HeldBytes>,
}

impl ResidentMaterializedRow {
    fn new(
        row: RuntimeRow,
        identity: Option<Arc<nervix_execution::HeldBytes>>,
        line: Option<&nervix_execution::HeldLine>,
    ) -> StdArc<Self> {
        let size = crate::std_collection_memory::std_shared_allocation_bytes::<Self>()
            .assured("a resident row header fits in memory");
        let private = line.map(|line| line.hold(super::state_memory::slots::<u8>(size)));
        StdArc::new(Self {
            row,
            identity,
            _private: private,
        })
    }
}

impl MaterializedBranchRecord {
    fn new(
        record: RuntimeRow,
        key: &Option<BranchKey>,
        line: Option<&nervix_execution::HeldLine>,
    ) -> Self {
        let identity = line.map(|line| Arc::new(line.hold(materialized_identity_bytes(key))));
        let record = ResidentMaterializedRow::new(record, identity, line);
        Self {
            published: Arc::new(ArcSwapOption::from(Some(record.clone()))),
            record,
            moved: None,
        }
    }

    fn replace(&mut self, record: RuntimeRow, line: Option<&nervix_execution::HeldLine>) -> bool {
        if !record.metadata().is_newer_than(self.record.row.metadata()) {
            return false;
        }
        self.record = ResidentMaterializedRow::new(record, self.record.identity.clone(), line);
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
    inspection_instance: u64,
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
    /// The highest ownership fence whose snapshot has been installed here. A snapshot sealed under
    /// an assignment the owner has already left behind arrives stale, and installing it would undo
    /// what the current assignment published.
    installed_fence: AtomicU64,
    /// The owner history that numbers the rows held here: the one whose snapshot was restored or
    /// installed last. An owner that goes on in a later history keeps numbering on in this one.
    installed_lineage: AtomicU64,
    current_lsm: LsmSequence,
    /// How far this node has saved the state, which only its checkpoint writer raises. Each raise
    /// wakes the unit's moves: a claimed row's holder is asked to forget the row once the state's
    /// replicas were offered a revision with it, and a row given away counts as forgotten once this
    /// node has stored a revision without it.
    saves: watch::Sender<SaveProgress>,
    /// The newest revision something waits to see stored, in the history that numbers the rows,
    /// which this state's checkpoint writer saves at once instead of at its next interval.
    requested_save: watch::Sender<CheckpointRevision>,
    /// Counts and announces, once it is published, each change of which branches hold a row here:
    /// a branch's first row, its removal, a rebound origin or an installed snapshot of another
    /// branch generation or owner run. A message that `REQUIRED WAIT` parks for a row of this unit
    /// waits for it, so a newer row of a branch that already holds one wakes nobody and costs
    /// nothing. A branch's first row still wakes the messages parked for this unit's other
    /// branches, until each branch keeps its row in its own part and the wake moves there with it:
    /// <https://app.clickup.com/t/86bd1z3bd>.
    held_branch_changes: HeldBranchChanges,
    /// The generation saved or described last here, retained so that a requester already holding
    /// this revision, or a second requester arriving for it, is answered without scanning or
    /// encoding the state again. Exactly one generation is retained, so no build pins unbounded
    /// history, and its file only for as long as nobody waits for the staging room it takes; a
    /// reader that took a copy keeps its own charge until it releases it.
    offered: nervix_primitives::sync::blocking::Mutex<Option<OfferedGeneration>>,
    /// Admits one snapshot build per placement. Requesters that arrive while a build is running
    /// wait for its result instead of starting a second scan of the same state. A build never
    /// waits for staging room, so nobody waits for that behind it.
    build: nervix_primitives::sync::Mutex<()>,
    /// What each replica reported holding and the offer of the newest snapshot to them while this
    /// node originates the state, and the owner's announcements while it replicates it.
    replication: CheckpointReplication,
}

/// The generation of one unit that was saved or described last, for the next node that needs it.
#[derive(Debug)]
struct OfferedGeneration {
    descriptor: SealedSnapshotDescriptor,
    contents: OfferedContents,
}

/// Where the bytes of an offered generation are.
#[derive(Debug)]
enum OfferedContents {
    /// In their file, which the staging area takes back as soon as someone needs its room.
    File(KeptRoom<Arc<StagedArtifact>>),
    /// Still in the captured rows, which encode to the same bytes every time. The staging area had
    /// no room for a file when another node asked for them.
    Rows(LaidOutGeneration),
}

impl OfferedGeneration {
    fn revision(&self) -> CheckpointRevision {
        CheckpointRevision::new(self.descriptor.lineage, self.descriptor.revision)
    }
}

/// What the offered generation answers without another build, while it is the current one.
enum OfferAnswer {
    /// The requester already holds this revision.
    Current,
    /// The requester needs this generation.
    Newer {
        descriptor: SealedSnapshotDescriptor,
        /// Its file, where it has one.
        file: Option<Arc<StagedArtifact>>,
    },
}

/// What a save of a relay's rows is written from.
enum PreparedSave {
    /// The store already holds this revision.
    Current,
    /// The file the generation was sealed into.
    File(SealedMaterializedSnapshot),
    /// The captured rows. The staging area had no room for a file.
    Rows(LaidOutGeneration),
}

/// Captured rows as one save of them is written, for as long as the assignment they were captured
/// under holds.
struct OwnedRows<'s> {
    relay: &'s MaterializedRelayStateRead,
    rows: &'s LaidOutGeneration,
}

/// The bytes of one described generation, for the node that takes them.
#[derive(Debug)]
pub(super) struct OfferedBytes {
    pub(super) length: u64,
    pub(super) source: OfferedSource,
}

/// Where a node that takes an offered generation is given its bytes from.
#[derive(Debug)]
pub(super) enum OfferedSource {
    /// Their file.
    File(Arc<StagedArtifact>),
    /// The captured rows, encoded again while they are taken.
    Rows(Box<ContainerParts>),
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
        inspection_instance: u64,
        placement: RuntimeStatePlacement,
        schema: StdArc<arrow_schema::Schema>,
        restored: RestoredMaterializedSnapshot,
    ) -> Self {
        Self::new(inspection_instance, placement, schema).install_restored(restored)
    }

    pub(super) fn restored_counted(
        inspection_instance: u64,
        placement: RuntimeStatePlacement,
        schema: StdArc<arrow_schema::Schema>,
        restored: RestoredMaterializedSnapshot,
        runtime: &super::Runtime,
    ) -> Self {
        Self::new(inspection_instance, placement, schema)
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
            .installed_fence
            .store(restored.fence, Ordering::SeqCst);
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
        inspection_instance: u64,
        placement: RuntimeStatePlacement,
        schema: StdArc<arrow_schema::Schema>,
        runtime: &super::Runtime,
    ) -> Self {
        Self::new(inspection_instance, placement, schema).account(runtime)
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
        inspection_instance: u64,
        placement: RuntimeStatePlacement,
        schema: StdArc<arrow_schema::Schema>,
    ) -> Self {
        let nothing = CheckpointRevision::new(CheckpointLineage::new(0), 0);
        Self {
            inspection_instance,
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
            installed_fence: AtomicU64::new(0),
            installed_lineage: AtomicU64::new(nothing.lineage.raft_index()),
            current_lsm: LsmSequence::restored(nothing.lsm),
            saves: watch::Sender::new(SaveProgress::restored(nothing)),
            requested_save: watch::Sender::new(nothing),
            held_branch_changes: HeldBranchChanges::new(),
            offered: nervix_primitives::sync::blocking::Mutex::new(None),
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

    pub(super) fn bind(
        state: &Arc<Self>,
        roles: StateReplicationRoles,
        local_node: Option<&ClusterNodeName>,
        parallelism: usize,
    ) -> MaterializedRelayStateAssignment {
        let binding = state.assignment.rebind(roles, local_node, parallelism);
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
                            moved: None,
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
    pub(super) fn inspection_instance(&self) -> u64 {
        self.state.inspection_instance
    }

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
            instance: self.state.inspection_instance,
            changes: self.held_branch_changes(),
        }
    }

    pub(super) fn primary_node(&self) -> Option<ClusterNodeName> {
        self.state.assignment.roles().primary_node.clone()
    }

    /// Take one immutable generation of this state: its records, the revision they stand at, the
    /// assignment that owns them, and the branch lifecycle they belong to.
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
            .serialize_with(|binding| self.capture_generation(binding.fence()))
    }

    /// How many records this state holds now: the row views capturing it copies.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            observer,
            reason = "operator inspection counts the row views it is about to admit"
        )
    )]
    pub(super) fn inspection_records(&self) -> usize {
        self.state.publications.entries.load().len()
    }

    /// Capture the shared row views an operator inspects into `charge`, memory the inspection
    /// admitted for [`Self::inspection_records`] of them, and give that charge back with them.
    /// Records added since they were counted grow the charge as the inspection requires: drawn
    /// from the inspection's allowance, a share without room for them runs it again within a
    /// larger one.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            observer,
            reason = "operator inspection captures admitted shared row views"
        )
    )]
    pub(super) fn capture_for_inspection(
        &self,
        charge: Reservation,
    ) -> Result<(MaterializedGeneration, Reservation), Report<MaterializedSnapshotError>> {
        self.state.assignment.serialize_with(|binding| {
            let records = self.state.publications.entries.load().len();
            let bytes = records
                .checked_mul(std::mem::size_of::<MaterializedGenerationRecord>())
                .ok_or_else(|| {
                    Report::new(MaterializedSnapshotError::MetadataAddressability { records })
                })?;
            let bytes = u64::try_from(bytes).map_err(|_| {
                Report::new(MaterializedSnapshotError::MetadataAddressability { records })
            })?;
            let mut charge = charge;
            charge
                .grow_to(bytes.max(1))
                .change_context(MaterializedSnapshotError::Admission)?;
            Ok((self.capture_generation(binding.fence()), charge))
        })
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
        self.state.assignment.serialize_with(|binding| {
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
            if bytes > executor.memory(MemoryClass::Relay).capacity_bytes {
                return Err(Report::new(MaterializedSnapshotError::MetadataTooLarge));
            }
            let charge = executor
                .try_reserve(MemoryClass::Bulk, bytes.max(1))
                .map_err(|error| error.change_context(MaterializedSnapshotError::Admission))?;
            Ok((self.capture_generation(binding.fence()), charge))
        })
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "snapshot callers hold the assignment barrier while sharing branch row views"
        )
    )]
    fn capture_generation(&self, fence: u64) -> MaterializedGeneration {
        let revision = self.state.current_lsm.current();
        let branch_generation = self.state.branch_generation.load(Ordering::SeqCst);
        let entries = self.state.publications.entries.load();
        let mut records = Vec::with_capacity(entries.len());
        for (branch, published) in entries.iter() {
            if let Some(row) = published.load_full() {
                records.push(MaterializedGenerationRecord {
                    branch: branch.clone(),
                    row: row.row.clone(),
                    _identity: row.identity.clone(),
                });
            }
        }
        records.sort_unstable_by(|left, right| {
            BranchKey::canonical_order(&left.branch, &right.branch)
        });
        MaterializedGeneration::new(
            revision,
            fence,
            branch_generation,
            self.state.schema.clone(),
            records,
        )
        .account(
            self.state.held_state.as_ref(),
            self.state.observations.as_ref(),
        )
    }

    /// Saves a generation of this state that is newer than `after_revision` as the checkpoint of its
    /// placement in `store`, and answers its revision once it is on stable storage. Answers nothing
    /// when `after_revision` is already the current one. The placement keeps the checkpoint it
    /// selects where `when` says so.
    ///
    /// A save never waits for staging room, because a stop, a planned move and every other change
    /// of this node wait for the save. Without room for a file, the rows are encoded straight into
    /// the store, and they are kept for no other node.
    pub(super) async fn save_after(
        &self,
        store: &Arc<RuntimeStateStore>,
        executor: &Executor,
        staging: &SnapshotStaging,
        after_revision: Option<CheckpointRevision>,
        when: CopySelection,
    ) -> Result<Option<CheckpointRevision>, Report<RuntimePersistenceError>> {
        let placement = &self.state.placement;
        let lineage = placement.checkpoint_lineage.current();
        let prepared = self
            .prepare_save(executor, staging, after_revision, lineage)
            .await
            .change_context(RuntimePersistenceError::EncodeState)?;
        match prepared {
            PreparedSave::Current => Ok(None),
            PreparedSave::File(sealed) => {
                let revision = CheckpointRevision::new(lineage, sealed.descriptor.revision);
                store
                    .publish_checkpoint_artifact(placement, revision, sealed.artifact, when)
                    .await?;
                Ok(Some(revision))
            }
            PreparedSave::Rows(rows) => {
                let revision = CheckpointRevision::new(lineage, rows.generation().revision());
                let owned = OwnedRows {
                    relay: self,
                    rows: &rows,
                };
                RuntimeStateStore::save_in_chunks(
                    store, placement, revision, &owned, when, executor,
                )
                .await?;
                Ok(Some(revision))
            }
        }
    }

    /// Captures a generation newer than `after_revision` for a save, and seals it into a file while
    /// the staging area has room for one.
    ///
    /// One build runs per placement: a save arriving while another build is in flight waits for it
    /// and takes its file when it covers the same revision. A store that is already current causes
    /// no scan of the entries and no encoding at all.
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
    async fn prepare_save(
        &self,
        executor: &Executor,
        staging: &SnapshotStaging,
        after_revision: Option<CheckpointRevision>,
        lineage: CheckpointLineage,
    ) -> Result<PreparedSave, Report<MaterializedSnapshotError>> {
        if let Some(prepared) = self.saved_after(after_revision, lineage) {
            return Ok(prepared);
        }
        let _build = self.state.build.lock().await;
        // A build that finished while this save waited may already answer it.
        if let Some(prepared) = self.saved_after(after_revision, lineage) {
            return Ok(prepared);
        }
        let Some(rows) = self.lay_out_after(executor, after_revision, lineage)? else {
            return Ok(PreparedSave::Current);
        };
        let Some(room) = staging.spare(rows.bound()) else {
            self.end_offer_of_rows();
            return Ok(PreparedSave::Rows(rows));
        };
        let sealed = self.seal_captured(&rows, room, lineage, executor).await?;
        Ok(PreparedSave::File(sealed))
    }

    /// Captures the current generation and lays it out, or answers nothing when `after_revision` is
    /// already the current one.
    fn lay_out_after(
        &self,
        executor: &Executor,
        after_revision: Option<CheckpointRevision>,
        lineage: CheckpointLineage,
    ) -> Result<Option<LaidOutGeneration>, Report<MaterializedSnapshotError>> {
        let generation = self.capture();
        let current = CheckpointRevision::new(lineage, generation.revision());
        if after_revision.is_some_and(|after| current <= after) {
            return Ok(None);
        }
        LaidOutGeneration::of(generation, executor).map(Some)
    }

    /// The file a save of a generation newer than `after_revision` goes through, for a test that
    /// reads it.
    #[cfg(test)]
    pub(super) async fn seal_after(
        &self,
        executor: &Executor,
        staging: &SnapshotStaging,
        after_revision: Option<CheckpointRevision>,
    ) -> Result<Option<SealedMaterializedSnapshot>, Report<MaterializedSnapshotError>> {
        let lineage = self.state.placement.checkpoint_lineage.current();
        let prepared = self
            .prepare_save(executor, staging, after_revision, lineage)
            .await?;
        match prepared {
            PreparedSave::Current => Ok(None),
            PreparedSave::File(sealed) => Ok(Some(sealed)),
            PreparedSave::Rows(_) => Err(Report::new(MaterializedSnapshotError::Execution)
                .attach("the test's staging area has no room for the file")),
        }
    }

    /// Seals `rows` into a file in `room`, and offers it to the next node that needs it.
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
    async fn seal_captured(
        &self,
        rows: &LaidOutGeneration,
        room: StagingReservation,
        lineage: CheckpointLineage,
        executor: &Executor,
    ) -> Result<SealedMaterializedSnapshot, Report<MaterializedSnapshotError>> {
        let mut sealed = rows.seal_into(room, executor).await?;
        sealed.descriptor.lineage = lineage;
        self.still_owned(rows.generation())?;
        let copy = sealed.artifact.clone();
        self.offer(OfferedGeneration {
            descriptor: sealed.descriptor,
            contents: OfferedContents::File(sealed.artifact.keep(copy)),
        });
        Ok(sealed)
    }

    /// Encoding runs outside the barrier, so the assignment that authorized a capture may have been
    /// superseded while it ran. Serving that generation would present state this node no longer
    /// owns as current.
    fn still_owned(
        &self,
        generation: &MaterializedGeneration,
    ) -> Result<(), Report<MaterializedSnapshotError>> {
        let fence = self.state.assignment.current_binding().fence();
        if fence != generation.fence() {
            return Err(Report::new(MaterializedSnapshotError::OwnershipChanged {
                captured: generation.fence(),
                current: fence,
            }));
        }
        Ok(())
    }

    /// Offers `generation` in place of the one offered before.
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
    fn offer(&self, generation: OfferedGeneration) {
        let previous = self.state.offered.lock().replace(generation);
        // The file of the previous one may end here, which no reader of the offer waits for.
        drop(previous);
    }

    /// Lets go of the rows offered without a file, once this state has a newer generation. They keep
    /// every row alive that was replaced since. A node that still comes for them describes the state
    /// anew, as it does once a newer file replaced the one it was described.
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
    fn end_offer_of_rows(&self) {
        let current = self.state.current_lsm.current();
        let ended = self.state.offered.lock().take_if(|offered| {
            matches!(offered.contents, OfferedContents::Rows(_))
                && offered.descriptor.revision != current
        });
        // The replaced rows are freed here, which no reader of the offer waits for.
        drop(ended);
    }

    /// Describes a generation of this state that is newer than `after_revision` to another node, or
    /// reports that it already holds the current one.
    ///
    /// The other node waits for this answer, so nothing here waits for staging room: two nodes that
    /// read each other's state could otherwise wait for each other for ever. A generation whose
    /// file finds no room is encoded once without being kept, for its length and digest, and its
    /// rows stay at hand for whoever comes for its bytes.
    pub(super) async fn describe_after(
        &self,
        executor: &Executor,
        staging: &SnapshotStaging,
        after_revision: Option<CheckpointRevision>,
    ) -> Result<Option<SealedSnapshotDescriptor>, Report<MaterializedSnapshotError>> {
        self.describe_in_line(
            executor,
            staging,
            after_revision,
            self.state.placement.checkpoint_lineage.current(),
        )
        .await
    }

    /// Describes what a replica installed here as [`Self::describe_after`] describes what this node
    /// owns.
    pub(super) async fn describe_after_installed(
        &self,
        executor: &Executor,
        staging: &SnapshotStaging,
        after_revision: Option<CheckpointRevision>,
    ) -> Result<Option<SealedSnapshotDescriptor>, Report<MaterializedSnapshotError>> {
        self.describe_in_line(
            executor,
            staging,
            after_revision,
            self.current_revision().lineage,
        )
        .await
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
    async fn describe_in_line(
        &self,
        executor: &Executor,
        staging: &SnapshotStaging,
        after_revision: Option<CheckpointRevision>,
        lineage: CheckpointLineage,
    ) -> Result<Option<SealedSnapshotDescriptor>, Report<MaterializedSnapshotError>> {
        match self.offer_after(after_revision, lineage) {
            Some(OfferAnswer::Current) => return Ok(None),
            Some(OfferAnswer::Newer { descriptor, .. }) => return Ok(Some(descriptor)),
            None => {}
        }
        let _build = self.state.build.lock().await;
        // A build that finished while this requester waited may already answer it.
        match self.offer_after(after_revision, lineage) {
            Some(OfferAnswer::Current) => return Ok(None),
            Some(OfferAnswer::Newer { descriptor, .. }) => return Ok(Some(descriptor)),
            None => {}
        }
        let Some(rows) = self.lay_out_after(executor, after_revision, lineage)? else {
            return Ok(None);
        };
        if let Some(room) = staging.spare(rows.bound()) {
            let sealed = self.seal_captured(&rows, room, lineage, executor).await?;
            return Ok(Some(sealed.descriptor));
        }
        let mut descriptor = rows.measure(executor).await?;
        descriptor.lineage = lineage;
        self.still_owned(rows.generation())?;
        self.offer(OfferedGeneration {
            descriptor,
            contents: OfferedContents::Rows(rows),
        });
        Ok(Some(descriptor))
    }

    /// The bytes of the generation this unit described at `revision`, or nothing once it has moved
    /// on from that generation.
    ///
    /// A transfer names the revision it was described, so an owner that has moved on refuses
    /// instead of substituting a different generation under that description. Having given the
    /// generation's file up is no such move: the state is encoded once more, and stands in for the
    /// file when it makes exactly the bytes that were described.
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
    pub(super) async fn offered_at(
        &self,
        revision: CheckpointRevision,
        executor: &Executor,
    ) -> Result<Option<OfferedBytes>, Report<MaterializedSnapshotError>> {
        let described = match &*self.state.offered.lock() {
            Some(offered) if offered.revision() == revision => offered.descriptor,
            _ => return Ok(None),
        };
        if let Some(bytes) = self.offered_bytes(&described) {
            return Ok(Some(bytes));
        }
        let _build = self.state.build.lock().await;
        // Another transfer may have encoded the generation again while this one waited.
        if let Some(bytes) = self.offered_bytes(&described) {
            return Ok(Some(bytes));
        }
        let generation = self.capture();
        let unmoved = generation.revision() == described.revision
            && generation.fence() == described.fence
            && generation.branch_generation() == described.branch_generation;
        if !unmoved {
            return Ok(None);
        }
        let rows = LaidOutGeneration::of(generation, executor)?;
        let mut measured = rows.measure(executor).await?;
        measured.lineage = described.lineage;
        if measured != described {
            // A record that replaced its predecessor while the described rows were read stands in
            // one of the two captures only, and its revision follows.
            return Ok(None);
        }
        self.offer(OfferedGeneration {
            descriptor: described,
            contents: OfferedContents::Rows(rows),
        });
        Ok(self.offered_bytes(&described))
    }

    /// The bytes of `described`, while it is offered and its file, where it had one, still exists.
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
    fn offered_bytes(&self, described: &SealedSnapshotDescriptor) -> Option<OfferedBytes> {
        let offered = self.state.offered.lock();
        let offered = offered.as_ref()?;
        if offered.descriptor != *described {
            return None;
        }
        let source = match &offered.contents {
            OfferedContents::File(kept) => OfferedSource::File(kept.get()?),
            OfferedContents::Rows(rows) => OfferedSource::Rows(Box::new(rows.parts())),
        };
        Some(OfferedBytes {
            length: offered.descriptor.length,
            source,
        })
    }

    /// The file this unit still keeps of the generation it saved at `revision`.
    #[cfg(test)]
    pub(super) fn sealed_at(
        &self,
        revision: CheckpointRevision,
    ) -> Option<SealedMaterializedSnapshot> {
        let offered = self.state.offered.lock();
        let offered = offered.as_ref()?;
        if offered.revision() != revision {
            return None;
        }
        let OfferedContents::File(kept) = &offered.contents else {
            return None;
        };
        Some(SealedMaterializedSnapshot {
            descriptor: offered.descriptor,
            artifact: kept.get()?,
        })
    }

    /// What the file sealed last answers a save for `after_revision`, when it answers at all.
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
    fn saved_after(
        &self,
        after_revision: Option<CheckpointRevision>,
        lineage: CheckpointLineage,
    ) -> Option<PreparedSave> {
        match self.offer_after(after_revision, lineage)? {
            OfferAnswer::Current => Some(PreparedSave::Current),
            OfferAnswer::Newer { descriptor, file } => {
                Some(PreparedSave::File(SealedMaterializedSnapshot {
                    descriptor,
                    artifact: file?,
                }))
            }
        }
    }

    /// What the offered generation answers for `after_revision`, when it answers at all.
    ///
    /// It answers only while it is still the current revision. A retained generation older than
    /// the live state would report stale contents as current, so it is built again instead, and so
    /// is one whose file the staging area took back.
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
    fn offer_after(
        &self,
        after_revision: Option<CheckpointRevision>,
        lineage: CheckpointLineage,
    ) -> Option<OfferAnswer> {
        let revision = self.state.current_lsm.current();
        let fence = self.state.assignment.current_binding().fence();
        let offered = self.state.offered.lock();
        let offered = offered.as_ref()?;
        let descriptor = offered.descriptor;
        if descriptor.lineage != lineage
            || descriptor.revision != revision
            || descriptor.fence != fence
        {
            return None;
        }
        if after_revision.is_some_and(|after| offered.revision() <= after) {
            return Some(OfferAnswer::Current);
        }
        let file = match &offered.contents {
            OfferedContents::File(kept) => Some(kept.get()?),
            OfferedContents::Rows(_) => None,
        };
        Some(OfferAnswer::Newer { descriptor, file })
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
}

impl LaidOutCheckpoint for OwnedRows<'_> {
    type Error = MaterializedSnapshotError;

    fn bound(&self) -> u64 {
        self.rows.bound()
    }

    /// The rows are written in order.
    fn late_bytes(&self) -> u64 {
        0
    }

    /// The rows are encoded from the captured generation itself.
    fn working_bytes(&self) -> u64 {
        0
    }

    async fn write_into<D: StagedDestination>(
        &self,
        output: &mut StagedSnapshotWriter<D>,
        executor: &Executor,
    ) -> Result<(), Report<MaterializedSnapshotError>> {
        self.rows.parts().write_into(output, executor).await?;
        self.relay.still_owned(self.rows.generation())
    }
}

impl MaterializedRelayStateOriginator {
    /// Asks this state's checkpoint writer to save `revision` now, because something waits to see
    /// it persisted. Everything asked for before a save starts shares that save.
    pub(super) fn request_save(&self, revision: u64) {
        let state = &self.read.state;
        let awaited = CheckpointRevision::new(self.read.rows_lineage(), revision);
        state.requested_save.send_if_modified(|requested| {
            if awaited <= *requested {
                return false;
            }
            *requested = awaited;
            true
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
                let Some((previous, branch)) = self.branches.remove_entry(key) else {
                    return false;
                };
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
                let branch = MaterializedBranchRecord::new(record, key, state.held_state.as_ref());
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
                Some(state.advance_revision())
            },
        )?;
        if removed.is_some() {
            state.announce_held_branches();
        }
        Ok(removed)
    }

    /// What a partition transition did with the record this unit keeps for `key`.
    pub(super) fn record_move(&self, key: &Option<BranchKey>) -> Option<RecordMove> {
        self.branches.get(key)?.moved.as_deref().copied()
    }

    /// Notes what a partition transition did with the record this unit keeps for `key`. A branch
    /// without a record has nothing to note.
    pub(super) fn note_move(&mut self, key: &Option<BranchKey>, moved: RecordMove) {
        if let Some(branch) = self.branches.get_mut(key) {
            branch.moved = Some(Box::new(moved));
        }
    }

    /// Notes that `holder` forgot its copy of the record this unit claimed for `key` from it.
    pub(super) fn note_forgotten(&mut self, key: &Option<BranchKey>, holder: nervix_models::Unit) {
        if let Some(branch) = self.branches.get_mut(key)
            && let Some(moved) = branch.moved.as_deref_mut()
            && let RecordMove::Claimed { origin, forgotten } = moved
            && origin.holder == holder
        {
            *forgotten = true;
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
                let installed_fence = self.read.state.installed_fence.load(Ordering::SeqCst);
                if restored.lineage == installed_lineage && restored.fence < installed_fence {
                    return Err(Report::new(
                        RuntimeStateOperationError::MaterializedSnapshotFence {
                            received: restored.fence,
                            current: installed_fence,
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
                    let branch = MaterializedBranchRecord::new(record.row, &record.branch, state.held_state.as_ref());
                    entries.insert(record.branch, branch.published);
                }
                for published in self.read.state.publications.entries.load().values() {
                    published.store(None);
                }
                self.read.state.publications.entries.store(StdArc::new(entries));
                self.read.state.branch_generation.store(restored.branch_generation, Ordering::SeqCst);
                self.read.state.installed_fence.store(restored.fence, Ordering::SeqCst);
                self.read.state.installed_lineage.store(restored.lineage.raft_index(), Ordering::SeqCst);
                self.read.state.current_lsm.adopt(restored.revision);
                *self.read.state.offered.lock() = None;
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
        nervix_models::CheckpointRevision::new(
            self.read.placement().checkpoint_lineage.current(),
            self.read.state.current_lsm.current(),
        ) > self.last_persisted_revision()
    }

    pub(super) fn last_persisted_revision(&self) -> nervix_models::CheckpointRevision {
        self.read.last_persisted_revision()
    }

    /// The saves something asks for ahead of the writer's interval.
    pub(super) fn requested_saves(&self) -> RequestedSaves {
        RequestedSaves {
            read: self.read.clone(),
            requested: self.read.state.requested_save.subscribe(),
        }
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

/// The saves of one materialized state that something waits for, as its checkpoint writer takes
/// them.
pub(super) struct RequestedSaves {
    read: MaterializedRelayStateRead,
    requested: watch::Receiver<CheckpointRevision>,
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
            let stored = self.read.state.saves.borrow().stored;
            if !stored.covers(requested) {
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
mod tests {
    use futures_util::FutureExt as _;
    use nervix_models::{DomainName, ModelKind, ModelName, RelayName};

    use super::{
        super::{
            Runtime,
            materialized_snapshot::{RelayContainerSource, SealedSource},
        },
        *,
    };
    use crate::runtime_schema::{RuntimeValue, test_runtime_row};

    fn test_placement(relay: &str) -> RuntimeStatePlacement {
        RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: DomainName::parse("default")
                .assured("the test domain name satisfies the domain grammar"),
            state: super::super::RuntimeState::MaterializedRelay {
                schema: nervix_models::SchemaFingerprint::from_digest([7; 32]),
            },
            kind: ModelKind::Relay,
            identifier: ModelName::from(
                &RelayName::parse(relay).assured("the test relay name satisfies the relay grammar"),
            ),
            unit: nervix_models::Unit::SINGLE,
            branch_key: None,
        }
    }

    fn timestamped_row(value: i64) -> RuntimeRow {
        let row = test_runtime_row([("value".into(), RuntimeValue::I64(value))]);
        RuntimeRow::new(
            Arc::new(row.one_row_batch()),
            0,
            crate::runtime_schema::RuntimeRecordMetadata::from_remote(
                nervix_models::RemoteRuntimeRecordMetadata {
                    ingested_at_low_watermark: nervix_models::Timestamp::from_unix_nanos(value),
                    ingested_at_high_watermark: nervix_models::Timestamp::from_unix_nanos(value),
                },
            ),
        )
        .assured("timestamped row exists")
    }

    fn captured_revision(
        executor: &Executor,
        state: &Arc<ReplicatedMaterializedRelayState>,
    ) -> RestoredMaterializedSnapshot {
        RestoredMaterializedSnapshot::from_captured_generation(
            executor,
            ReplicatedMaterializedRelayState::read(state).capture(),
        )
    }

    fn replica_race_preserves_the_restored_revision() {
        let executor = Executor::default();
        let row = timestamped_row(1);
        let schema = row.arrow_schema();
        let owner = Arc::new(ReplicatedMaterializedRelayState::new(
            1,
            test_placement("state"),
            schema.clone(),
        ));
        let mut originator = ReplicatedMaterializedRelayState::bind(
            &owner,
            StateReplicationRoles::owned_by(None),
            None,
            2,
        )
        .originator
        .assured("owner originates");
        let alpha = super::super::string_branch_key("tenant", "alpha");
        let beta = super::super::string_branch_key("tenant", "beta");
        originator
            .update_last_by_timestamp(&alpha, row)
            .assured("alpha starts");
        originator
            .update_last_by_timestamp(&beta, timestamped_row(2))
            .assured("beta starts");
        let earlier = captured_revision(&executor, &owner);
        originator
            .update_last_by_timestamp(&alpha, timestamped_row(3))
            .assured("alpha advances");
        let restored = captured_revision(&executor, &owner);
        let replica = Arc::new(ReplicatedMaterializedRelayState::restored(
            1,
            test_placement("state"),
            schema,
            restored,
        ));
        let local = ClusterNodeName::parse("replica").assured("node is valid");
        let installer = ReplicatedMaterializedRelayState::bind(
            &replica,
            StateReplicationRoles::new(
                Some(ClusterNodeName::parse("owner").assured("node is valid")),
                vec![local.clone()],
                0,
            ),
            Some(&local),
            2,
        )
        .installer
        .assured("replica installs");
        originator
            .update_last_by_timestamp(&alpha, timestamped_row(4))
            .assured("restored owner advances");
        let latest = captured_revision(&executor, &owner);
        #[cfg(feature = "shuttle")]
        {
            let delayed = nervix_primitives::thread::spawn({
                let installer = installer.clone();
                move || {
                    assert!(installer.install(earlier).is_err());
                }
            });
            installer
                .install(latest)
                .assured("latest owner revision installs");
            delayed
                .join()
                .assured("delayed replica synchronization completes");
        }
        #[cfg(not(feature = "shuttle"))]
        {
            assert!(installer.install(earlier).is_err());
            installer
                .install(latest)
                .assured("latest owner revision installs");
        }
        let read = ReplicatedMaterializedRelayState::read(&replica);
        assert_eq!(read.current_lsm(), 4);
        assert_eq!(
            read.record(&alpha)
                .assured("alpha remains")
                .row
                .value_at(0)
                .assured("value loads"),
            Some(RuntimeValue::I64(4))
        );
        assert_eq!(
            read.record(&beta)
                .assured("beta remains")
                .row
                .value_at(0)
                .assured("value loads"),
            Some(RuntimeValue::I64(2))
        );
    }

    #[test]
    fn replica_synchronization_preserves_a_restored_materialized_revision() {
        replica_race_preserves_the_restored_revision();
    }

    #[test]
    fn snapshot_installation_keeps_the_newest_revision_of_one_branch_generation() {
        let executor = Executor::new(nervix_execution::ExecutionConfig::default())
            .assured("valid executor budgets");
        let first = test_runtime_row([("value".to_string(), RuntimeValue::I64(1))]);
        let schema = first.arrow_schema();
        let state = Arc::new(ReplicatedMaterializedRelayState::new(
            1,
            test_placement("tenant_state"),
            schema.clone(),
        ));
        let local = ClusterNodeName::try_from("node-2".to_string())
            .assured("the test node satisfies the node grammar");
        let mut assignment = ReplicatedMaterializedRelayState::bind(
            &state,
            StateReplicationRoles::new(
                Some(
                    ClusterNodeName::try_from("node-1".to_string())
                        .assured("the test node satisfies the node grammar"),
                ),
                vec![local.clone()],
                0,
            ),
            Some(&local),
            2,
        );
        let installer = assignment
            .installer
            .take()
            .assured("the local node is a replica");
        let earlier = RestoredMaterializedSnapshot::from_captured_generation(
            &executor,
            MaterializedGeneration::new(
                1,
                1,
                1,
                schema.clone(),
                vec![MaterializedGenerationRecord {
                    _identity: None,
                    branch: None,
                    row: first,
                }],
            ),
        );
        let generation = |revision: u64, fence: u64, branch_generation: u64| {
            RestoredMaterializedSnapshot::from_captured_generation(
                &executor,
                MaterializedGeneration::new(
                    revision,
                    fence,
                    branch_generation,
                    schema.clone(),
                    vec![MaterializedGenerationRecord {
                        _identity: None,
                        branch: None,
                        row: test_runtime_row([("value".to_string(), RuntimeValue::I64(2))]),
                    }],
                ),
            )
        };
        installer
            .install(generation(2, 3, 3))
            .assured("a newer snapshot is admissible");

        let refusal = installer
            .install(earlier)
            .expect_err("an earlier revision must not replace newer rows");
        assert!(
            matches!(
                refusal.current_context(),
                RuntimeStateOperationError::MaterializedSnapshotRevision {
                    received: 1,
                    current: 2
                }
            ),
            "{refusal:?}"
        );
        let refusal = installer
            .install(generation(4, 3, 2))
            .expect_err("a snapshot from an earlier branch lifecycle is refused");
        assert!(
            matches!(
                refusal.current_context(),
                RuntimeStateOperationError::MaterializedSnapshotBranchGeneration {
                    received: 2,
                    current: 3
                }
            ),
            "{refusal:?}"
        );
        let refusal = installer
            .install(generation(4, 2, 3))
            .expect_err("a snapshot sealed under a superseded fence is refused");
        assert!(
            matches!(
                refusal.current_context(),
                RuntimeStateOperationError::MaterializedSnapshotFence {
                    received: 2,
                    current: 3
                }
            ),
            "{refusal:?}"
        );
        assert_eq!(
            installer
                .read()
                .record(&None)
                .assured("the current row exists")
                .row
                .value_at(0)
                .assured("the current column is valid"),
            Some(RuntimeValue::I64(2))
        );
    }

    #[test]
    fn materialized_relay_accepts_a_lower_number_from_a_later_owner_run() {
        let executor = Executor::new(nervix_execution::ExecutionConfig::default())
            .assured("valid executor budgets");
        let old_row = test_runtime_row([("value".to_string(), RuntimeValue::I64(50))]);
        let schema = old_row.arrow_schema();
        let placement = test_placement("owner_runs");
        placement
            .checkpoint_lineage
            .store(nervix_models::CheckpointLineage::new(11));
        let generation = |lineage: u64, revision: u64, row: RuntimeRow| {
            let mut restored = RestoredMaterializedSnapshot::from_captured_generation(
                &executor,
                MaterializedGeneration::new(
                    revision,
                    revision,
                    revision,
                    schema.clone(),
                    vec![MaterializedGenerationRecord {
                        _identity: None,
                        branch: None,
                        row,
                    }],
                ),
            );
            restored.lineage = nervix_models::CheckpointLineage::new(lineage);
            restored
        };
        let state = Arc::new(ReplicatedMaterializedRelayState::restored(
            1,
            placement,
            schema.clone(),
            generation(10, 50, old_row),
        ));
        let local = ClusterNodeName::parse("node-2").assured("valid node name");
        let installer = ReplicatedMaterializedRelayState::bind(
            &state,
            StateReplicationRoles::new(
                Some(ClusterNodeName::parse("node-1").assured("valid node name")),
                vec![local.clone()],
                0,
            ),
            Some(&local),
            2,
        )
        .installer
        .assured("the local node can install a replica checkpoint");
        installer
            .install(generation(
                11,
                2,
                test_runtime_row([("value".to_string(), RuntimeValue::I64(2))]),
            ))
            .assured("a later owner run wins despite lower local counters");
        assert_eq!(
            installer.read().current_revision(),
            nervix_models::CheckpointRevision::new(nervix_models::CheckpointLineage::new(11), 2)
        );
        assert!(
            installer
                .install(generation(
                    10,
                    100,
                    test_runtime_row([("value".to_string(), RuntimeValue::I64(100))])
                ))
                .is_err()
        );
    }

    /// A record a partition transition moved here is known by the unit it came from until that unit
    /// forgets its own copy, whatever arrives for the branch meanwhile.
    #[test]
    fn a_claimed_record_remembers_its_origin_until_exactly_that_holder_forgets_it() {
        let row = timestamped_row(1);
        let state = Arc::new(ReplicatedMaterializedRelayState::new(
            1,
            test_placement("claimed"),
            row.arrow_schema(),
        ));
        let mut originator = ReplicatedMaterializedRelayState::bind(
            &state,
            StateReplicationRoles::owned_by(None),
            None,
            2,
        )
        .originator
        .assured("an unplaced test relay holds its authoritative assignment");
        let beta = super::super::string_branch_key("tenant", "beta");
        let origin = ClaimOrigin {
            holder: nervix_models::Unit::partition(1),
            start: super::super::holder_start(3),
        };
        let claimed = |forgotten| Some(RecordMove::Claimed { origin, forgotten });

        // Without a record there is nothing to note.
        originator.note_move(&beta, RecordMove::Released);
        originator.note_forgotten(&beta, origin.holder);
        assert_eq!(originator.record_move(&beta), None);

        originator
            .update_last_by_timestamp(&beta, row)
            .assured("the assignment remains authoritative")
            .assured("the claimed record is the first one here");
        assert_eq!(originator.record_move(&beta), None);
        originator.note_move(
            &beta,
            RecordMove::Claimed {
                origin,
                forgotten: false,
            },
        );
        originator
            .update_last_by_timestamp(&beta, timestamped_row(2))
            .assured("the assignment remains authoritative")
            .assured("a newer record replaces the claimed one");
        originator.note_forgotten(&beta, nervix_models::Unit::partition(2));
        assert_eq!(
            originator.record_move(&beta),
            claimed(false),
            "another unit's copy says nothing about the one this record came from"
        );
        originator.note_forgotten(&beta, origin.holder);
        assert_eq!(originator.record_move(&beta), claimed(true));

        // The note ends with the record, and a unit's own record has none.
        originator
            .remove_key(&beta)
            .assured("the assignment remains authoritative")
            .assured("the branch has a record");
        assert_eq!(originator.record_move(&beta), None);
        originator
            .update_last_by_timestamp(&beta, timestamped_row(3))
            .assured("the assignment remains authoritative")
            .assured("the branch has no record before");
        assert_eq!(originator.record_move(&beta), None);
        originator.note_move(&beta, RecordMove::Released);
        originator.note_forgotten(&beta, origin.holder);
        assert_eq!(originator.record_move(&beta), Some(RecordMove::Released));
    }

    /// A snapshot of a later owner run may number its branches with a generation this node has
    /// seen already. The waiters of the state's branches still wake for it, since they wait on
    /// this node's count of changes, while a newer revision of the same run and generation, which
    /// holds the same branches, wakes none.
    #[nervix_primitives::test]
    async fn a_later_owner_run_wakes_branch_waiters_with_a_branch_generation_seen_before() {
        use futures_util::FutureExt as _;

        let executor = Executor::new(nervix_execution::ExecutionConfig::default())
            .assured("valid executor budgets");
        let row = test_runtime_row([("value".to_string(), RuntimeValue::I64(1))]);
        let schema = row.arrow_schema();
        let placement = test_placement("owner_run_branches");
        placement
            .checkpoint_lineage
            .store(nervix_models::CheckpointLineage::new(11));
        let generation = |lineage: u64, revision: u64, branch_generation: u64, tenant: &str| {
            let branch = BranchKey::from_fields([(
                nervix_models::FieldName::try_from("tenant".to_string())
                    .assured("the test branch field name satisfies the field grammar"),
                RuntimeValue::String(tenant.to_string()),
            )])
            .assured("a one-field branch key is well formed");
            let mut restored = RestoredMaterializedSnapshot::from_captured_generation(
                &executor,
                MaterializedGeneration::new(
                    revision,
                    revision,
                    branch_generation,
                    schema.clone(),
                    vec![MaterializedGenerationRecord {
                        _identity: None,
                        branch: Some(branch),
                        row: row.clone(),
                    }],
                ),
            );
            restored.lineage = nervix_models::CheckpointLineage::new(lineage);
            restored
        };
        let state = Arc::new(ReplicatedMaterializedRelayState::restored(
            1,
            placement,
            schema.clone(),
            generation(10, 50, 5, "acme"),
        ));
        let local = ClusterNodeName::parse("node-2").assured("valid node name");
        let installer = ReplicatedMaterializedRelayState::bind(
            &state,
            StateReplicationRoles::new(
                Some(ClusterNodeName::parse("node-1").assured("valid node name")),
                vec![local.clone()],
                0,
            ),
            Some(&local),
            2,
        )
        .installer
        .assured("the local node can install a replica checkpoint");
        let read = installer.read().clone();
        let before = read.held_branches();
        let seen = read.held_branch_changes();

        installer
            .install(generation(11, 2, 5, "globex"))
            .assured("a later owner run wins despite lower local counters");
        assert_eq!(
            state.branch_generation.load(Ordering::SeqCst),
            5,
            "the later run's branches carry the number the earlier run's did"
        );
        assert_ne!(read.held_branches(), before);
        assert!(
            read.held_branches_changed_since(seen)
                .now_or_never()
                .is_some(),
            "another owner run's branches wake the waiters"
        );

        let seen = read.held_branch_changes();
        installer
            .install(generation(11, 3, 5, "globex"))
            .assured("a newer revision of the same run installs");
        assert!(
            read.held_branches_changed_since(seen)
                .now_or_never()
                .is_none(),
            "a newer revision of the same run and branch generation holds the same branches"
        );
        installer
            .install(generation(11, 4, 6, "initech"))
            .assured("a newer branch generation of the same run installs");
        assert!(
            read.held_branches_changed_since(seen)
                .now_or_never()
                .is_some(),
            "a newer branch generation of the same run wakes the waiters"
        );
    }

    #[nervix_primitives::test]
    async fn unparametrized_materialized_state_snapshot_restores_entries() {
        let executor = Executor::new(nervix_execution::ExecutionConfig::default())
            .assured("the default execution configuration is internally consistent");
        let placement = test_placement("notifications");
        let record = test_runtime_row([(
            "value".to_string(),
            RuntimeValue::String("ready".to_string()),
        )]);
        let schema = record.arrow_schema();
        let state = Arc::new(ReplicatedMaterializedRelayState::new(
            1,
            placement.clone(),
            schema.clone(),
        ));
        let mut assignment = ReplicatedMaterializedRelayState::bind(
            &state,
            StateReplicationRoles::owned_by(None),
            None,
            2,
        );
        let mut originator = assignment
            .originator
            .take()
            .assured("branch-local state is authoritative in this process");

        originator
            .update_last_by_timestamp(&None, record)
            .assured("the assignment remains authoritative")
            .assured("the first record should update state");
        let sealed = originator
            .read()
            .seal_after(&executor, &Runtime::new().inner.snapshot_staging, None)
            .await
            .assured("unparametrized materialized state should seal")
            .assured("a sealed generation should exist");

        let restored = RestoredMaterializedSnapshot::open_relay(
            &executor,
            &schema,
            RelayContainerSource::Sealed(
                SealedSource::artifact(sealed.artifact)
                    .await
                    .assured("the artifact opens"),
            ),
        )
        .await
        .assured("the sealed generation should open");
        let restored = Arc::new(ReplicatedMaterializedRelayState::restored(
            1, placement, schema, restored,
        ));
        let read = ReplicatedMaterializedRelayState::read(&restored);

        assert_eq!(
            read.record(&None)
                .assured("restored record should exist")
                .row
                .value_at(0)
                .assured("restored field should load"),
            Some(RuntimeValue::String("ready".to_string()))
        );
    }

    #[nervix_primitives::test]
    async fn materialized_state_reads_selected_arrow_columns_by_index() {
        let record = test_runtime_row([
            (
                "status".to_string(),
                RuntimeValue::String("ready".to_string()),
            ),
            ("score".to_string(), RuntimeValue::I64(42)),
        ]);
        let state = Arc::new(ReplicatedMaterializedRelayState::new(
            1,
            test_placement("profiles"),
            record.arrow_schema(),
        ));
        let mut assignment = ReplicatedMaterializedRelayState::bind(
            &state,
            StateReplicationRoles::owned_by(None),
            None,
            2,
        );
        let mut originator = assignment
            .originator
            .take()
            .assured("branch-local state is authoritative in this process");
        assert!(
            originator
                .update_last_by_timestamp(&None, record)
                .assured("the assignment remains authoritative")
                .is_some()
        );

        let row = originator
            .read()
            .record(&None)
            .assured("the materialized record should exist")
            .row;
        assert_eq!(
            [
                row.value_at(1).assured("the score column should load"),
                row.value_at(0).assured("the status column should load"),
            ],
            [
                Some(RuntimeValue::I64(42)),
                Some(RuntimeValue::String("ready".to_string())),
            ]
        );
    }

    #[nervix_primitives::test]
    async fn a_sealed_generation_matches_the_revision_it_was_captured_at() {
        let executor = Executor::new(nervix_execution::ExecutionConfig::default())
            .assured("the default execution configuration is internally consistent");
        let placement = test_placement("tenant_state");
        let first = test_runtime_row([(
            "value".to_string(),
            RuntimeValue::String("first".to_string()),
        )]);
        let schema = first.arrow_schema();
        let state = Arc::new(ReplicatedMaterializedRelayState::new(
            1,
            placement.clone(),
            schema.clone(),
        ));
        let mut assignment = ReplicatedMaterializedRelayState::bind(
            &state,
            StateReplicationRoles::owned_by(None),
            None,
            2,
        );
        let mut originator = assignment
            .originator
            .take()
            .assured("branch-local state is authoritative in this process");
        let branch = BranchKey::from_fields([(
            nervix_models::FieldName::try_from("tenant".to_string())
                .assured("the test branch field name satisfies the field grammar"),
            RuntimeValue::String("acme".to_string()),
        )])
        .assured("a one-field branch key is well formed");
        originator
            .update_last_by_timestamp(&Some(branch.clone()), first)
            .assured("the assignment remains authoritative")
            .assured("the first record should update state");

        let captured = originator.read().capture();
        // Everything the live state does after the capture is invisible to it.
        originator
            .remove_key(&Some(branch))
            .assured("the assignment remains authoritative")
            .assured("removing the only branch should advance the revision");

        assert_eq!(captured.records().len(), 1);
        let sealed = captured
            .seal(&executor, &Runtime::new().inner.snapshot_staging)
            .await
            .assured("a captured generation should seal");
        assert_eq!(sealed.descriptor.revision, captured.revision());
        assert!(sealed.descriptor.revision < originator.read().current_lsm());
    }

    /// A unit that took a row over, or gave one away, reads from this whether its node has stored
    /// that and told its replicas. An owner whose history moves on goes on with the rows it saved,
    /// so what it saved of them still counts. The rows of another owner, which a replica installs
    /// in their place, are numbered on their own: an earlier save of a higher number holds none of
    /// them.
    #[test]
    fn a_save_counts_for_the_rows_it_was_made_of() {
        let executor = Executor::default();
        let placement = test_placement("tenant_state");
        let local = ClusterNodeName::parse("node-2").assured("the literal node name is valid");
        let owner = ClusterNodeName::parse("node-1").assured("the literal node name is valid");
        let state = Arc::new(ReplicatedMaterializedRelayState::new(
            1,
            placement.clone(),
            timestamped_row(1).arrow_schema(),
        ));
        let replica = ReplicatedMaterializedRelayState::bind(
            &state,
            StateReplicationRoles::new(Some(owner), vec![local.clone()], 0),
            Some(&local),
            2,
        );
        let installer = replica
            .installer
            .assured("a replica installs its owner's snapshots");
        let persistence = replica.persistence;
        let read = persistence.read().clone();
        let install = |lineage: CheckpointLineage, revision: u64| {
            let mut snapshot =
                RestoredMaterializedSnapshot::from_captured_generation(&executor, read.capture());
            snapshot.lineage = lineage;
            snapshot.revision = revision;
            installer
                .install(snapshot)
                .assured("a newer revision of the owner's rows is installed");
        };
        let first = CheckpointLineage::new(3);
        let later = CheckpointLineage::new(9);
        assert_eq!(read.persisted_lsm(), Some(0));

        install(first, 4);
        assert_eq!(read.persisted_lsm(), None);
        persistence.record_persisted(CheckpointRevision::new(first, 4), first);
        assert_eq!(read.persisted_lsm(), Some(4));
        assert_eq!(read.offered_lsm(), None);
        assert_eq!(persistence.unoffered_lsm(), Some(4));
        persistence.record_offered();
        assert_eq!(read.offered_lsm(), Some(4));
        assert_eq!(persistence.unoffered_lsm(), None);

        placement.checkpoint_lineage.store(later);
        assert_eq!(
            (read.persisted_lsm(), read.offered_lsm()),
            (Some(4), Some(4)),
            "the rows are the same ones, whatever history their owner goes on in"
        );
        assert!(persistence.is_dirty());
        persistence.record_persisted(CheckpointRevision::new(later, 4), first);
        assert_eq!(
            persistence.unoffered_lsm(),
            Some(4),
            "a later history offers the same rows again"
        );
        persistence.record_offered();

        install(later, 2);
        assert_eq!(
            (read.persisted_lsm(), read.offered_lsm()),
            (None, None),
            "a save of other rows holds none of these, however high its number"
        );
    }

    /// The writer saves ahead of its interval only for a revision that nothing has saved, and one
    /// such save serves everything asked for before it.
    #[nervix_primitives::test]
    async fn a_save_is_asked_for_once_and_only_until_one_served_it() {
        let placement = test_placement("tenant_state");
        let state = Arc::new(ReplicatedMaterializedRelayState::new(
            1,
            placement.clone(),
            timestamped_row(1).arrow_schema(),
        ));
        let assignment = ReplicatedMaterializedRelayState::bind(
            &state,
            StateReplicationRoles::owned_by(None),
            None,
            2,
        );
        let originator = assignment
            .originator
            .assured("branch-local state is authoritative in this process");
        let persistence = assignment.persistence;
        let mut requested = persistence.requested_saves();
        let lineage = placement.checkpoint_lineage.current();
        let mut is_asked_for = || requested.next().now_or_never().is_some();

        for revision in [1, 2, 1] {
            originator.request_save(revision);
        }
        assert!(is_asked_for(), "a revision nothing saved is asked for");
        assert!(!is_asked_for(), "one save serves all three requests");

        persistence.record_persisted(CheckpointRevision::new(lineage, 2), lineage);
        originator.request_save(2);
        assert!(!is_asked_for(), "a saved revision asks for nothing");

        originator.request_save(3);
        persistence.record_persisted(CheckpointRevision::new(lineage, 3), lineage);
        assert!(
            !is_asked_for(),
            "a save that came first has served the request"
        );

        placement
            .checkpoint_lineage
            .store(CheckpointLineage::new(9));
        originator.request_save(3);
        assert!(
            !is_asked_for(),
            "the rows are saved, whatever history their owner goes on in"
        );
        originator.request_save(4);
        assert!(is_asked_for(), "a change since is not");
    }

    #[nervix_primitives::test]
    async fn an_already_current_requester_is_answered_without_a_new_generation() {
        let executor = Executor::new(nervix_execution::ExecutionConfig::default())
            .assured("the default execution configuration is internally consistent");
        let placement = test_placement("tenant_state");
        let record = test_runtime_row([(
            "value".to_string(),
            RuntimeValue::String("ready".to_string()),
        )]);
        let state = Arc::new(ReplicatedMaterializedRelayState::new(
            1,
            placement,
            record.arrow_schema(),
        ));
        let mut assignment = ReplicatedMaterializedRelayState::bind(
            &state,
            StateReplicationRoles::owned_by(None),
            None,
            2,
        );
        let mut originator = assignment
            .originator
            .take()
            .assured("branch-local state is authoritative in this process");
        let revision = originator
            .update_last_by_timestamp(&None, record)
            .assured("the assignment remains authoritative")
            .assured("the first record should update state");

        assert!(
            originator
                .read()
                .seal_after(
                    &executor,
                    &Runtime::new().inner.snapshot_staging,
                    Some(nervix_models::CheckpointRevision::new(
                        originator.read().placement().checkpoint_lineage.current(),
                        revision
                    ))
                )
                .await
                .assured("an already-current requester is answered")
                .is_none()
        );
    }

    #[nervix_primitives::test]
    async fn an_evicted_branch_is_not_resurrected_by_an_earlier_generation() {
        let executor = Executor::new(nervix_execution::ExecutionConfig::default())
            .assured("the default execution configuration is internally consistent");
        let placement = test_placement("tenant_state");
        let record = test_runtime_row([(
            "value".to_string(),
            RuntimeValue::String("ready".to_string()),
        )]);
        let schema = record.arrow_schema();
        let state = Arc::new(ReplicatedMaterializedRelayState::new(
            1,
            placement.clone(),
            schema.clone(),
        ));
        let mut owner = ReplicatedMaterializedRelayState::bind(
            &state,
            StateReplicationRoles::owned_by(None),
            None,
            2,
        );
        let mut originator = owner
            .originator
            .take()
            .assured("branch-local state is authoritative in this process");
        let branch = BranchKey::from_fields([(
            nervix_models::FieldName::try_from("tenant".to_string())
                .assured("the test branch field name satisfies the field grammar"),
            RuntimeValue::String("acme".to_string()),
        )])
        .assured("a one-field branch key is well formed");
        originator
            .update_last_by_timestamp(&Some(branch.clone()), record)
            .assured("the assignment remains authoritative")
            .assured("the first record should update state");
        let earlier = originator
            .read()
            .seal_after(&executor, &Runtime::new().inner.snapshot_staging, None)
            .await
            .assured("the owner should seal")
            .assured("a sealed generation should exist");
        originator
            .remove_key(&Some(branch))
            .assured("the assignment remains authoritative")
            .assured("eviction should advance the revision");

        // A replica that already followed the eviction refuses the generation from before it.
        let replica_state = Arc::new(ReplicatedMaterializedRelayState::new(
            1,
            placement.clone(),
            schema.clone(),
        ));
        replica_state.branch_generation.store(2, Ordering::SeqCst);
        let local = ClusterNodeName::try_from("node-2".to_string())
            .assured("the test node name satisfies the node grammar");
        let mut replica = ReplicatedMaterializedRelayState::bind(
            &replica_state,
            StateReplicationRoles::new(
                Some(
                    ClusterNodeName::try_from("node-1".to_string())
                        .assured("the test node name satisfies the node grammar"),
                ),
                vec![local.clone()],
                0,
            ),
            Some(&local),
            2,
        );
        let installer = replica
            .installer
            .take()
            .assured("a replica may install snapshots");
        let restored = RestoredMaterializedSnapshot::open_relay(
            &executor,
            &schema,
            RelayContainerSource::Sealed(
                SealedSource::artifact(earlier.artifact)
                    .await
                    .assured("the artifact opens"),
            ),
        )
        .await
        .assured("the sealed generation should open");

        assert!(installer.install(restored).is_err());
    }

    #[cfg(feature = "shuttle")]
    mod shuttle_checks {
        use nervix_model_harness::shuttle::check_interleavings;
        use nervix_primitives::{sync::blocking::mpsc, thread};

        use super::*;

        /// An originator replaces a branch's record while another thread holds the assignment
        /// barrier, which that thread releases only after the update has returned.
        fn originator_update_under_a_held_barrier() {
            let record = test_runtime_row([(
                "value".to_string(),
                RuntimeValue::String("ready".to_string()),
            )]);
            let state = Arc::new(ReplicatedMaterializedRelayState::new(
                1,
                test_placement("tenant_state"),
                record.arrow_schema(),
            ));
            let mut assignment = ReplicatedMaterializedRelayState::bind(
                &state,
                StateReplicationRoles::owned_by(None),
                None,
                2,
            );
            let mut originator = assignment
                .originator
                .take()
                .assured("branch-local state is authoritative in this process");
            // A branch's first record adds the branch itself; the update after it only replaces
            // that branch's record.
            originator
                .update_last_by_timestamp(&None, record.clone())
                .assured("the assignment remains authoritative");
            let (held_tx, held_rx) = mpsc::channel();
            let (release_tx, release_rx) = mpsc::channel::<()>();
            let barrier = thread::spawn({
                let state = state.clone();
                move || {
                    state.assignment.serialize(|| {
                        held_tx
                            .send(())
                            .assured("the model keeps the receiver until the barrier is held");
                        release_rx
                            .recv()
                            .assured("the model releases the barrier once the update returned");
                    });
                }
            });
            held_rx
                .recv()
                .assured("the barrier thread reports once it holds the barrier");

            // The barrier stays held until the update returns, so an update that waited for it
            // would leave every thread blocked, which Shuttle reports as a deadlock.
            let updated = originator.update_last_by_timestamp(
                &None,
                record.with_ingested_at_watermarks(nervix_models::Timestamp::from_unix_nanos(1)),
            );
            release_tx
                .send(())
                .assured("the barrier thread waits for its release");
            barrier.join().assured(
                "Shuttle fails the whole execution when a model thread panics, so no join \
                 observes one",
            );

            assert!(
                matches!(updated, Ok(Some(2))),
                "the originator update was refused while the assignment barrier was held"
            );
        }

        /// A capture holds the assignment barrier while it reads every record. An originator update
        /// that queued behind that barrier would stall the relay-state task for the whole capture.
        #[test]
        fn shuttle_an_originator_update_proceeds_while_the_assignment_barrier_is_held() {
            check_interleavings(originator_update_under_a_held_barrier);
        }

        #[test]
        fn shuttle_replica_synchronization_preserves_the_restored_materialized_revision() {
            check_interleavings(replica_race_preserves_the_restored_revision);
        }

        #[test]
        fn shuttle_materialized_capture_names_exactly_its_branch_generation() {
            check_interleavings(|| {
                let row = timestamped_row(1);
                let state = Arc::new(ReplicatedMaterializedRelayState::new(
                    1,
                    test_placement("state"),
                    row.arrow_schema(),
                ));
                let mut originator = ReplicatedMaterializedRelayState::bind(
                    &state,
                    StateReplicationRoles::owned_by(None),
                    None,
                    2,
                )
                .originator
                .assured("owner originates");
                let alpha = super::super::super::string_branch_key("tenant", "alpha");
                let beta = super::super::super::string_branch_key("tenant", "beta");
                originator
                    .update_last_by_timestamp(&alpha, row)
                    .assured("alpha starts");
                originator
                    .update_last_by_timestamp(&beta, timestamped_row(2))
                    .assured("beta starts");
                let writer = thread::spawn({
                    let alpha = alpha.clone();
                    let beta = beta.clone();
                    move || {
                        originator
                            .update_last_by_timestamp(&alpha, timestamped_row(3))
                            .assured("existing branch updates during capture");
                        originator
                            .remove_key(&beta)
                            .assured("beta leaves its lifecycle");
                    }
                });
                let generation = ReplicatedMaterializedRelayState::read(&state).capture();
                let branches = generation
                    .records()
                    .iter()
                    .map(|record| record.branch.clone())
                    .collect::<Vec<_>>();
                assert_eq!(
                    branches,
                    match generation.branch_generation() {
                        2 => vec![alpha.clone(), beta],
                        3 => vec![alpha],
                        other => panic!("unexpected branch generation {other}"),
                    }
                );
                assert!(generation.revision() >= 2);
                writer.join().assured("writer finishes");
            });
        }
    }
}
