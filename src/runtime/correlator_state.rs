//! Replicated copies of the records a correlator branch keeps waiting for their partners.
//!
//! Layer: data plane.
//! - **Owns.** The copy a correlator branch published last, when its branch task publishes,
//!   withdraws or hands one over, saving a copy whole or in pieces, and making the records of a
//!   stored copy wait again.
//! - **Depends on.** The branch's waiting records, the shared snapshot owner, the hold until the
//!   branch's partition lists it, the state store and bounded execution.
//! - **Must not know.** Correlator programs, graph configuration, or placement decisions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::input(plans, reason = "consumes validated state plans and placements")
)]

#[cfg(test)]
pub(in crate::runtime) mod cases;
mod frame;
mod layout;
#[cfg(test)]
mod properties;
#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests;
mod tables;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod unit_tests;

use ahash::{HashMap, HashSet};
use arch_into::ArchInto as _;
use error_stack::{Report, ResultExt as _};
use nervix_branches::{BranchLifetime, PublishedLifetime, StateOpening, StateRemoval};
use nervix_execution::{CooperativeUnits, Executor, HeldBytes, HeldLine, MemoryClass, Reservation};
use nervix_models::{CheckpointRevision, CorrelatorSide, DomainName, ModelName, Timestamp};
use nervix_primitives::sync::Arc;
use tracing::info;

pub(in crate::runtime) use self::layout::{CorrelatorStateLayout, ObservedRelay};
use self::{
    frame::{FramedCopy, SavedCopy, SidePart, invalid},
    tables::OpenedSection,
};
use super::{
    BranchKey, CorrelatorBranchState, CorrelatorPendingMessage, DomainClock, HeldCorrelatorRecord,
    HeldRowsSnapshot, NewRowRoots, PersistedRuntimeStateEntry, RelayMessage,
    RuntimePersistenceError, RuntimeStateOperationError, RuntimeStatePlacement, RuntimeStateResult,
    RuntimeStateStore, WorkOrigin,
    branch_listing::{BranchListing, HeldRelease},
    materialized_snapshot::{ContainerOpening, RestoredMaterializedSnapshot, RestoredRows},
    published_generation::{Generation, PublishedGenerations},
    replicated_branch_state::{BranchSnapshotCodec, ReplicatedBranchState},
    snapshot_staging::SnapshotStaging,
    state_memory::{StateMemoryMeasure, slots},
};
use crate::runtime_schema::{ArrowBackings, HeldArrowPool};

/// A part of a saved copy, as errors name it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
pub(super) enum SavedPart {
    #[strum(serialize = "header")]
    Header,
    #[strum(serialize = "left rows")]
    LeftRows,
    #[strum(serialize = "right rows")]
    RightRows,
    #[strum(serialize = "waiting order")]
    WaitingOrder,
    #[strum(serialize = "observed values")]
    ObservedValues,
    #[strum(serialize = "section index")]
    Index,
    #[strum(serialize = "table sections")]
    Sections,
}

impl SavedPart {
    /// The rows that wait on `side`.
    fn rows(side: CorrelatorSide) -> Self {
        match side {
            CorrelatorSide::Left => Self::LeftRows,
            CorrelatorSide::Right => Self::RightRows,
        }
    }
}

/// Why a stored copy is refused before a record of it waits again.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(super) enum SavedIssue {
    #[error("its frame is invalid or truncated; recreate the stored correlator state")]
    Header,
    #[error("its header exceeds the header limit")]
    HeaderLimit,
    #[error("a declared length or count overflows or runs past the copy")]
    Length,
    #[error("it goes on behind its declared parts")]
    Trailing,
    #[error("it names a branch and no waiting record")]
    NoRecords,
    #[error("a table section holds no row or exceeds one snapshot section")]
    Section,
    #[error("the rows it declares and the rows it holds differ")]
    RowCount,
    #[error("a part of it belongs to another revision")]
    Revision,
    #[error("a part of it belongs to another lifetime of the branch")]
    Incarnation,
    #[error("a waiting record belongs to another branch")]
    BranchKey,
    #[error("a waiting record names observed values it does not hold")]
    ObservedRow,
    #[error("a row of observed values holds none")]
    EmptyObservation,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(super) enum CorrelatorSnapshotError {
    #[error("failed to encode the {part} of a correlator branch's saved copy")]
    Encode { part: SavedPart },
    #[error("failed to decode the {part} of a correlator branch's saved copy")]
    Decode { part: SavedPart },
    #[error("a correlator branch's saved copy is invalid: {issue}")]
    Invalid { issue: SavedIssue },
    #[error(
        "one waiting record takes up to {bytes} bytes of the {part}, beyond the {limit} bytes of \
         one snapshot section"
    )]
    RowTooLarge {
        part: SavedPart,
        bytes: u64,
        limit: u64,
    },
    #[error("a waiting record's key has {found} fields where its schema declares {expected}")]
    KeyArity { expected: usize, found: usize },
    #[error("field {column} of the waiting records' keys does not have its declared type")]
    KeyColumn { column: usize },
    #[error("a waiting record observed a value of no declared materialized relay")]
    UndeclaredValue,
    #[error("the memory of a correlator branch's saved copy was not admitted")]
    Admission,
    #[error("a correlator branch's saved copy was not staged on disk")]
    Staging,
    #[error("the domain's time was not read as a correlator branch continued from its saved copy")]
    Clock,
}

/// The records one branch held when it published them. They share the branch's own allocations, so
/// a publication copies two pointers for each side, whatever the branch holds.
#[derive(Debug, Clone)]
pub(super) struct WaitingRecords {
    incarnation: u64,
    left: HeldRowsSnapshot<HeldCorrelatorRecord>,
    right: HeldRowsSnapshot<HeldCorrelatorRecord>,
    layout: Arc<CorrelatorStateLayout>,
}

impl WaitingRecords {
    /// The records that waited on `side`, in the order they arrived.
    fn side(&self, side: CorrelatorSide) -> &HeldRowsSnapshot<HeldCorrelatorRecord> {
        match side {
            CorrelatorSide::Left => &self.left,
            CorrelatorSide::Right => &self.right,
        }
    }

    /// What the records retain, or nothing once that is more than `limit` bytes. Values that
    /// records of one batch share count once.
    async fn retained_within(&self, limit: u64) -> Option<u64> {
        let mut units = CooperativeUnits::new();
        let mut observed = HashSet::default();
        let mut retained = 0_u64;
        for side in CorrelatorSide::BOTH {
            for record in self.side(side).entries() {
                units.item().await;
                retained = retained
                    .checked_add(record.row.one_row_batch().estimated_bytes())?
                    .checked_add(record.key.state_allocation_bytes())?;
                if observed.insert(Arc::as_ptr(&record.materialized_state).addr()) {
                    let values = record.materialized_state.allocation_bytes();
                    retained = retained.checked_add(values)?;
                }
                if retained > limit {
                    return None;
                }
            }
        }
        Some(retained)
    }

    fn measure(&self, memory: &mut StateMemoryMeasure) {
        let mut batches = HashSet::default();
        for side in CorrelatorSide::BOTH {
            for record in self.side(side).entries() {
                if batches.insert(Arc::as_ptr(record.row.batch())) {
                    memory.include_input(record.row.batch());
                }
            }
        }
    }
}

/// A copy as the state store holds it, which its branch opens once and which stays as it is until
/// the branch publishes again, so storing it once more under another owner run writes the same
/// bytes.
#[derive(Debug)]
pub(super) struct SealedRecords {
    incarnation: u64,
    bytes: Vec<u8>,
    _held: Option<HeldBytes>,
}

/// What one correlator branch published last.
#[derive(Debug)]
pub(super) enum PublishedCorrelatorRecords {
    Live(WaitingRecords),
    Sealed(SealedRecords),
}

impl PublishedCorrelatorRecords {
    /// The lifetime of the branch key whose records these are.
    fn lifetime(&self) -> BranchLifetime {
        let incarnation = match self {
            Self::Live(records) => records.incarnation,
            Self::Sealed(copy) => copy.incarnation,
        };
        BranchLifetime::new(Some(incarnation))
    }

    fn measure(&self, memory: &mut StateMemoryMeasure) {
        match self {
            Self::Live(records) => records.measure(memory),
            Self::Sealed(copy) => memory.add_private(slots::<u8>(copy.bytes.capacity())),
        }
    }
}

#[derive(Debug, Default)]
pub(super) struct CorrelatorSnapshotCodec;
pub(super) type ReplicatedCorrelatorState = ReplicatedBranchState<CorrelatorSnapshotCodec>;

/// What encoding a copy whole takes for every byte its records retain: one section's columns, the
/// Arrow writer's copy of them while it grows, and the section itself, beside the finished copy.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a section is projected once, written into a vector that peaks at three times \
                  its length, and copied into the finished section and the finished copy"
    )
)]
const WHOLE_COPY_WORKING: u64 = 6;

/// What a copy takes however little its records retain: the schemas its containers and sections
/// repeat, and their framing.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the first share of an encoding that runs again within a larger one when its \
                  schemas need more"
    )
)]
const WHOLE_COPY_FRAMING: u64 = 64 * 1024;

/// The Quiesce share encoding a copy whole starts with when its records retain
/// `retained` bytes. An encoding that needs more gives it back and runs again within a larger one.
fn whole_copy_share(retained: u64, executor: &Executor) -> u64 {
    let capacity = executor.budget_capacity(nervix_execution::DataKind::Quiesce);
    if let Some(working) = retained.checked_mul(WHOLE_COPY_WORKING)
        && let Some(share) = working.checked_add(WHOLE_COPY_FRAMING)
    {
        return share.min(capacity);
    }
    capacity
}

impl ReplicatedCorrelatorState {
    /// The records of `placement`, publishing `initial`, the copy its store holds, which only the
    /// branch that restores its records opens. The copy's bytes count in `line`.
    pub(super) fn new(
        placement: RuntimeStatePlacement,
        initial: Option<PersistedRuntimeStateEntry>,
        executor: &Executor,
        line: Option<&HeldLine>,
    ) -> Result<Self, Report<CorrelatorSnapshotError>> {
        let Some(initial) = initial else {
            let generations = PublishedGenerations::restored(0, None);
            return Ok(Self::from_generations(placement, generations));
        };
        let framed = FramedCopy::read(&initial.payload, executor)?;
        if framed.revision() != initial.lsm {
            return Err(invalid(SavedIssue::Revision));
        }
        let published = match framed.incarnation() {
            Some(incarnation) => {
                let held = line.map(|line| line.hold(slots::<u8>(initial.payload.capacity())));
                Some(PublishedCorrelatorRecords::Sealed(SealedRecords {
                    incarnation,
                    bytes: initial.payload,
                    _held: held,
                }))
            }
            None => None,
        };
        let generations = PublishedGenerations::restored(initial.lsm, published);
        Ok(Self::from_generations(placement, generations))
    }

    /// The same, counted in the node's state memory for as long as a holder of the state lives.
    pub(super) fn counted(
        placement: RuntimeStatePlacement,
        initial: Option<PersistedRuntimeStateEntry>,
        runtime: &super::Runtime,
    ) -> Result<Self, Report<CorrelatorSnapshotError>> {
        let executor = runtime.executor_for_unit(&placement.unit_ref());
        let line = super::state_memory::line(&executor);
        let state = Self::new(placement, initial, &executor, Some(&line))?;
        Ok(state.account(runtime, |generation, memory| {
            if let Some(published) = &generation.value {
                published.measure(memory);
            }
        }))
    }

    /// The copy at `revision` of a branch that holds no record, as a recovery that starts empty
    /// installs it.
    pub(super) fn empty_copy(
        revision: u64,
        executor: &Executor,
    ) -> Result<Vec<u8>, Report<CorrelatorSnapshotError>> {
        frame::empty_copy(revision, executor)
    }

    /// Publish that no record is left, unless the last publication already says so, and return
    /// whether it had to.
    pub(super) fn withdraw_records(&self) -> bool {
        if self.generations.load().value.is_none() {
            return false;
        }
        self.publish(None);
        true
    }

    /// The revision of the copy published last.
    pub(super) fn published_revision(&self) -> CheckpointRevision {
        self.revision_of(&self.generations.load())
    }

    fn revision_of(
        &self,
        published: &Generation<Option<PublishedCorrelatorRecords>>,
    ) -> CheckpointRevision {
        let lineage = self.placement.checkpoint_lineage.current();
        CheckpointRevision::new(lineage, published.revision)
    }

    async fn collect(
        &self,
        records: &WaitingRecords,
        revision: CheckpointRevision,
    ) -> Result<SavedCopy, Report<CorrelatorSnapshotError>> {
        SavedCopy::of(
            records,
            revision.lsm,
            &self.placement.branch_key,
            self.held_state.as_ref(),
        )
        .await
    }

    /// Makes `store` hold the copy published last and returns its revision, which the store does
    /// not hold when it has a later one.
    ///
    /// A replica and a handoff read a copy from the store alone, in pieces, so a branch can keep
    /// more records waiting than any memory class of its node holds and still be copied.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a replica's request and a handoff persist an immutable generation before \
                      they read it back"
        )
    )]
    pub(super) async fn store_newest(
        &self,
        store: &Arc<RuntimeStateStore>,
        executor: &Executor,
        staging: &SnapshotStaging,
    ) -> RuntimeStateResult<CheckpointRevision> {
        let newest = self.published_revision();
        let stored = self
            .store_after(None, store, executor, staging)
            .await
            .change_context(RuntimeStateOperationError::Persistence)?;
        if let Some(stored) = stored {
            self.generations.record_persisted(stored.lsm);
            return Ok(stored);
        }
        Ok(newest)
    }

    /// Makes `store` hold the copy published last when its revision is after `after_lsm`, and
    /// returns that revision, or nothing when there was none or the store already holds a later
    /// one. A copy the store holds already is not encoded again.
    ///
    /// A copy whose records fit one snapshot section is encoded whole and written as one value. A
    /// larger one is written in pieces. It uses the staging disk when there is room and the
    /// state store when there is no room for a staged file.
    pub(super) async fn store_after(
        &self,
        after_lsm: Option<u64>,
        store: &Arc<RuntimeStateStore>,
        executor: &Executor,
        staging: &SnapshotStaging,
    ) -> Result<Option<CheckpointRevision>, Report<RuntimePersistenceError>> {
        let Some(published) = self.generations.load_after(after_lsm) else {
            return Ok(None);
        };
        let revision = self.revision_of(&published);
        if store.latest_checkpoint_revision(&self.placement)? == Some(revision) {
            return Ok(Some(revision));
        }
        let section = executor.limits().snapshot_section_bytes.as_u64();
        match &published.value {
            None => {
                let payload = frame::empty_copy(revision.lsm, executor)
                    .change_context(RuntimePersistenceError::CorrelatorSnapshot)?;
                return self.store_whole(revision, payload, store, executor).await;
            }
            Some(PublishedCorrelatorRecords::Sealed(copy)) => {
                let length: u64 = copy.bytes.len().arch_into();
                if length <= section {
                    let payload = copy.bytes.clone();
                    return self.store_whole(revision, payload, store, executor).await;
                }
                RuntimeStateStore::save_laid_out(
                    store,
                    staging,
                    &self.placement,
                    revision,
                    &frame::SealedCorrelatorCopy(&copy.bytes),
                    executor,
                )
                .await?;
            }
            Some(PublishedCorrelatorRecords::Live(records)) => {
                let copy = self
                    .collect(records, revision)
                    .await
                    .change_context(RuntimePersistenceError::CorrelatorSnapshot)?;
                if let Some(retained) = records.retained_within(section).await {
                    let copy = &copy;
                    let share = whole_copy_share(retained, executor);
                    return executor
                        .within_allowance(
                            nervix_execution::DataKind::Quiesce,
                            share,
                            |bulk| async move {
                                let (payload, charge) = copy
                                    .encode(&bulk)
                                    .await
                                    .change_context(RuntimePersistenceError::CorrelatorSnapshot)?;
                                // The write's own charge covers the payload, and nothing else can take
                                // the share's room in between.
                                drop(charge);
                                self.store_whole(revision, payload, store, &bulk).await
                            },
                        )
                        .await
                        .change_context(RuntimePersistenceError::StorageAdmission)?;
                }
                let planned = copy
                    .plan(executor)
                    .await
                    .change_context(RuntimePersistenceError::CorrelatorSnapshot)?;
                RuntimeStateStore::save_laid_out(
                    store,
                    staging,
                    &self.placement,
                    revision,
                    &planned,
                    executor,
                )
                .await?;
            }
        }
        Ok(Some(revision))
    }

    /// Writes `payload`, the whole copy at `revision`, as one value.
    async fn store_whole(
        &self,
        revision: CheckpointRevision,
        payload: Vec<u8>,
        store: &RuntimeStateStore,
        executor: &Executor,
    ) -> Result<Option<CheckpointRevision>, Report<RuntimePersistenceError>> {
        let working = RuntimeStateStore::bounded_snapshot_working_bytes(payload.len().arch_into())?;
        let charge = executor
            .reserve(nervix_execution::DataKind::Quiesce, working)
            .await
            .change_context(RuntimePersistenceError::StorageAdmission)?;
        let entry = PersistedRuntimeStateEntry {
            lineage: revision.lineage,
            lsm: revision.lsm,
            payload,
        };
        let written = store
            .persist_owned_snapshot(&self.placement, entry, charge)
            .await?;
        Ok(written.then_some(revision))
    }
}

impl BranchSnapshotCodec for CorrelatorSnapshotCodec {
    type Published = Option<PublishedCorrelatorRecords>;

    async fn persist_after(
        state: &ReplicatedCorrelatorState,
        after_lsm: u64,
        store: &Arc<RuntimeStateStore>,
        executor: &Executor,
        staging: &SnapshotStaging,
    ) -> RuntimeStateResult<Option<u64>> {
        let written = state
            .store_after(Some(after_lsm), store, executor, staging)
            .await
            .change_context(RuntimeStateOperationError::Persistence)?;
        Ok(written.map(|revision| revision.lsm))
    }
}

/// What a branch may still publish of the records it keeps waiting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Publishing {
    /// Every record that waits.
    Waiting,
    /// Nothing for now. A planned move carries the empty copy the branch published for it. The
    /// records that still wait are cut once the move is committed, and are published again when it
    /// is abandoned.
    HandedOver,
    /// Nothing. The branch ended: it published that no record waits any more, or an enforced stop
    /// left its last copy as it was.
    Ended,
}

/// The task-side half of a correlator branch's saved copies: what its branch task publishes of the
/// records it keeps waiting, when it takes the last copy back, and whether the records that came
/// back from one may leave the branch.
///
/// Only a running branch leaves its records behind, for the branch that continues it after its
/// server was lost. A branch that ends in order cuts and reports the records it holds, so it
/// withdraws its copy first, and none of them is both refused to its source and restored.
#[derive(Debug)]
pub(in crate::runtime) struct WaitingRecordsPublisher {
    publication: Arc<ReplicatedCorrelatorState>,
    layout: Arc<CorrelatorStateLayout>,
    incarnation: u64,
    publishing: Publishing,
    release: HeldRelease,
}

impl WaitingRecordsPublisher {
    /// The publisher of a branch of `incarnation` before any record waits in it.
    fn new(
        publication: Arc<ReplicatedCorrelatorState>,
        layout: Arc<CorrelatorStateLayout>,
        incarnation: u64,
    ) -> Self {
        Self {
            publication,
            layout,
            incarnation,
            publishing: Publishing::Waiting,
            release: HeldRelease::default(),
        }
    }

    /// The publisher of a branch of `incarnation`, whose records from the copy published last wait
    /// again in `state`, in the order they arrived and with the time they arrived at.
    ///
    /// The branch continues as [`BranchLifetime::opening`] decides: from a copy its own lifetime
    /// published. A copy an earlier lifetime left is withdrawn, so a returning key never finds its
    /// predecessor's records, and one a later lifetime published stays for the branch it belongs
    /// to. Every record gets a root of its own from `roots`, as the record it stands for had, so a
    /// drain and a backup wait for it.
    ///
    /// The domain can have started again at an earlier time than the copy was taken at. A record
    /// that arrived later than `clock` reads now then counts as arriving now, so it waits for its
    /// partner no longer than a record that arrives now does.
    ///
    /// The partition can have removed the branch since its copy was taken. None of the records
    /// that came back leaves the branch before its unit found it in the partition's list.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a branch opens its saved copy once, before its task takes any input"
        )
    )]
    pub(in crate::runtime) async fn restore(
        publication: Arc<ReplicatedCorrelatorState>,
        layout: Arc<CorrelatorStateLayout>,
        incarnation: u64,
        state: &mut CorrelatorBranchState,
        roots: &NewRowRoots,
        clock: &DomainClock,
        executor: &Executor,
    ) -> Result<Self, Report<CorrelatorSnapshotError>> {
        // Records the previous task for the branch took in and never published ended with it.
        publication.generations.discard_live_changes();
        let mut publisher = Self::new(publication, layout, incarnation);
        let published = publisher.publication.generations.load();
        let Some(copy) = &published.value else {
            return Ok(publisher);
        };
        match publisher.lifetime().opening(copy.lifetime()) {
            StateOpening::Continue => {}
            StateOpening::Leave => return Ok(publisher),
            StateOpening::Withdraw => {
                publisher.publication.publish(None);
                return Ok(publisher);
            }
        }
        let now = clock
            .snapshot()
            .change_context(CorrelatorSnapshotError::Clock)?
            .now();
        let mut waiting = WaitingAgain {
            state,
            branch: &publisher.publication.placement.branch_key,
            roots,
            now,
            units: CooperativeUnits::new(),
        };
        match copy {
            PublishedCorrelatorRecords::Live(records) => {
                for side in CorrelatorSide::BOTH {
                    let records = records.side(side).entries();
                    waiting.resume(side, records.into_iter().cloned()).await;
                }
            }
            PublishedCorrelatorRecords::Sealed(copy) => {
                let opened = publisher
                    .open(copy, published.revision, waiting.state, executor)
                    .await?;
                waiting.resume(CorrelatorSide::Left, opened.left).await;
                waiting.resume(CorrelatorSide::Right, opened.right).await;
            }
        }
        // Only a parametrized branch can have been removed since its copy was taken.
        let parametrized = publisher.publication.placement.branch_key.is_some();
        if parametrized && state.waiting_records() > 0 {
            publisher.release.await_listing();
        }
        Ok(publisher)
    }

    /// Whether a waiting record may leave the branch, in a pair or through its timeout action.
    pub(in crate::runtime) fn may_release(&self) -> bool {
        self.release.is_open()
    }

    /// The signal the waiting records wait for, while none of them may leave.
    pub(in crate::runtime) fn awaited_listing(&self) -> Option<BranchListing> {
        self.release.awaited_listing()
    }

    /// The branch's partition lists the branch, so the records it continued with are its own.
    pub(in crate::runtime) fn listed(&mut self) {
        self.release.open();
    }

    pub(in crate::runtime) fn publication(&self) -> &Arc<ReplicatedCorrelatorState> {
        &self.publication
    }

    /// The lifetime of the branch key this branch belongs to.
    fn lifetime(&self) -> BranchLifetime {
        BranchLifetime::new(Some(self.incarnation))
    }

    /// Starts a branch whose key just appeared: a copy another lifetime of the key left is
    /// withdrawn. The partition's list names a branch before a unit creates it.
    pub(in crate::runtime) fn begin(&mut self) {
        self.listed();
        let published = self.publication.generations.load();
        let Some(copy) = &published.value else {
            return;
        };
        if self.lifetime().beginning(copy.lifetime()) == StateOpening::Withdraw {
            self.publication.publish(None);
        }
    }

    /// Records that a record started or stopped waiting since the last publication, which costs
    /// the branch one load once it is recorded.
    pub(in crate::runtime) fn changed(&self) {
        self.publication.generations.mark_live_dirty();
    }

    /// Publishes the records that wait now. A branch that holds none publishes that once, also when
    /// it never published before: a server that takes over then finds a copy that names no record,
    /// and reports only a branch whose copy is missing. An idle branch writes nothing, and neither
    /// does one that ended. One that handed over its records stays changed until
    /// [`Self::take_back`].
    pub(in crate::runtime) fn publish(&self, state: &mut CorrelatorBranchState) {
        match self.publishing {
            Publishing::Waiting => {}
            Publishing::HandedOver => return,
            Publishing::Ended => {
                self.publication.generations.discard_live_changes();
                return;
            }
        }
        let published = self.publication.generations.load();
        if let Some(copy) = &published.value
            && self.lifetime().sees(copy.lifetime()) == PublishedLifetime::Later
        {
            self.publication.generations.discard_live_changes();
            return;
        }
        let (left, right) = state.held_snapshots();
        if left.is_empty() && right.is_empty() {
            if published.revision == 0 {
                self.publication.publish(None);
            } else {
                self.withdraw();
            }
            return;
        }
        let records = WaitingRecords {
            incarnation: self.incarnation,
            left,
            right,
            layout: self.layout.clone(),
        };
        self.publication
            .publish(Some(PublishedCorrelatorRecords::Live(records)));
    }

    /// Publishes that no record is left, unless nothing is published or the copy belongs to a
    /// later lifetime of the key.
    fn withdraw(&self) {
        let published = self.publication.generations.load();
        if let Some(copy) = &published.value
            && self.lifetime().removal(copy.lifetime()) == StateRemoval::Withdraw
        {
            self.publication.publish(None);
            return;
        }
        self.publication.generations.discard_live_changes();
    }

    /// Withdraws the copy as the last publication of a branch that ends in order or that its
    /// partition removed. The branch cuts and reports the records it still holds, so none of them
    /// may come back from a copy.
    pub(in crate::runtime) fn end(&mut self) {
        self.publishing = Publishing::Ended;
        self.withdraw();
    }

    /// Leaves the last copy as it is and publishes nothing more. An enforced stop ended the branch,
    /// and the next branch of its key continues with the records of that copy.
    pub(in crate::runtime) fn leave(&mut self) {
        self.publishing = Publishing::Ended;
        self.publication.generations.discard_live_changes();
    }

    /// Withdraws the copy for the handoff that captures it next, since the branch cuts and reports
    /// its records when the move commits. The branch publishes nothing more while its unit is
    /// frozen, so no later copy brings back a record the move cuts. It stays changed while records
    /// wait in `state`, for [`Self::take_back`].
    pub(in crate::runtime) fn hand_over(&mut self, state: &CorrelatorBranchState) {
        self.publishing = Publishing::HandedOver;
        self.withdraw();
        if state.waiting_records() > 0 {
            self.changed();
        }
    }

    /// The branch's unit takes work again, so the planned move the branch handed its records over
    /// for was abandoned: its next publication holds them again.
    pub(in crate::runtime) fn take_back(&mut self) {
        if self.publishing == Publishing::HandedOver {
            self.publishing = Publishing::Waiting;
        }
    }

    /// Decodes and checks `copy`, published at `revision`, whole before any of its records waits
    /// again, so a copy that cannot be read leaves `state` without a record or a root of it.
    ///
    /// What the decoded rows keep, with the lists of the records, is one state-read charge, taken
    /// before any bulk charge and given back once the records wait. Each table section is a bulk
    /// charge of its own, which ends when its rows are read.
    async fn open(
        &self,
        copy: &SealedRecords,
        revision: u64,
        state: &CorrelatorBranchState,
        executor: &Executor,
    ) -> Result<OpenedCopy, Report<CorrelatorSnapshotError>> {
        let admission = CorrelatorSnapshotError::Admission;
        let branch = &self.publication.placement.branch_key;
        let Some(parts) = FramedCopy::read(&copy.bytes, executor)?.parts(executor)? else {
            return Err(invalid(SavedIssue::NoRecords));
        };
        if parts.incarnation != copy.incarnation {
            return Err(invalid(SavedIssue::Incarnation));
        }
        let left = ClosedRows::of(CorrelatorSide::Left, parts.left, &self.layout, executor)?;
        let right = ClosedRows::of(CorrelatorSide::Right, parts.right, &self.layout, executor)?;
        let kept = kept_records_bytes(&left, &right).ok_or_else(|| Report::new(admission))?;
        let share = executor
            .reserve(MemoryClass::StateRead, kept)
            .await
            .change_context(admission)?;
        let (left_share, share) = share.split(left.kept).change_context(admission)?;
        let (right_share, lists) = share.split(right.kept).change_context(admission)?;
        let mut left_rows = left.open(left_share, copy, revision, executor).await?;
        let mut right_rows = right.open(right_share, copy, revision, executor).await?;

        let mut observed = Vec::new();
        for section in &parts.observed {
            nervix_primitives::task::consume_budget().await;
            let schema = self.layout.observed();
            let opened =
                OpenedSection::open(executor, schema, SavedPart::ObservedValues, section).await?;
            for values in opened.observed_values().await? {
                observed.push(state.side_inputs(values));
            }
        }
        let unobserved = state.side_inputs(HashMap::default());

        let mut opened_left = Vec::with_capacity(left_rows.records.len());
        let mut opened_right = Vec::with_capacity(right_rows.records.len());
        let mut backings = ArrowBackings::default();
        let mut batches = HashSet::default();
        let mut units = CooperativeUnits::new();
        let mut rows = left_rows
            .records
            .drain(..)
            .map(|row| (CorrelatorSide::Left, row))
            .chain(
                right_rows
                    .records
                    .drain(..)
                    .map(|row| (CorrelatorSide::Right, row)),
            );
        for section in &parts.waiting {
            nervix_primitives::task::consume_budget().await;
            let schema = self.layout.waiting();
            let opened =
                OpenedSection::open(executor, schema, SavedPart::WaitingOrder, section).await?;
            for waiting in opened.waiting_rows().await? {
                units.item().await;
                let Some((side, record)) = rows.next() else {
                    return Err(invalid(SavedIssue::RowCount));
                };
                if record.branch != *branch {
                    return Err(invalid(SavedIssue::BranchKey));
                }
                let materialized_state = match waiting.observed {
                    None => unobserved.clone(),
                    Some(place) => {
                        let place: usize =
                            usize::try_from(place).map_err(|_| invalid(SavedIssue::ObservedRow))?;
                        let Some(inputs) = observed.get(place) else {
                            return Err(invalid(SavedIssue::ObservedRow));
                        };
                        inputs.clone()
                    }
                };
                state.count_restored_key(&waiting.key);
                if batches.insert(Arc::as_ptr(record.row.batch()).addr()) {
                    backings.include_batch(record.row.batch().batch());
                }
                let record = HeldCorrelatorRecord {
                    row: record.row,
                    received_at: waiting.received_at,
                    key: waiting.key,
                    materialized_state,
                };
                match side {
                    CorrelatorSide::Left => opened_left.push(record),
                    CorrelatorSide::Right => opened_right.push(record),
                }
            }
        }
        drop(rows);
        if self.publication.held_state.is_some() {
            // The decoded columns are the live branch's from here on, so they count as its rows.
            backings.claim(&HeldArrowPool::of(executor));
        }
        Ok(OpenedCopy {
            left: opened_left,
            right: opened_right,
            _rows: [left_rows, right_rows],
            _lists: lists,
        })
    }
}

/// What the decoded rows of both sides and the lists of their records keep, or nothing when that
/// is more than a length can say.
fn kept_records_bytes(left: &ClosedRows<'_>, right: &ClosedRows<'_>) -> Option<u64> {
    let records = left.side.records.checked_add(right.side.records)?;
    let lists = records.checked_mul(slots::<HeldCorrelatorRecord>(1))?;
    left.kept.checked_add(right.kept)?.checked_add(lists)
}

/// The records of a stored copy before any of them waits again, with the state-read memory their
/// rows and lists were admitted under.
struct OpenedCopy {
    left: Vec<HeldCorrelatorRecord>,
    right: Vec<HeldCorrelatorRecord>,
    _rows: [RestoredMaterializedSnapshot; 2],
    _lists: Reservation,
}

/// One side's rows in a stored copy before they are decoded, and what they keep once they are.
struct ClosedRows<'a> {
    part: SavedPart,
    schema: &'a nervix_primitives::sync::StdArc<arrow_schema::Schema>,
    side: SidePart<'a>,
    opening: ContainerOpening,
    kept: u64,
}

impl<'a> ClosedRows<'a> {
    fn of(
        side: CorrelatorSide,
        rows: SidePart<'a>,
        layout: &'a CorrelatorStateLayout,
        executor: &Executor,
    ) -> Result<Self, Report<CorrelatorSnapshotError>> {
        let part = SavedPart::rows(side);
        let undecoded = CorrelatorSnapshotError::Decode { part };
        let schema = layout.rows(side);
        let opening =
            ContainerOpening::of_container(executor, schema, rows.container, RestoredRows::Window)
                .change_context(undecoded)?;
        let kept = opening.kept().change_context(undecoded)?;
        Ok(Self {
            part,
            schema,
            side: rows,
            opening,
            kept,
        })
    }

    /// Decodes the rows within `share`, refusing rows of another publication than `copy`'s at
    /// `revision`.
    async fn open(
        self,
        share: Reservation,
        copy: &SealedRecords,
        revision: u64,
        executor: &Executor,
    ) -> Result<RestoredMaterializedSnapshot, Report<CorrelatorSnapshotError>> {
        let opened = RestoredMaterializedSnapshot::open_window(
            executor,
            self.schema,
            self.side.container,
            self.opening,
            share,
        )
        .await
        .change_context(CorrelatorSnapshotError::Decode { part: self.part })?;
        if opened.revision != revision {
            return Err(invalid(SavedIssue::Revision));
        }
        if opened.branch_generation != copy.incarnation {
            return Err(invalid(SavedIssue::Incarnation));
        }
        let records: u64 = opened.records.len().arch_into();
        if records != self.side.records {
            return Err(invalid(SavedIssue::RowCount));
        }
        Ok(opened)
    }
}

/// A restored branch while its records start waiting again.
struct WaitingAgain<'a> {
    state: &'a mut CorrelatorBranchState,
    branch: &'a Option<BranchKey>,
    roots: &'a NewRowRoots,
    /// The domain's time as the branch continues. No record arrived later.
    now: Timestamp,
    units: CooperativeUnits,
}

impl WaitingAgain<'_> {
    /// Makes `records` wait on `side` behind the records already waiting there, each under a root
    /// of its own.
    async fn resume(
        &mut self,
        side: CorrelatorSide,
        records: impl IntoIterator<Item = HeldCorrelatorRecord>,
    ) {
        for record in records {
            self.units.item().await;
            let message = RelayMessage {
                key: self.branch.clone(),
                record: record.row,
                acks: self.roots.start(WorkOrigin::Accepted),
            };
            let pending = CorrelatorPendingMessage::arriving(
                record.received_at.min(self.now),
                message,
                record.materialized_state,
            );
            self.state.wait_on(side, record.key, pending);
        }
    }
}

/// Report at `info` that a restore of `correlator` in `domain` continued `branches` branches with
/// the waiting records of their last copies.
///
/// A copy lacks the records its branch took in after it. A source that was not answered for them
/// sends them again, and those of any other source are lost.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "one processor restore reports the branches it continued once"
    )
)]
pub(super) fn report_continued_branches(
    domain: &DomainName,
    correlator: &ModelName,
    branches: usize,
) {
    if branches == 0 {
        return;
    }
    info!(
        domain = domain.as_str(),
        correlator = correlator.as_str(),
        branches,
        "correlator branches continued with the waiting records of their last copies; a record a \
         branch took in after its copy is lost unless its source sends it again"
    );
}

/// Report at `info` the `branches` branches of `correlator` in `domain` that ended although a
/// restore had brought them back with waiting records, because their parametrizer partition's list
/// of branches does not name them.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "one processor restore compares its branches with their partition's list once"
    )
)]
pub(super) fn report_lost_branches(domain: &DomainName, correlator: &ModelName, branches: usize) {
    if branches == 0 {
        return;
    }
    info!(
        domain = domain.as_str(),
        correlator = correlator.as_str(),
        branches,
        "correlator branches ended because their parametrizer's list of branches does not name \
         them; every waiting record their copies held is lost"
    );
}
