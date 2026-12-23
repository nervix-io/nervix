//! The rows a reorderer branch holds, as the branch publishes them and a node stores them.
//!
//! Layer: data plane.
//! - **Owns.** One publication of what a reorderer branch holds, encoding it into a stored copy in
//!   memory or in one staged file, opening a copy again, and its persistence.
//! - **Depends on.** The shared replicated branch-state owner, the journal of held rows, sealed
//!   Arrow containers, typed key columns and the bounded executor.
//! - **Must not know.** When a route releases its rows, acknowledgements, Plexus text or placement
//!   decisions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns published generations of held rows")
)]
#![cfg_attr(
    nervix_lint,
    nervix::input(plans, reason = "copies follow validated schemas and typed placements")
)]

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
pub(super) mod fixture;
mod frame;
mod portions;
#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod properties;
mod restore;
mod sealed;
#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;

use arch_into::ArchInto as _;
use arrow_schema::{Field as ArrowField, FieldRef, Schema as ArrowSchema};
use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_execution::{Executor, MemoryClass, Reservation};
use nervix_models::{CheckpointRevision, ParseAsType, RelayName, Timestamp};
use nervix_primitives::sync::{Arc, StdArc};

use self::{frame::FramedSections, portions::HeldPortion, sealed::PlannedCopy};
use super::{
    HeldReordererBatch, HeldRowsSnapshot, PersistedRuntimeStateEntry, RuntimePersistenceError,
    RuntimeStateOperationError, RuntimeStatePlacement, RuntimeStateResult, RuntimeStateStore,
    published_generation::{Generation, PublishedGenerations},
    replicated_branch_state::{BranchSnapshotCodec, ReplicatedBranchState},
    snapshot_staging::{SnapshotStaging, StagedArtifact, StagingAttempt, StagingReservation},
};
use crate::{registry::ProcessorKeyPlan, runtime_schema::CompiledSchema};

/// What one reorderer branch keeps beyond the branch task that holds its rows.
///
/// The held rows belong to that task, which releases them without a lock and publishes what it
/// holds here. The snapshot task persists the newest publication, replicas receive it, and the next
/// task for the same branch continues from it.
pub(super) type ReplicatedReordererState = ReplicatedBranchState<ReordererSnapshotCodec>;

/// The held rows' published views and their bounded encoding.
#[derive(Debug)]
pub(super) struct ReordererSnapshotCodec;

/// The section of a reorderer copy an operation worked on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
pub(super) enum ReordererSnapshotSection {
    #[strum(serialize = "header")]
    Header,
    #[strum(serialize = "route table")]
    Routes,
    #[strum(serialize = "held rows")]
    Rows,
    #[strum(serialize = "row order")]
    Order,
    #[strum(serialize = "container")]
    Container,
}

/// What a reorderer copy states that no branch could have published.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(super) enum ReordererSnapshotIssue {
    #[error("its frame is not a reorderer copy's")]
    Frame,
    #[error("its header exceeds the node's snapshot header limit")]
    HeaderLimit,
    #[error("its route table exceeds one snapshot section")]
    RouteTableLimit,
    #[error("its sections do not span exactly its bytes")]
    Length,
    #[error("its revision is not the one it is stored under")]
    Revision,
    #[error("its containers belong to another branch lifetime or revision")]
    Lifetime,
    #[error("its containers hold another number of rows than its header states")]
    RowCount,
    #[error("one of its rows names a branch of its own")]
    RowBranch,
    #[error("its rows are not in the order they arrived")]
    ArrivalOrder,
    #[error("its routes hold more rows than the branch, or leave rows no route holds")]
    RouteRows,
    #[error("a held batch and its order disagree about its rows or key fields")]
    OrderShape,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(super) enum ReordererSnapshotError {
    #[error("failed to encode the {section} of a reorderer copy")]
    Encode { section: ReordererSnapshotSection },
    #[error("failed to decode the {section} of a reorderer copy")]
    Decode { section: ReordererSnapshotSection },
    #[error("a reorderer copy is invalid: {issue}")]
    Invalid { issue: ReordererSnapshotIssue },
    #[error("the memory of a reorderer copy was not admitted")]
    Admission,
    #[error("the work on a reorderer copy did not run")]
    Execution,
}

type SnapshotResult<T> = error_stack::Result<T, ReordererSnapshotError>;

impl ReordererSnapshotIssue {
    fn report(self) -> Report<ReordererSnapshotError> {
        Report::new(ReordererSnapshotError::Invalid { issue: self })
    }
}

/// The order container's column of arrival sequences. No Plexus identifier holds a dot, so neither
/// this name nor the ones below can be a field of an order key.
const ARRIVAL_SEQUENCE_COLUMN: &str = "held.arrival_sequence";
/// The order container's column of the times the branch took each row in.
const RECEIVED_AT_COLUMN: &str = "held.received_at";
/// How many columns the order container holds ahead of the fields of the order key.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the persisted order container holds the arrival sequence and the received time \
                  ahead of the order key"
    )
)]
const ORDER_COLUMNS_BEFORE_KEY: usize = 2;

/// What a branch's held rows are: rows of the reorderer's input relays, each with its arrival
/// sequence, received time and order key beside it.
///
/// A copy holds the two as separate containers, because the decoded columns of one section share
/// one allocation: a restored branch reads the order into its typed keys and frees the container,
/// while the rows stay in the one it holds.
#[derive(Debug, PartialEq)]
pub(super) struct HeldRowSchemas {
    input: Arc<CompiledSchema>,
    order: StdArc<ArrowSchema>,
}

impl HeldRowSchemas {
    /// The held rows of a reorderer that reads relays of `input` and orders by `order_by`.
    pub(super) fn new(input: Arc<CompiledSchema>, order_by: &ProcessorKeyPlan) -> Self {
        let key = crate::runtime_schema::compile_schema(order_by.schema.as_ref()).arrow_schema();
        let key = key.fields();
        let columns = key
            .len()
            .checked_add(ORDER_COLUMNS_BEFORE_KEY)
            .assured("an order key's fields are far fewer than usize::MAX");
        let mut order = Vec::with_capacity(columns);
        order.push(ArrowField::new(
            ARRIVAL_SEQUENCE_COLUMN,
            ParseAsType::U64.arrow_data_type(),
            false,
        ));
        order.push(ArrowField::new(
            RECEIVED_AT_COLUMN,
            ParseAsType::Datetime.arrow_data_type(),
            false,
        ));
        for field in key {
            let name = format!("key.{}", field.name());
            order.push(ArrowField::new(name, field.data_type().clone(), true));
        }
        Self {
            input,
            order: StdArc::new(ArrowSchema::new(order)),
        }
    }

    /// The schema of the relays the reorderer reads.
    pub(super) fn input(&self) -> &Arc<CompiledSchema> {
        &self.input
    }

    /// The columns of the rows container.
    fn rows(&self) -> StdArc<ArrowSchema> {
        self.input.arrow_schema()
    }

    /// The fields of the order key, in the order they compare.
    fn key_fields(&self) -> &[FieldRef] {
        self.order
            .fields()
            .get(ORDER_COLUMNS_BEFORE_KEY..)
            .assured("the constructor puts both leading columns ahead of the key")
    }
}

/// What one output route holds: the newest batches its branch took.
///
/// Every batch a branch takes in reaches every route, and a route releases everything it holds at
/// once, so what a route holds is always the end of the branch's arrival order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct HeldRoute {
    pub(super) relay: RelayName,
    /// How many of the newest batches the route holds.
    pub(super) batches: usize,
    /// The rows of those batches.
    pub(super) rows: u64,
    /// When the route's flush releases what it holds, in the domain clock's time, apart from
    /// `MAX TIME`, or nothing while no flush is due.
    pub(super) flush_at: Option<Timestamp>,
}

/// What one reorderer branch held at the end of one of its events.
#[derive(Debug, Clone)]
pub(super) struct ReordererGeneration {
    /// The lifetime of the branch key that held the rows.
    pub(super) incarnation: u64,
    /// The arrival sequence the branch's next row takes.
    pub(super) next_arrival_sequence: u64,
    /// Every batch any route holds, in the order they arrived, each once.
    pub(super) batches: HeldRowsSnapshot<HeldReordererBatch>,
    pub(super) routes: Vec<HeldRoute>,
    pub(super) schemas: Arc<HeldRowSchemas>,
}

impl ReordererGeneration {
    pub(super) fn holds_rows(&self) -> bool {
        !self.batches.is_empty()
    }

    /// The private storage of this publication itself. The rows, their order and the journal that
    /// lists them count where they are held.
    pub(super) fn owner_bytes(&self) -> u64 {
        super::state_memory::slots::<HeldRoute>(self.routes.capacity())
    }
}

/// A stored copy of one generation, ready to be written.
enum ReordererCopy {
    /// A copy small enough to encode in memory, written as one value, with the charge that covers
    /// it until it is written.
    Resident {
        payload: Vec<u8>,
        charge: Reservation,
    },
    /// A copy sealed into one staged file, published in segments.
    Sealed(StagedArtifact),
}

impl ReordererCopy {
    /// Encode what `generation` holds at `revision`.
    ///
    /// Rows that fit one snapshot section are encoded in memory. More are sealed one portion at a
    /// time into one file of the staging area, so the size of that area bounds what a branch can
    /// hold and still copy, never a memory class.
    ///
    /// The file takes `room`, which the caller waited for, or what the area has now. Without either
    /// nothing is encoded, and the answer is how much room to wait for.
    async fn of(
        generation: Option<&ReordererGeneration>,
        revision: u64,
        executor: &Executor,
        staging: &SnapshotStaging,
        room: Option<StagingReservation>,
    ) -> SnapshotResult<StagingAttempt<Self>> {
        let Some(generation) = generation else {
            drop(room);
            let empty = Self::empty(revision, executor).await?;
            return Ok(StagingAttempt::Finished(empty));
        };
        let portions = HeldPortion::of(generation, executor)?;
        let fits_in_memory = match portions.as_slice() {
            [] => true,
            [portion] => portion.fits_in_memory(executor),
            _ => false,
        };
        if fits_in_memory {
            // Other files take the room while this copy waits for memory.
            drop(room);
            let portion = portions.into_iter().next().unwrap_or_default();
            let resident = Self::resident(generation, revision, portion, executor).await?;
            return Ok(StagingAttempt::Finished(resident));
        }
        let planned = PlannedCopy::of(generation, revision, portions, executor).await?;
        let room = staging
            .room_now(room, planned.bound())
            .change_context(ReordererSnapshotError::Execution)?;
        match room {
            StagingAttempt::Finished(room) => {
                let artifact = planned.seal_into(room, executor).await?;
                Ok(StagingAttempt::Finished(Self::Sealed(artifact)))
            }
            StagingAttempt::Short { needed } => Ok(StagingAttempt::Short { needed }),
        }
    }

    /// The copy of a branch that has ended, or handed over what it held, without rows of its own.
    async fn empty(revision: u64, executor: &Executor) -> SnapshotResult<Self> {
        let sections = FramedSections::empty(revision, executor)?;
        let working = RuntimeStateStore::bounded_snapshot_working_bytes(sections.length()?)
            .change_context(ReordererSnapshotError::Admission)?;
        let charge = executor
            .reserve(MemoryClass::Bulk, working)
            .await
            .change_context(ReordererSnapshotError::Admission)?;
        Self::assembled(sections, &[], charge).await
    }

    /// Encode `portion`, everything `generation` holds, in memory.
    ///
    /// The portion's columns are charged to the state-read class, which is taken before the bulk
    /// class. Both containers and the copy they are joined into are one share of the bulk class,
    /// taken while holding nothing of it, so a full class holds the copy back and never refuses it.
    async fn resident(
        generation: &ReordererGeneration,
        revision: u64,
        portion: HeldPortion,
        executor: &Executor,
    ) -> SnapshotResult<Self> {
        let share = portion.resident_share(executor);
        let row_count = portion.row_count();
        let laid_out = portion.lay_out(generation, revision, executor).await?;
        let laid_out = &laid_out;
        executor
            .within_allowance(MemoryClass::Bulk, share, |bulk| async move {
                let rows = laid_out
                    .rows
                    .encode_resident_container(&bulk)
                    .await
                    .change_context(ReordererSnapshotError::Encode {
                        section: ReordererSnapshotSection::Rows,
                    })?
                    .bytes;
                let order = laid_out
                    .order
                    .encode_resident_container(&bulk)
                    .await
                    .change_context(ReordererSnapshotError::Encode {
                        section: ReordererSnapshotSection::Order,
                    })?
                    .bytes;
                let sections = FramedSections::of(
                    generation,
                    revision,
                    row_count,
                    rows.len().arch_into(),
                    order.len().arch_into(),
                    &bulk,
                )?;
                let working = RuntimeStateStore::bounded_snapshot_working_bytes(sections.length()?)
                    .change_context(ReordererSnapshotError::Admission)?;
                let charge = bulk
                    .reserve(MemoryClass::Bulk, working)
                    .await
                    .change_context(ReordererSnapshotError::Admission)?;
                Self::assembled(sections, &[rows.as_ref(), order.as_ref()], charge).await
            })
            .await
            .change_context(ReordererSnapshotError::Admission)?
    }

    /// Join `sections` and the containers behind them under `charge`, which also covers the store's
    /// own copy of the result while it is written.
    ///
    /// The bytes are copied on the calling task in cooperative units, yielding between them.
    async fn assembled(
        sections: FramedSections,
        containers: &[&[u8]],
        charge: Reservation,
    ) -> SnapshotResult<Self> {
        let length = sections.length()?;
        let capacity = usize::try_from(length).map_err(|_| {
            Report::new(ReordererSnapshotError::Encode {
                section: ReordererSnapshotSection::Container,
            })
        })?;
        let unit: usize = nervix_execution::COOPERATIVE_UNIT_BYTES.arch_into();
        let mut payload = Vec::with_capacity(capacity);
        payload.extend_from_slice(sections.leading());
        for container in containers {
            for chunk in container.chunks(unit) {
                payload.extend_from_slice(chunk);
                nervix_execution::yield_unit().await;
            }
        }
        debug_assert_eq!(
            payload.len(),
            capacity,
            "a copy holds exactly the sections its header counted"
        );
        Ok(Self::Resident { payload, charge })
    }
}

impl ReplicatedReordererState {
    /// The state of `placement`, whose newest generation is the stored or transferred copy
    /// `initial`, opened as rows laid out by `schemas`, or nothing.
    ///
    /// Opening a copy answers no waiting caller, so full memory classes and held permits hold it
    /// back rather than failing it.
    pub(super) async fn new(
        placement: RuntimeStatePlacement,
        initial: Option<(PersistedRuntimeStateEntry, Reservation)>,
        schemas: &Arc<HeldRowSchemas>,
        executor: &Executor,
    ) -> Result<Self, Report<RuntimePersistenceError>> {
        let Some((initial, charge)) = initial else {
            return Ok(Self::from_generations(
                placement,
                PublishedGenerations::restored(0, None),
            ));
        };
        let revision = initial.lsm;
        let opened = restore::open(&initial.payload, revision, schemas, executor)
            .await
            .change_context(RuntimePersistenceError::ReordererSnapshot)?;
        drop(initial);
        drop(charge);
        Ok(Self::from_generations(
            placement,
            PublishedGenerations::restored(revision, opened),
        ))
    }

    /// Count the storage of this state's newest generation as the state of its node.
    pub(super) fn counted(self, runtime: &super::Runtime) -> Self {
        self.account(runtime, |generation, memory| {
            memory.add_private(generation.owner_bytes);
            if let Some(held) = &generation.value {
                for batch in held.batches.entries() {
                    memory.include_input(&batch.batch);
                }
            }
        })
    }

    /// Publish that the branch holds nothing, unless its last publication already says so, and
    /// return whether it had to.
    pub(super) fn withdraw_rows(&self) -> bool {
        if self.generations.load().value.is_none() {
            return false;
        }
        self.publish(None);
        true
    }

    /// Make sure this node's store holds the newest publication, and return its revision. A copy too
    /// large for memory waits for the staging room of its file while it holds nothing.
    ///
    /// A replica and a handoff read a copy from the store alone, in pieces, so a branch can hold
    /// more rows than any memory class of its node and still be copied.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a handoff persists an immutable generation before it reads it back"
        )
    )]
    pub(super) async fn store_newest(
        &self,
        store: &RuntimeStateStore,
        executor: &Executor,
        staging: &SnapshotStaging,
    ) -> RuntimeStateResult<CheckpointRevision> {
        let mut room = None;
        loop {
            nervix_primitives::task::consume_budget().await;
            let stored = self
                .store_newest_in(store, executor, staging, room.take())
                .await?;
            match stored {
                StagingAttempt::Finished(revision) => return Ok(revision),
                StagingAttempt::Short { needed } => {
                    let given = staging
                        .reserve(needed)
                        .await
                        .change_context(RuntimeStateOperationError::Persistence)?;
                    room = Some(given);
                }
            }
        }
    }

    /// The newest copy of this state another node can read from this node's store now: the newest
    /// publication, which is stored first, or the copy stored before it where a file would have to
    /// wait for staging room.
    ///
    /// The request of another node never waits for that room. The branch's snapshot task is asked to
    /// store the newest publication ahead of its interval instead, and offers it to the replicas
    /// once it has.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a replica's request persists an immutable generation before it is read back"
        )
    )]
    pub(super) async fn store_newest_now(
        &self,
        store: &RuntimeStateStore,
        executor: &Executor,
        staging: &SnapshotStaging,
    ) -> RuntimeStateResult<CheckpointRevision> {
        match self.store_newest_in(store, executor, staging, None).await? {
            StagingAttempt::Finished(revision) => Ok(revision),
            StagingAttempt::Short { .. } => {
                self.generations
                    .want_persisted(self.generations.load().revision);
                let lineage = self.placement.checkpoint_lineage.current();
                Ok(CheckpointRevision::new(
                    lineage,
                    self.generations.last_persisted_lsm(),
                ))
            }
        }
    }

    /// Store the newest publication unless this node's store holds it already, in `room` where an
    /// earlier attempt waited for it, and return its revision.
    async fn store_newest_in(
        &self,
        store: &RuntimeStateStore,
        executor: &Executor,
        staging: &SnapshotStaging,
        room: Option<StagingReservation>,
    ) -> RuntimeStateResult<StagingAttempt<CheckpointRevision>> {
        let newest = self.generations.load();
        let lineage = self.placement.checkpoint_lineage.current();
        let revision = CheckpointRevision::new(lineage, newest.revision);
        let stored = store
            .latest_checkpoint_revision(&self.placement)
            .change_context(RuntimeStateOperationError::Persistence)?;
        if stored != Some(revision) {
            let written = self
                .write(&newest, revision, store, executor, staging, room)
                .await?;
            if let StagingAttempt::Short { needed } = written {
                return Ok(StagingAttempt::Short { needed });
            }
            self.generations.record_persisted(newest.revision);
        }
        Ok(StagingAttempt::Finished(revision))
    }

    /// Write `published`, one generation of this state, as `revision`, and return whether the store
    /// took it. A store that holds a later revision keeps that one.
    ///
    /// A copy that needs a file takes `room` or what the staging area has now, and otherwise writes
    /// nothing and answers how much room to wait for.
    async fn write(
        &self,
        published: &Generation<Option<ReordererGeneration>>,
        revision: CheckpointRevision,
        store: &RuntimeStateStore,
        executor: &Executor,
        staging: &SnapshotStaging,
        room: Option<StagingReservation>,
    ) -> RuntimeStateResult<StagingAttempt<bool>> {
        let held = published.value.as_ref();
        let copy = ReordererCopy::of(held, revision.lsm, executor, staging, room)
            .await
            .change_context(RuntimeStateOperationError::Persistence)?;
        match copy {
            StagingAttempt::Short { needed } => Ok(StagingAttempt::Short { needed }),
            StagingAttempt::Finished(ReordererCopy::Resident { payload, charge }) => {
                let snapshot = PersistedRuntimeStateEntry {
                    lineage: revision.lineage,
                    lsm: revision.lsm,
                    payload,
                };
                let written = store
                    .persist_owned_snapshot(&self.placement, snapshot, charge)
                    .await
                    .change_context(RuntimeStateOperationError::Persistence)?;
                Ok(StagingAttempt::Finished(written))
            }
            StagingAttempt::Finished(ReordererCopy::Sealed(artifact)) => {
                store
                    .publish_checkpoint_artifact(&self.placement, revision, Arc::new(artifact))
                    .await
                    .change_context(RuntimeStateOperationError::Persistence)?;
                Ok(StagingAttempt::Finished(true))
            }
        }
    }

    /// The copy of a branch that never published anything, for an owner that takes `placement` over
    /// with nothing to continue from.
    pub(super) async fn empty_snapshot(
        placement: &RuntimeStatePlacement,
        executor: &Executor,
    ) -> Result<PersistedRuntimeStateEntry, Report<RuntimePersistenceError>> {
        let copy = ReordererCopy::empty(0, executor)
            .await
            .change_context(RuntimePersistenceError::ReordererSnapshot)?;
        let ReordererCopy::Resident { payload, .. } = copy else {
            return Err(Report::new(RuntimePersistenceError::ReordererSnapshot));
        };
        Ok(PersistedRuntimeStateEntry {
            lineage: placement.checkpoint_lineage.current(),
            lsm: 0,
            payload,
        })
    }
}

impl BranchSnapshotCodec for ReordererSnapshotCodec {
    type Published = Option<ReordererGeneration>;

    async fn persist_after(
        state: &ReplicatedReordererState,
        after_lsm: u64,
        store: &RuntimeStateStore,
        executor: &Executor,
        staging: &SnapshotStaging,
        room: Option<StagingReservation>,
    ) -> RuntimeStateResult<StagingAttempt<Option<u64>>> {
        let Some(published) = state.generations.load_after(Some(after_lsm)) else {
            return Ok(StagingAttempt::Finished(None));
        };
        let lineage = state.placement.checkpoint_lineage.current();
        let revision = CheckpointRevision::new(lineage, published.revision);
        let written = state
            .write(&published, revision, store, executor, staging, room)
            .await?;
        match written {
            StagingAttempt::Finished(true) => {
                Ok(StagingAttempt::Finished(Some(published.revision)))
            }
            StagingAttempt::Finished(false) => Ok(StagingAttempt::Finished(None)),
            StagingAttempt::Short { needed } => Ok(StagingAttempt::Short { needed }),
        }
    }
}
