//! Published branch-local window state and its sealed snapshot codec.
//!
//! Layer: data plane.
//! - **Owns.** The immutable window snapshot codec, bounded Arrow and typed snapshot sections,
//!   and restoration against a branch lifetime.
//! - **Depends on.** The shared replicated branch-state owner, window accumulator plans, Arrow
//!   row views, and the bulk executor.
//! - **Must not know.** Plexus text, connector protocols, control-plane transactions, or ACK state.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

pub(in crate::runtime) mod layout;

use arrow_schema::Schema as ArrowSchema;
use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_branches::{BranchLifetime, StateOpening};
use nervix_execution::{
    BudgetedBuffer, ChargedBytes, CpuForm, CpuSemaphore, Executor, MemoryClass, Reservation,
};
use nervix_models::Timestamp;
use nervix_primitives::sync::{Arc, StdArc};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

use super::{
    PersistedRuntimeStateEntry, RuntimePersistenceError, RuntimeStateOperationError,
    RuntimeStatePlacement, RuntimeStateResult, RuntimeStateStore, WindowAccumulatorPlan,
    WindowProcessorError, WindowProcessorState,
    materialized_snapshot::{
        ContainerOpening, MaterializedGeneration, MaterializedGenerationRecord,
        RestoredMaterializedSnapshot, RestoredRows, SealedContainerPieces, decode_aligned_rkyv,
    },
    published_generation::{Generation, PublishedGenerations},
    replicated_branch_state::{BranchSnapshotCodec, ReplicatedBranchState},
    snapshot_staging::{SnapshotStaging, StagedArtifact, StagedPieces},
};

/// One row a published window retains as shared Arrow views of its input and arguments.
#[derive(Debug, Clone)]
pub(super) struct WindowEntrySnapshot {
    pub(super) sequence: u64,
    pub(super) timestamp: Timestamp,
    pub(super) key: Option<super::BranchKey>,
    pub(super) record: crate::runtime_schema::RuntimeRow,
    pub(super) arguments: crate::runtime_schema::RuntimeRow,
}

#[derive(Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub(super) struct LinearHistogramDelayedRemovalSnapshot {
    pub(super) expires_at: Timestamp,
    #[rkyv(with = nervix_models::CountAsU64)]
    pub(super) bucket: usize,
}

/// What one aggregate structure publishes beyond the rows its window retains.
#[derive(Debug, Clone, Archive, RkyvSerialize, RkyvDeserialize)]
pub(super) enum WindowAccumulatorSnapshot {
    /// The structure is rebuilt entirely from the retained rows.
    Retained,
    /// A linear histogram also keeps stepped rows counted until their delay expires.
    LinearHistogram {
        delayed_removals: Vec<LinearHistogramDelayedRemovalSnapshot>,
    },
}

#[derive(Debug, Clone)]
pub(super) struct WindowProcessorStateSnapshot {
    /// Private heap storage of the live state as of this publication. Checkpoints only persist
    /// the state needed for recovery, so a decoded copy starts without a live owner's reading.
    pub(super) live_private_bytes: u64,
    pub(super) retained: Option<Arc<super::state_memory::ObserveStateMemory>>,
    pub(super) private: Option<nervix_execution::HeldBytes>,
    pub(super) entries: Vec<WindowEntrySnapshot>,
    pub(super) next_sequence: u64,
    pub(super) incarnation: Option<u64>,
    pub(super) accumulators: Vec<WindowAccumulatorSnapshot>,
    /// Whether this copy holds every row the window confirmed, which its checkpoint keeps.
    pub(super) copy: WindowCopy,
    /// When the snapshot task persists this copy. A checkpoint never carries it: a decoded copy
    /// is already persisted.
    pub(super) pace: WindowSavePace,
}

/// Whether a window copy holds every row its window confirmed to a source.
///
/// A window confirms a row as it takes the row in, so a branch that continues from a copy missing
/// some of those rows has lost them; no source sends them again. A branch that continues from a
/// running copy is reported as a recovery, with the copy's age.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub(crate) enum WindowCopy {
    /// The branch's last copy before it stopped or handed over, or the copy a quiesced backup cut
    /// took: the window confirmed nothing after it.
    Final,
    /// A copy the branch published while it kept running, at `published_at` in its domain's time:
    /// rows the window confirmed after it are not in it.
    Running { published_at: Timestamp },
}

/// The live window a branch task restored, and the running copy it continued from.
#[derive(Debug)]
pub(super) struct RestoredWindow {
    pub(super) state: WindowProcessorState,
    /// When the branch continued from a running copy, the domain time the copy was published at.
    /// The rows its window confirmed after that copy are lost.
    pub(super) continued_from: Option<Timestamp>,
}

impl RestoredWindow {
    /// An empty window for a branch with no copy of its lifetime to continue from.
    fn empty(plan: &WindowAccumulatorPlan, incarnation: u64) -> Self {
        Self {
            state: WindowProcessorState::new(plan, incarnation),
            continued_from: None,
        }
    }
}

/// When the snapshot task persists a window's newest copy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum WindowSavePace {
    /// On the snapshot interval, as every branch state.
    Interval,
    /// At the snapshot task's next poll: the first running copy after a final one, which the
    /// window must not leave marked final on disk while it confirms rows the copy does not hold.
    Prompt,
}

/// What one window processor branch keeps beyond the branch task that processes it.
///
/// The live window belongs to that task, which changes it without a lock and publishes it here.
/// Everything outside the task reads the window it last published: the snapshot task persists it,
/// replicas and ownership handoff receive it, and the next task for the same branch restores from
/// it.
pub(super) type ReplicatedWindowProcessorState = ReplicatedBranchState<WindowSnapshotCodec>;

/// The window's published Arrow views or sealed bytes and bounded checkpoint encoding.
#[derive(Debug, Default)]
pub(super) struct WindowSnapshotCodec;

#[derive(Debug)]
pub(super) enum WindowPublishedSnapshot {
    Live(WindowProcessorStateSnapshot),
    Sealed(SealedWindowSnapshot),
}

impl WindowPublishedSnapshot {
    /// The window's rows, when the publication holds them: a live copy does, and a checkpoint does
    /// once its branch has continued from it.
    pub(super) fn rows(&self) -> Option<&WindowProcessorStateSnapshot> {
        match self {
            Self::Live(window) => Some(window),
            Self::Sealed(sealed) => sealed.restored.as_ref(),
        }
    }
}

/// A checkpoint a branch continues from. Its bytes stay as they are until the branch publishes its
/// next live copy. Opening them for the branch adds the branch's own copy of its rows, which readers
/// use from then on.
#[derive(Debug)]
pub(super) struct SealedWindowSnapshot {
    payload: StdArc<SealedWindowBytes>,
    pub(super) restored: Option<WindowProcessorStateSnapshot>,
}

#[derive(Debug)]
struct SealedWindowBytes {
    bytes: Vec<u8>,
    _held: Option<nervix_execution::HeldBytes>,
}

impl SealedWindowSnapshot {
    pub(super) fn new(bytes: Vec<u8>, line: Option<&nervix_execution::HeldLine>) -> Self {
        let held = line.map(|line| line.hold(super::state_memory::slots::<u8>(bytes.capacity())));
        Self {
            payload: StdArc::new(SealedWindowBytes { bytes, _held: held }),
            restored: None,
        }
    }

    pub(super) fn bytes(&self) -> &[u8] {
        &self.payload.bytes
    }

    pub(super) fn private_bytes(&self) -> u64 {
        super::state_memory::slots::<u8>(self.payload.bytes.capacity())
    }
}

const WINDOW_SNAPSHOT_MAGIC: [u8; 8] = *b"NVXWIN64";
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the window snapshot frame contains magic and one four-byte length"
    )
)]
const WINDOW_SNAPSHOT_FRAME_BYTES: usize = WINDOW_SNAPSHOT_MAGIC.len() + 4;
/// The little-endian `u32` length that precedes every typed section.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "typed window snapshot sections prefix their body with a four-byte length"
    )
)]
const TYPED_SECTION_PREFIX_BYTES: usize = 4;

#[derive(Debug, Clone, Copy, thiserror::Error)]
pub(super) enum WindowSnapshotError {
    #[error("failed to encode the {section:?} window snapshot section")]
    Encode { section: WindowSnapshotSection },
    #[error("failed to decode the {section:?} window snapshot section")]
    Decode { section: WindowSnapshotSection },
    #[error("window snapshot is invalid: {issue}")]
    Invalid { issue: WindowSnapshotIssue },
    #[error("the window snapshot's memory was not admitted")]
    Admission,
    #[error("window snapshot bulk execution failed")]
    Execution,
}

#[derive(Debug, Clone, Copy)]
pub(super) enum WindowSnapshotSection {
    Header,
    Input,
    Arguments,
    DelayedRemovals,
    Container,
}

#[derive(Debug, Clone, Copy, thiserror::Error)]
pub(super) enum WindowSnapshotIssue {
    #[error("the sealed header is invalid or truncated; recreate the stored window state")]
    Header,
    #[error("the header exceeds its bulk limit")]
    HeaderLimit,
    #[error("a declared length is unaddressable or overflows")]
    Length,
    #[error("the declared input or argument section is truncated")]
    ArrowSection,
    #[error("a typed section length is truncated")]
    TypedLength,
    #[error("a typed section exceeds its bulk limit")]
    TypedLimit,
    #[error("a typed section is truncated")]
    TypedSection,
    #[error("a typed section names no histogram demand")]
    TypedDemand,
    #[error("typed sections disagree with the declared removal count")]
    RemovalCount,
    #[error("the container carries undeclared typed sections")]
    TrailingSections,
    #[error("the Arrow sections disagree about their generation or row count")]
    Generation,
    #[error("an aggregate argument carries a branch identity")]
    ArgumentBranch,
    #[error("a retained row sequence is missing or overflows")]
    Sequence,
}

#[derive(Debug, Archive, RkyvSerialize, RkyvDeserialize)]
pub(in crate::runtime) struct WindowSnapshotHeader {
    pub(in crate::runtime) revision: u64,
    pub(in crate::runtime) first_sequence: Option<u64>,
    pub(in crate::runtime) next_sequence: u64,
    pub(in crate::runtime) incarnation: Option<u64>,
    pub(in crate::runtime) rows: u64,
    pub(in crate::runtime) input_bytes: u64,
    pub(in crate::runtime) argument_bytes: u64,
    pub(in crate::runtime) accumulators: Vec<WindowAccumulatorDescriptor>,
    pub(in crate::runtime) typed_sections: u32,
    pub(in crate::runtime) copy: WindowCopy,
}

#[derive(Debug, Archive, RkyvSerialize, RkyvDeserialize)]
pub(in crate::runtime) enum WindowAccumulatorDescriptor {
    Retained,
    LinearHistogram { delayed_removals: u64 },
}

#[derive(Debug, Archive, RkyvSerialize, RkyvDeserialize)]
struct WindowDelayedRemovalSection {
    demand: u32,
    removals: Vec<LinearHistogramDelayedRemovalSnapshot>,
}

/// The input and argument generations of consecutive retained rows, nested in a checkpoint as two
/// sealed containers of the same row order.
struct WindowGenerations {
    input: MaterializedGeneration,
    arguments: MaterializedGeneration,
}

impl WindowGenerations {
    /// The rows `entries` hold as the nested generations of a checkpoint at `revision`, numbered by
    /// `branch_generation`. Rows of no window lay out empty schemas.
    fn of(entries: &[WindowEntrySnapshot], revision: u64, branch_generation: u64) -> Self {
        let (input_schema, argument_schema) = match entries.first() {
            Some(entry) => (
                entry.record.one_row_batch().schema(),
                entry.arguments.one_row_batch().schema(),
            ),
            None => (
                StdArc::new(ArrowSchema::empty()),
                StdArc::new(ArrowSchema::empty()),
            ),
        };
        let mut input_records = Vec::with_capacity(entries.len());
        let mut argument_records = Vec::with_capacity(entries.len());
        for entry in entries {
            input_records.push(MaterializedGenerationRecord {
                _identity: None,
                branch: entry.key.clone(),
                row: entry.record.clone(),
                standing: Default::default(),
            });
            argument_records.push(MaterializedGenerationRecord {
                _identity: None,
                branch: None,
                row: entry.arguments.clone(),
                standing: Default::default(),
            });
        }
        Self {
            input: MaterializedGeneration::new(
                revision,
                0,
                branch_generation,
                input_schema,
                input_records,
            ),
            arguments: MaterializedGeneration::new(
                revision,
                0,
                branch_generation,
                argument_schema,
                argument_records,
            ),
        }
    }
}

/// What every aggregate keeps beyond the retained rows: its descriptor in the header, and each
/// linear histogram's delayed removals laid out as bounded typed sections, none of them encoded
/// yet.
struct WindowTypedSections<'a> {
    descriptors: Vec<WindowAccumulatorDescriptor>,
    sections: Vec<WindowTypedSection<'a>>,
    /// The most one encoded section may occupy.
    limit: u64,
}

/// One typed section: some of the delayed removals of the linear histogram at `demand`.
struct WindowTypedSection<'a> {
    demand: u32,
    removals: &'a [LinearHistogramDelayedRemovalSnapshot],
}

impl<'a> WindowTypedSections<'a> {
    /// The descriptors and the typed sections `accumulators` lay out under the node's limits.
    fn of(
        accumulators: &'a [WindowAccumulatorSnapshot],
        executor: &Executor,
    ) -> Result<Self, Report<WindowSnapshotError>> {
        let limit = executor.limits().snapshot_record_bytes.as_u64();
        let chunk_rows = usize::try_from((limit / 64).max(1)).map_err(|error| {
            Report::new(WindowSnapshotError::Encode {
                section: WindowSnapshotSection::DelayedRemovals,
            })
            .attach_printable(error)
        })?;
        let mut descriptors = Vec::with_capacity(accumulators.len());
        let mut sections = Vec::new();
        for (demand, accumulator) in accumulators.iter().enumerate() {
            match accumulator {
                WindowAccumulatorSnapshot::Retained => {
                    descriptors.push(WindowAccumulatorDescriptor::Retained);
                }
                WindowAccumulatorSnapshot::LinearHistogram { delayed_removals } => {
                    descriptors.push(WindowAccumulatorDescriptor::LinearHistogram {
                        delayed_removals: u64::try_from(delayed_removals.len()).map_err(
                            |error| {
                                Report::new(WindowSnapshotError::Encode {
                                    section: WindowSnapshotSection::DelayedRemovals,
                                })
                                .attach_printable(error)
                            },
                        )?,
                    });
                    let demand = u32::try_from(demand).map_err(|error| {
                        Report::new(WindowSnapshotError::Encode {
                            section: WindowSnapshotSection::DelayedRemovals,
                        })
                        .attach_printable(error)
                    })?;
                    for removals in delayed_removals.chunks(chunk_rows) {
                        sections.push(WindowTypedSection { demand, removals });
                    }
                }
            }
        }
        Ok(Self {
            descriptors,
            sections,
            limit,
        })
    }

    fn count(&self) -> Result<u32, Report<WindowSnapshotError>> {
        u32::try_from(self.sections.len()).change_context(WindowSnapshotError::Encode {
            section: WindowSnapshotSection::Header,
        })
    }
}

impl WindowTypedSection<'_> {
    /// The section's encoding, refused beyond `limit` bytes.
    fn encode(&self, limit: u64) -> Result<rkyv::util::AlignedVec, Report<WindowSnapshotError>> {
        let section = WindowDelayedRemovalSection {
            demand: self.demand,
            removals: self.removals.to_vec(),
        };
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&section).map_err(|error| {
            Report::new(WindowSnapshotError::Encode {
                section: WindowSnapshotSection::DelayedRemovals,
            })
            .attach_printable(error)
        })?;
        if u64::try_from(bytes.len()).unwrap_or(u64::MAX) > limit {
            return Err(Report::new(WindowSnapshotError::Invalid {
                issue: WindowSnapshotIssue::TypedLimit,
            }));
        }
        Ok(bytes)
    }
}

impl WindowSnapshotHeader {
    /// The header's encoding, refused beyond the node's snapshot header limit.
    fn encode(&self, executor: &Executor) -> Result<Vec<u8>, Report<WindowSnapshotError>> {
        let header = rkyv::to_bytes::<rkyv::rancor::Error>(self).change_context(
            WindowSnapshotError::Encode {
                section: WindowSnapshotSection::Header,
            },
        )?;
        let header_limit = executor.limits().snapshot_header_bytes.as_u64();
        if u64::try_from(header.len()).unwrap_or(u64::MAX) > header_limit {
            return Err(Report::new(WindowSnapshotError::Invalid {
                issue: WindowSnapshotIssue::HeaderLimit,
            }));
        }
        Ok(header.to_vec())
    }

    /// The magic, the header's length and the header that open every window checkpoint.
    fn framed(&self, executor: &Executor) -> Result<Vec<u8>, Report<WindowSnapshotError>> {
        let header = self.encode(executor)?;
        let header_length =
            u32::try_from(header.len()).change_context(WindowSnapshotError::Encode {
                section: WindowSnapshotSection::Header,
            })?;
        let mut framed = Vec::with_capacity(
            WINDOW_SNAPSHOT_FRAME_BYTES
                .checked_add(header.len())
                .assured("a header within its bounded limit fits beside its fixed frame"),
        );
        framed.extend_from_slice(&WINDOW_SNAPSHOT_MAGIC);
        framed.extend_from_slice(&header_length.to_le_bytes());
        framed.extend_from_slice(&header);
        Ok(framed)
    }
}

impl WindowProcessorStateSnapshot {
    fn retain_memory(
        &mut self,
        line: Option<&nervix_execution::HeldLine>,
        observations: Option<&super::state_memory::StateMemoryObservations>,
    ) {
        self.private = line.map(|line| line.hold(self.private_snapshot_bytes()));
        if let Some(observations) = observations {
            let mut columns = super::state_memory::StateMemoryMeasure::default();
            self.measure_columns(&mut columns);
            self.retained = Some(Arc::new(observations.observe(None, move |memory| {
                memory.include(&columns);
            })));
        }
    }

    fn measure_columns(&self, memory: &mut super::state_memory::StateMemoryMeasure) {
        let mut inputs = ahash::HashSet::default();
        let mut arguments = ahash::HashSet::default();
        for entry in &self.entries {
            if inputs.insert(Arc::as_ptr(entry.record.batch())) {
                memory.include_input(entry.record.batch());
            }
            if arguments.insert(Arc::as_ptr(entry.arguments.batch())) {
                memory.include_argument_batch(entry.arguments.batch());
            }
        }
    }

    fn claim_restored_buffers(&self, executor: &Executor) {
        let mut allocation = crate::runtime_schema::ArrowBackings::default();
        let mut batches = ahash::HashSet::default();
        for entry in &self.entries {
            for batch in [entry.record.batch(), entry.arguments.batch()] {
                if batches.insert(Arc::as_ptr(batch)) {
                    allocation.include_batch(batch.batch());
                }
            }
        }
        allocation.claim(&crate::runtime_schema::HeldArrowPool::of(executor));
    }

    fn private_snapshot_bytes(&self) -> u64 {
        use super::state_memory::slots;
        let mut bytes = slots::<WindowEntrySnapshot>(self.entries.capacity())
            + slots::<WindowAccumulatorSnapshot>(self.accumulators.capacity());
        for accumulator in &self.accumulators {
            if let WindowAccumulatorSnapshot::LinearHistogram { delayed_removals } = accumulator {
                bytes +=
                    slots::<LinearHistogramDelayedRemovalSnapshot>(delayed_removals.capacity());
            }
        }
        bytes
    }

    /// Whether the retained rows' input and argument columns, as their Arrow slices measure them,
    /// occupy more than `limit` bytes. A total past u64::MAX is past every limit.
    /// The bytes the window's rows retain, or nothing when they are beyond counting.
    fn retained_bytes(&self) -> Option<u64> {
        let mut bytes = 0_u64;
        for entry in &self.entries {
            let input = entry.record.one_row_batch().estimated_bytes();
            let arguments = entry.arguments.one_row_batch().estimated_bytes();
            bytes = bytes.checked_add(input.checked_add(arguments)?)?;
        }
        Some(bytes)
    }

    fn retains_more_than(&self, limit: u64) -> bool {
        let mut bytes = 0_u64;
        for entry in &self.entries {
            let input = entry.record.one_row_batch().estimated_bytes();
            let arguments = entry.arguments.one_row_batch().estimated_bytes();
            let Some(row_bytes) = input.checked_add(arguments) else {
                return true;
            };
            let Some(total) = bytes.checked_add(row_bytes) else {
                return true;
            };
            if total > limit {
                return true;
            }
            bytes = total;
        }
        false
    }
}

/// Encode a window checkpoint in memory, for a window small enough to hold whole under the bulk
/// budget: replica synchronization, ownership handoff, and periodic persistence of a window whose
/// rows fit one snapshot section. A larger window is sealed in pieces by
/// [`seal_window_processor_snapshot`] into the same container.
pub(super) async fn encode_window_processor_snapshot(
    snapshot: &WindowProcessorStateSnapshot,
    revision: u64,
    executor: &Executor,
) -> Result<Vec<u8>, Report<WindowSnapshotError>> {
    // A window whose rows alone exceed the whole bulk budget can never be held whole, so it is
    // refused before any section is encoded for nothing.
    let bulk_capacity = executor.budget_capacity(nervix_execution::DataKind::Quiesce);
    if snapshot.retains_more_than(bulk_capacity) {
        return Err(Report::new(WindowSnapshotError::Admission));
    }
    // The encoding holds every section it built while it builds the next one, so it takes its
    // whole working set as one share of the bulk class, which it waits for while holding nothing:
    // its containers and the checkpoint that copies them are about three times its rows. A
    // window that needs more gives everything back and is encoded again within the share it
    // needed, so a full class holds the checkpoint back and never refuses it.
    let retained = snapshot
        .retained_bytes()
        .ok_or_else(|| Report::new(WindowSnapshotError::Admission))?;
    let mut share = bulk_capacity;
    if let Some(tripled) = retained.checked_mul(3)
        && let Some(padded) = tripled.checked_add(64 * 1024)
    {
        share = padded.min(bulk_capacity);
    }
    executor
        .within_allowance(
            executor.working_data_kind(nervix_execution::DataKind::Quiesce),
            share,
            |bulk| async move {
                encode_window_processor_snapshot_within(snapshot, revision, &bulk).await
            },
        )
        .await
        .change_context(WindowSnapshotError::Admission)?
}

/// Encode the window checkpoint through `executor`, whose every bulk charge is drawn from the
/// encoding's share of the class.
async fn encode_window_processor_snapshot_within(
    snapshot: &WindowProcessorStateSnapshot,
    revision: u64,
    executor: &Executor,
) -> Result<Vec<u8>, Report<WindowSnapshotError>> {
    // An empty forced-recovery checkpoint has no branch lifetime. The nested Arrow
    // container requires a numeric generation, but the outer `None` makes restore return before
    // those empty sections are opened; only the outer typed incarnation selects behavior.
    let branch_generation = snapshot.incarnation.unwrap_or_default();
    let generations = WindowGenerations::of(&snapshot.entries, revision, branch_generation);
    let input = generations
        .input
        .encode_resident_container(executor)
        .await
        .change_context(WindowSnapshotError::Encode {
            section: WindowSnapshotSection::Input,
        })?;
    let arguments = generations
        .arguments
        .encode_resident_container(executor)
        .await
        .change_context(WindowSnapshotError::Encode {
            section: WindowSnapshotSection::Arguments,
        })?;
    let typed = WindowTypedSections::of(&snapshot.accumulators, executor)?;
    let typed_count = typed.count()?;
    let mut typed_sections = Vec::with_capacity(typed.sections.len());
    for section in &typed.sections {
        nervix_primitives::task::consume_budget().await;
        let encoded = section.encode(typed.limit)?;
        let encoded = executor
            .charge_owned(
                executor.working_data_kind(nervix_execution::DataKind::Quiesce),
                encoded.to_vec(),
            )
            .await
            .change_context(WindowSnapshotError::Admission)?;
        typed_sections.push(encoded);
    }
    let header = WindowSnapshotHeader {
        revision,
        first_sequence: snapshot.entries.first().map(|entry| entry.sequence),
        next_sequence: snapshot.next_sequence,
        incarnation: snapshot.incarnation,
        rows: u64::try_from(snapshot.entries.len()).change_context(
            WindowSnapshotError::Encode {
                section: WindowSnapshotSection::Header,
            },
        )?,
        input_bytes: u64::try_from(input.len()).change_context(WindowSnapshotError::Encode {
            section: WindowSnapshotSection::Header,
        })?,
        argument_bytes: u64::try_from(arguments.len()).change_context(
            WindowSnapshotError::Encode {
                section: WindowSnapshotSection::Header,
            },
        )?,
        accumulators: typed.descriptors,
        typed_sections: typed_count,
        copy: snapshot.copy,
    };
    let framed = header.framed(executor)?;
    let length_error = || {
        Report::new(WindowSnapshotError::Invalid {
            issue: WindowSnapshotIssue::Length,
        })
    };
    let mut length = framed.len();
    length = length.checked_add(input.len()).ok_or_else(length_error)?;
    length = length
        .checked_add(arguments.len())
        .ok_or_else(length_error)?;
    for section in &typed_sections {
        let prefixed = length
            .checked_add(TYPED_SECTION_PREFIX_BYTES)
            .ok_or_else(length_error)?;
        length = prefixed
            .checked_add(section.len())
            .ok_or_else(length_error)?;
    }
    let length_u64 = u64::try_from(length).change_context(WindowSnapshotError::Encode {
        section: WindowSnapshotSection::Container,
    })?;
    let reservation = executor
        .reserve(
            executor.working_data_kind(nervix_execution::DataKind::Quiesce),
            length_u64,
        )
        .await
        .change_context(WindowSnapshotError::Admission)?;
    // Copying the sections runs on this task in cooperative units, yielding between them, so a
    // large window never keeps the async worker from its other tasks.
    let mut buffer = BudgetedBuffer::with_limit(reservation, length_u64);
    write_in_units(&mut buffer, &framed, WindowSnapshotSection::Header).await?;
    write_in_units(&mut buffer, input.as_ref(), WindowSnapshotSection::Input).await?;
    write_in_units(
        &mut buffer,
        arguments.as_ref(),
        WindowSnapshotSection::Arguments,
    )
    .await?;
    for section in typed_sections {
        let section_length =
            u32::try_from(section.len()).change_context(WindowSnapshotError::Encode {
                section: WindowSnapshotSection::DelayedRemovals,
            })?;
        write_in_units(
            &mut buffer,
            &section_length.to_le_bytes(),
            WindowSnapshotSection::DelayedRemovals,
        )
        .await?;
        write_in_units(
            &mut buffer,
            section.as_ref(),
            WindowSnapshotSection::DelayedRemovals,
        )
        .await?;
    }
    let sealed = ChargedBytes::from_buffer(buffer);
    Ok(sealed.as_ref().to_vec())
}

/// Write `bytes` into `buffer` one cooperative unit at a time, yielding between units.
async fn write_in_units(
    buffer: &mut BudgetedBuffer,
    bytes: &[u8],
    section: WindowSnapshotSection,
) -> Result<(), Report<WindowSnapshotError>> {
    buffer
        .extend_in_units(bytes)
        .await
        .change_context(WindowSnapshotError::Encode { section })
}

/// A window checkpoint staged group by group on quota-owned disk.
///
/// The nested input and argument containers grow as their groups are sealed, each group's bulk
/// charge ending once it is staged, so a window larger than the bulk budget never exists whole in
/// memory. `finish` places the window header, which counts the rows and the containers' bytes,
/// ahead of them, and the typed delayed-removal sections behind them, in the same container
/// [`encode_window_processor_snapshot`] writes.
pub(super) struct WindowCheckpointPieces {
    staging: SnapshotStaging,
    revision: u64,
    incarnation: Option<u64>,
    first_sequence: Option<u64>,
    rows: u64,
    input: SealedContainerPieces,
    arguments: SealedContainerPieces,
}

impl WindowCheckpointPieces {
    pub(super) fn new(staging: &SnapshotStaging, revision: u64, incarnation: Option<u64>) -> Self {
        // As in the resident encoding, only the outer typed incarnation selects behavior; an empty
        // window without a lifetime still numbers its nested containers.
        let branch_generation = incarnation.unwrap_or_default();
        Self {
            staging: staging.clone(),
            revision,
            incarnation,
            first_sequence: None,
            rows: 0,
            input: SealedContainerPieces::new(staging, revision, 0, branch_generation),
            arguments: SealedContainerPieces::new(staging, revision, 0, branch_generation),
        }
    }

    /// Count `rows` more retained rows, the first of them admitted at `first_sequence`.
    fn count_rows(
        &mut self,
        first_sequence: u64,
        rows: usize,
    ) -> Result<(), Report<WindowSnapshotError>> {
        if self.first_sequence.is_none() {
            self.first_sequence = Some(first_sequence);
        }
        let rows = u64::try_from(rows).change_context(WindowSnapshotError::Encode {
            section: WindowSnapshotSection::Header,
        })?;
        self.rows = self.rows.checked_add(rows).ok_or_else(|| {
            Report::new(WindowSnapshotError::Invalid {
                issue: WindowSnapshotIssue::Length,
            })
        })?;
        Ok(())
    }

    /// The input and argument generations of `entries` in this checkpoint.
    fn generations_of(&self, entries: &[WindowEntrySnapshot]) -> WindowGenerations {
        let branch_generation = self.incarnation.unwrap_or_default();
        WindowGenerations::of(entries, self.revision, branch_generation)
    }

    /// `records` of `schema` as one nested generation of this checkpoint, for a caller that seals a
    /// window's input rows and argument columns separately.
    pub(super) fn nested_generation(
        &self,
        schema: StdArc<ArrowSchema>,
        records: Vec<MaterializedGenerationRecord>,
    ) -> MaterializedGeneration {
        let branch_generation = self.incarnation.unwrap_or_default();
        MaterializedGeneration::new(self.revision, 0, branch_generation, schema, records)
    }

    /// Seal `entries`, the next retained rows in admission order, in bounded groups.
    pub(super) async fn append_entries(
        &mut self,
        executor: &Executor,
        entries: &[WindowEntrySnapshot],
    ) -> Result<(), Report<WindowSnapshotError>> {
        let Some(first) = entries.first() else {
            return Ok(());
        };
        self.count_rows(first.sequence, entries.len())?;
        let generations = self.generations_of(entries);
        self.input
            .append_generation(executor, &generations.input)
            .await
            .change_context(WindowSnapshotError::Encode {
                section: WindowSnapshotSection::Input,
            })?;
        self.arguments
            .append_generation(executor, &generations.arguments)
            .await
            .change_context(WindowSnapshotError::Encode {
                section: WindowSnapshotSection::Arguments,
            })
    }

    /// Seal the input rows `input` holds, the next retained rows from `first_sequence`, whose Arrow
    /// columns `columns` already holds as one section. The section is kept as it is whenever the
    /// rows' identities fit one identity record.
    pub(super) async fn append_encoded_input(
        &mut self,
        executor: &Executor,
        first_sequence: u64,
        input: &MaterializedGeneration,
        columns: ChargedBytes,
    ) -> Result<(), Report<WindowSnapshotError>> {
        if input.records().is_empty() {
            return Ok(());
        }
        // The rows are counted only once they are sealed, so a refused append leaves the
        // checkpoint as it was and the same rows can be appended again.
        self.input
            .append_encoded(executor, input, columns)
            .await
            .change_context(WindowSnapshotError::Encode {
                section: WindowSnapshotSection::Input,
            })?;
        self.count_rows(first_sequence, input.records().len())
    }

    /// Seal the argument columns `arguments` holds, row-aligned with the input rows sealed last,
    /// whose Arrow columns `columns` already holds as one section.
    pub(super) async fn append_encoded_arguments(
        &mut self,
        executor: &Executor,
        arguments: &MaterializedGeneration,
        columns: ChargedBytes,
    ) -> Result<(), Report<WindowSnapshotError>> {
        self.arguments
            .append_encoded(executor, arguments, columns)
            .await
            .change_context(WindowSnapshotError::Encode {
                section: WindowSnapshotSection::Arguments,
            })
    }

    /// The finished checkpoint in one quota-owned artifact, whose window resumes at
    /// `next_sequence` with `accumulators`, as a copy of kind `copy`.
    pub(super) async fn finish(
        self,
        executor: &Executor,
        next_sequence: u64,
        accumulators: &[WindowAccumulatorSnapshot],
        copy: WindowCopy,
    ) -> Result<StagedArtifact, Report<WindowSnapshotError>> {
        let input =
            self.input
                .finish(executor)
                .await
                .change_context(WindowSnapshotError::Encode {
                    section: WindowSnapshotSection::Input,
                })?;
        let arguments =
            self.arguments
                .finish(executor)
                .await
                .change_context(WindowSnapshotError::Encode {
                    section: WindowSnapshotSection::Arguments,
                })?;
        let typed = WindowTypedSections::of(accumulators, executor)?;
        let typed_limit = typed.limit;
        let header = WindowSnapshotHeader {
            revision: self.revision,
            first_sequence: self.first_sequence,
            next_sequence,
            incarnation: self.incarnation,
            rows: self.rows,
            input_bytes: input.length(),
            argument_bytes: arguments.length(),
            typed_sections: typed.count()?,
            accumulators: typed.descriptors,
            copy,
        };
        let framed = header.framed(executor)?;
        let framed = executor
            .charge_owned(
                executor.working_data_kind(nervix_execution::DataKind::Quiesce),
                framed,
            )
            .await
            .change_context(WindowSnapshotError::Admission)?;
        let mut pieces = StagedPieces::new(self.staging);
        pieces
            .stage(framed)
            .await
            .change_context(WindowSnapshotError::Execution)?;
        pieces.extend(input);
        pieces.extend(arguments);
        // Each typed section is encoded, staged behind its length and released before the next,
        // so the delayed removals of a histogram never hold more than one section of the bulk
        // budget. Nothing else of that budget is held here, so each charge waits for room.
        for section in &typed.sections {
            nervix_primitives::task::consume_budget().await;
            let encoded = section.encode(typed_limit)?;
            let section_length =
                u32::try_from(encoded.len()).change_context(WindowSnapshotError::Encode {
                    section: WindowSnapshotSection::DelayedRemovals,
                })?;
            let capacity = TYPED_SECTION_PREFIX_BYTES
                .checked_add(encoded.len())
                .assured("a section within its bounded limit fits beside its length prefix");
            let mut prefixed = Vec::with_capacity(capacity);
            prefixed.extend_from_slice(&section_length.to_le_bytes());
            prefixed.extend_from_slice(&encoded);
            let prefixed = executor
                .charge_owned(
                    executor.working_data_kind(nervix_execution::DataKind::Quiesce),
                    prefixed,
                )
                .await
                .change_context(WindowSnapshotError::Admission)?;
            pieces
                .stage(prefixed)
                .await
                .change_context(WindowSnapshotError::Execution)?;
        }
        pieces
            .concatenate(executor)
            .await
            .change_context(WindowSnapshotError::Execution)
    }
}

/// Seal a window checkpoint in bounded pieces on quota-owned disk: the same container
/// [`encode_window_processor_snapshot`] writes in memory, for a window too large to hold whole.
pub(super) async fn seal_window_processor_snapshot(
    snapshot: &WindowProcessorStateSnapshot,
    revision: u64,
    executor: &Executor,
    staging: &SnapshotStaging,
) -> Result<StagedArtifact, Report<WindowSnapshotError>> {
    let mut pieces = WindowCheckpointPieces::new(staging, revision, snapshot.incarnation);
    pieces.append_entries(executor, &snapshot.entries).await?;
    pieces
        .finish(
            executor,
            snapshot.next_sequence,
            &snapshot.accumulators,
            snapshot.copy,
        )
        .await
}

/// How one published window is written to the state store.
pub(super) enum WindowPersistence {
    /// A checkpoint small enough to encode in memory, written as one value.
    Resident(PersistedRuntimeStateEntry),
    /// A checkpoint sealed in bounded pieces on quota-owned disk, published in segments.
    Sealed {
        revision: nervix_models::CheckpointRevision,
        artifact: StagedArtifact,
    },
}

/// The schemas a window snapshot's two Arrow sections are laid out by.
#[derive(Debug, Clone, Copy)]
pub(super) struct WindowSnapshotSchemas<'a> {
    /// The window's input relay schema.
    pub(super) input: &'a StdArc<ArrowSchema>,
    /// The argument columns of every aggregate demand, as `WindowArgumentColumns` saves them.
    pub(super) arguments: &'a StdArc<ArrowSchema>,
}

/// Decode a sealed window checkpoint as tests read what one lifetime of a branch published: the
/// snapshot when its header names the lifetime `incarnation`, and nothing, without its Arrow
/// sections being opened, when it names another lifetime or none. It reads the header and opens
/// the sections as a restore does.
#[cfg(test)]
pub(super) async fn decode_window_processor_snapshot(
    payload: &[u8],
    executor: &Executor,
    schemas: WindowSnapshotSchemas<'_>,
    incarnation: u64,
) -> Result<Option<WindowProcessorStateSnapshot>, Report<WindowSnapshotError>> {
    let framed = layout::FramedHeader::read(payload, executor)?;
    if framed.lifetime() != Some(incarnation) {
        return Ok(None);
    }
    let layout = layout::WindowCheckpointLayout::open_sections(payload, executor, framed, None)?;
    let decoded = decode_window_processor_layout(payload, executor, schemas, layout).await?;
    Ok(Some(decoded.snapshot))
}

/// What the rows of a stored window's two Arrow sections keep of the state-read class once they are
/// open, read in place from the sections' frames.
struct WindowOpening {
    input: ContainerOpening,
    arguments: ContainerOpening,
}

/// The state-read memory a window reopens within: what the rows of each of its sections keep.
struct WindowShares {
    input: Reservation,
    arguments: Reservation,
}

impl WindowOpening {
    fn of_sections(
        executor: &Executor,
        schemas: &WindowSnapshotSchemas<'_>,
        input: &[u8],
        arguments: &[u8],
    ) -> Result<Self, Report<WindowSnapshotError>> {
        let input =
            ContainerOpening::of_container(executor, schemas.input, input, RestoredRows::Window)
                .change_context(WindowSnapshotError::Decode {
                    section: WindowSnapshotSection::Input,
                })?;
        let arguments = ContainerOpening::of_container(
            executor,
            schemas.arguments,
            arguments,
            RestoredRows::Window,
        )
        .change_context(WindowSnapshotError::Decode {
            section: WindowSnapshotSection::Arguments,
        })?;
        Ok(Self { input, arguments })
    }

    /// Wait for what both sections keep as one charge, while the window holds nothing of the class.
    ///
    /// A window that took one section's share and then waited for the other's would hold the room
    /// other windows wait for while it waits behind them, and none of them would ever reopen. A
    /// window the whole class could not hold is refused at once, since no wait could grant it.
    async fn admit(
        &self,
        executor: &Executor,
    ) -> Result<WindowShares, Report<WindowSnapshotError>> {
        let input = self
            .input
            .kept()
            .change_context(WindowSnapshotError::Admission)?;
        let arguments = self
            .arguments
            .kept()
            .change_context(WindowSnapshotError::Admission)?;
        let window = input
            .checked_add(arguments)
            .ok_or_else(|| Report::new(WindowSnapshotError::Admission))?;
        let share = executor
            .reserve(MemoryClass::StateRead, window)
            .await
            .change_context(WindowSnapshotError::Admission)?;
        let (input, arguments) = share
            .split(input)
            .change_context(WindowSnapshotError::Admission)?;
        Ok(WindowShares { input, arguments })
    }
}

/// What opening a sealed window takes of the node's memory beside its parsed layout, by the
/// opener's own charge rules.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) struct WindowOpeningNeed {
    /// What the rows of both sections keep of the state-read class.
    pub(in crate::runtime) kept: u64,
    /// The most the opening holds of the bulk class at once, since it opens one section after the
    /// other.
    pub(in crate::runtime) working: u64,
}

impl WindowOpeningNeed {
    /// What opening the sealed window `payload`, whose sections `layout` names, takes on
    /// `executor`, read in place from the lengths the sections declare.
    pub(in crate::runtime) fn of(
        payload: &[u8],
        executor: &Executor,
        schemas: &WindowSnapshotSchemas<'_>,
        layout: &layout::WindowCheckpointLayout,
    ) -> Result<Self, Report<WindowSnapshotError>> {
        let WindowOpening { input, arguments } = WindowOpening::of_sections(
            executor,
            schemas,
            &payload[layout.input.clone()],
            &payload[layout.arguments.clone()],
        )?;
        let rows = input
            .kept()
            .change_context(WindowSnapshotError::Admission)?;
        let columns = arguments
            .kept()
            .change_context(WindowSnapshotError::Admission)?;
        let kept = rows
            .checked_add(columns)
            .ok_or_else(|| Report::new(WindowSnapshotError::Admission))?;
        Ok(Self {
            kept,
            working: input.working.max(arguments.working),
        })
    }
}

/// The state-read share the restore of the stored window `payload` admits as one charge before it
/// opens either section: what both sections' openings declare their rows keep, a bound the opened
/// rows give back the rest of.
#[cfg(test)]
pub(in crate::runtime) fn window_restore_share(
    payload: &[u8],
    executor: &Executor,
    schemas: &WindowSnapshotSchemas<'_>,
) -> u64 {
    use meticulous::ResultExt as _;

    let layout = layout::WindowCheckpointLayout::parse(payload, executor, None)
        .assured("a stored test window's layout parses")
        .assured("a stored test window has a lifetime");
    WindowOpeningNeed::of(payload, executor, schemas, &layout)
        .assured("a stored test window declares its opening")
        .kept
}

/// Retains decoded input and argument admission while an observer holds their Arrow views.
pub(in crate::runtime) struct AdmittedWindowSnapshot {
    pub(in crate::runtime) snapshot: WindowProcessorStateSnapshot,
    _input: RestoredMaterializedSnapshot,
    _arguments: RestoredMaterializedSnapshot,
    pub(in crate::runtime) metadata: Option<nervix_execution::Reservation>,
}

/// Open the two Arrow sections of a parsed window checkpoint, their decoding jobs above the inline
/// size waiting for data-path permits.
///
/// The rows of both sections keep their state-read memory until the window is dropped, and the
/// opening takes it as one share before it opens either section. So any number of windows reopen
/// beside each other in a class that holds one of them. An operation within an allowance of the
/// class draws that share from the allowance.
///
/// A processor task's restore decodes through an executor handle that tells the task while it
/// waits, for memory or for a worker, and the task answers its commands meanwhile.
pub(in crate::runtime) async fn decode_window_processor_layout(
    payload: &[u8],
    executor: &Executor,
    schemas: WindowSnapshotSchemas<'_>,
    layout: layout::WindowCheckpointLayout,
) -> Result<AdmittedWindowSnapshot, Report<WindowSnapshotError>> {
    let invalid = |issue| Report::new(WindowSnapshotError::Invalid { issue });
    let header = &layout.header;
    let input = &payload[layout.input.clone()];
    let arguments = &payload[layout.arguments.clone()];
    let opening = WindowOpening::of_sections(executor, &schemas, input, arguments)?;
    let shares = opening.admit(executor).await?;
    let mut input = RestoredMaterializedSnapshot::open_window(
        executor,
        schemas.input,
        input,
        opening.input,
        shares.input,
    )
    .await
    .change_context(WindowSnapshotError::Decode {
        section: WindowSnapshotSection::Input,
    })?;
    let mut arguments = RestoredMaterializedSnapshot::open_window(
        executor,
        schemas.arguments,
        arguments,
        opening.arguments,
        shares.arguments,
    )
    .await
    .change_context(WindowSnapshotError::Decode {
        section: WindowSnapshotSection::Arguments,
    })?;
    if input.revision != header.revision
        || arguments.revision != header.revision
        || input.branch_generation != header.incarnation.unwrap_or_default()
        || arguments.branch_generation != header.incarnation.unwrap_or_default()
        || input.records.len() != arguments.records.len()
        || u64::try_from(input.records.len()).unwrap_or(u64::MAX) != header.rows
    {
        return Err(invalid(WindowSnapshotIssue::Generation));
    }
    let mut entries = Vec::with_capacity(input.records.len());
    for (index, (input, arguments)) in input
        .records
        .drain(..)
        .zip(arguments.records.drain(..))
        .enumerate()
    {
        nervix_primitives::task::consume_budget().await;
        if arguments.branch.is_some() {
            return Err(invalid(WindowSnapshotIssue::ArgumentBranch));
        }
        let index = u64::try_from(index).map_err(|_| invalid(WindowSnapshotIssue::Length))?;
        let first = header
            .first_sequence
            .ok_or_else(|| invalid(WindowSnapshotIssue::Sequence))?;
        let sequence = first
            .checked_add(index)
            .ok_or_else(|| invalid(WindowSnapshotIssue::Sequence))?;
        entries.push(WindowEntrySnapshot {
            sequence,
            timestamp: input.row.metadata().ingested_at_low_watermark(),
            key: input.branch,
            record: input.row,
            arguments: arguments.row,
        });
    }
    if entries.is_empty() != header.first_sequence.is_none() {
        return Err(invalid(WindowSnapshotIssue::Sequence));
    }
    let snapshot = WindowProcessorStateSnapshot {
        live_private_bytes: 0,
        retained: None,
        private: None,
        entries,
        next_sequence: header.next_sequence,
        incarnation: header.incarnation,
        accumulators: layout.accumulators,
        copy: header.copy,
        pace: WindowSavePace::Interval,
    };
    Ok(AdmittedWindowSnapshot {
        snapshot,
        _input: input,
        _arguments: arguments,
        metadata: None,
    })
}

impl Generation<Option<WindowPublishedSnapshot>> {
    /// Adds what the branch keeps in memory for the window it published.
    pub(super) fn measure_memory(&self, memory: &mut super::state_memory::StateMemoryMeasure) {
        match &self.value {
            Some(WindowPublishedSnapshot::Live(snapshot)) => {
                memory.add_private(snapshot.live_private_bytes);
                snapshot.measure_columns(memory);
            }
            Some(WindowPublishedSnapshot::Sealed(sealed)) => {
                memory.add_private(sealed.private_bytes());
                if let Some(restored) = &sealed.restored {
                    memory.add_private(restored.live_private_bytes);
                    restored.measure_columns(memory);
                }
            }
            None => {}
        }
    }
}

impl ReplicatedWindowProcessorState {
    pub(super) fn counted(
        placement: RuntimeStatePlacement,
        initial: Option<PersistedRuntimeStateEntry>,
        runtime: &super::Runtime,
    ) -> Self {
        let line = super::state_memory::line(runtime.executor());
        Self::from_checkpoint(placement, initial, Some(&line))
            .account(runtime, Generation::measure_memory)
    }

    /// The window state of `placement`, publishing `initial` as its sealed snapshot. The snapshot
    /// is opened only when a branch restores its window from it.
    pub(super) fn new(
        placement: RuntimeStatePlacement,
        initial: Option<PersistedRuntimeStateEntry>,
    ) -> Self {
        Self::from_checkpoint(placement, initial, None)
    }

    fn from_checkpoint(
        placement: RuntimeStatePlacement,
        initial: Option<PersistedRuntimeStateEntry>,
        line: Option<&nervix_execution::HeldLine>,
    ) -> Self {
        let generations = match initial {
            Some(initial) => PublishedGenerations::restored(
                initial.lsm,
                Some(WindowPublishedSnapshot::Sealed(SealedWindowSnapshot::new(
                    initial.payload,
                    line,
                ))),
            ),
            None => PublishedGenerations::restored(0, None),
        };
        Self::from_generations(placement, generations)
    }

    /// Build the live window a branch task owns from the window published last, opening a sealed
    /// window on `executor`, whose decoding jobs above the inline size wait for data-path permits.
    /// The rows of a window reopened this way give their state-read memory back once they are the
    /// live window's.
    ///
    /// The window follows the lifetimes of its branch key as [`BranchLifetime::opening`] decides.
    /// The branch continues from a window its own lifetime published. It withdraws one an earlier
    /// lifetime left, so the next copy it publishes, empty or not, replaces it. It leaves one a later
    /// lifetime published as it is, for the branch it belongs to: a unit restored from a list of
    /// branches older than the window finds it under the lifetime the key's present branch replaced.
    pub(super) async fn restore_state(
        &self,
        plan: &WindowAccumulatorPlan,
        input_schema: &crate::runtime_schema::CompiledSchema,
        incarnation: u64,
        executor: &Executor,
    ) -> error_stack::Result<RestoredWindow, WindowProcessorError> {
        let lifetime = BranchLifetime::new(Some(incarnation));
        let published = self.generations.load();
        let Some(source) = &published.value else {
            return Ok(RestoredWindow::empty(plan, incarnation));
        };
        let mut snapshot = match source {
            WindowPublishedSnapshot::Live(snapshot) => {
                let opening = lifetime.opening(BranchLifetime::new(snapshot.incarnation));
                if let Some(empty) = self.start_unless_continued(opening, plan, incarnation) {
                    return Ok(empty);
                }
                snapshot.clone()
            }
            WindowPublishedSnapshot::Sealed(sealed) => {
                // The header names the lifetime, and only the branch's own opens its sections.
                let framed = layout::FramedHeader::read(sealed.bytes(), executor)
                    .change_context(WindowProcessorError::RestoreSnapshotEntry)?;
                let opening = lifetime.opening(BranchLifetime::new(framed.lifetime()));
                if let Some(empty) = self.start_unless_continued(opening, plan, incarnation) {
                    return Ok(empty);
                }
                let layout = layout::WindowCheckpointLayout::open_sections(
                    sealed.bytes(),
                    executor,
                    framed,
                    None,
                )
                .change_context(WindowProcessorError::RestoreSnapshotEntry)?;
                let arguments = super::WindowArgumentColumns::snapshot_schema(plan);
                let decoded = decode_window_processor_layout(
                    sealed.bytes(),
                    executor,
                    WindowSnapshotSchemas {
                        input: &input_schema.arrow_schema(),
                        arguments: &arguments,
                    },
                    layout,
                )
                .await
                .change_context(WindowProcessorError::RestoreSnapshotEntry)?
                .snapshot;
                if self.held_state.is_some() {
                    decoded.claim_restored_buffers(executor);
                }
                decoded
            }
        };
        if snapshot
            .entries
            .iter()
            .any(|entry| entry.key != self.placement.branch_key)
        {
            return Err(Report::new(WindowProcessorError::SnapshotBranchKey));
        }
        let pool = crate::runtime_schema::HeldArrowPool::of(executor);
        let accounting = self.held_state.as_ref().map(|line| (line, &pool));
        let state = WindowProcessorState::restore(plan, input_schema, &snapshot, accounting)?;
        let continued_from = match snapshot.copy {
            WindowCopy::Final => None,
            WindowCopy::Running { published_at } => Some(published_at),
        };
        if let WindowPublishedSnapshot::Sealed(sealed) = source
            && self.held_state.is_some()
        {
            snapshot.live_private_bytes = state.restored_private_state_bytes();
            snapshot.retain_memory(self.held_state.as_ref(), self.state_observations.as_ref());
            self.generations.replace_at_revision(
                &published,
                Some(WindowPublishedSnapshot::Sealed(SealedWindowSnapshot {
                    payload: sealed.payload.clone(),
                    restored: Some(snapshot),
                })),
            );
        }
        Ok(RestoredWindow {
            state,
            continued_from,
        })
    }

    /// The empty window a branch starts with when the published window is not its own, which it
    /// withdraws or leaves as `opening` decides, or nothing when the branch continues from it.
    fn start_unless_continued(
        &self,
        opening: StateOpening,
        plan: &WindowAccumulatorPlan,
        incarnation: u64,
    ) -> Option<RestoredWindow> {
        match opening {
            StateOpening::Continue => None,
            StateOpening::Leave => Some(RestoredWindow::empty(plan, incarnation)),
            StateOpening::Withdraw => {
                self.generations.mark_live_dirty();
                Some(RestoredWindow::empty(plan, incarnation))
            }
        }
    }

    /// Publish the owning branch task's live window as the window everything else reads, as a copy
    /// of kind `copy` the snapshot task persists at `pace`.
    pub(super) fn replace_state(
        &self,
        state: &WindowProcessorState,
        copy: WindowCopy,
        pace: WindowSavePace,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        let mut snapshot = state
            .to_snapshot(copy, pace)
            .change_context(RuntimePersistenceError::WindowSnapshot)?;
        snapshot.retain_memory(self.held_state.as_ref(), self.state_observations.as_ref());
        self.publish(Some(WindowPublishedSnapshot::Live(snapshot)));
        Ok(())
    }

    /// The lifetime of the branch key that the window published last belongs to: none when no
    /// window is published, or when it names none, as the copy of a withdrawn window does. A sealed
    /// window's lifetime is read from its header alone.
    pub(super) fn published_lifetime(
        &self,
        executor: &Executor,
    ) -> error_stack::Result<BranchLifetime, WindowSnapshotError> {
        let published = self.generations.load();
        let incarnation = match &published.value {
            None => None,
            Some(WindowPublishedSnapshot::Live(snapshot)) => snapshot.incarnation,
            Some(WindowPublishedSnapshot::Sealed(sealed)) => match &sealed.restored {
                Some(snapshot) => snapshot.incarnation,
                None => {
                    layout::WindowCheckpointLayout::recorded_lifetime(sealed.bytes(), executor)?
                }
            },
        };
        Ok(BranchLifetime::new(incarnation))
    }

    /// Publish that no window is left, unless the last publication holds none or one that admitted
    /// no row, as an evicted branch's last does, and return whether it had to.
    pub(super) fn withdraw_window(&self) -> bool {
        let admitted = match &self.generations.load().value {
            None => false,
            Some(WindowPublishedSnapshot::Live(window)) => window.next_sequence > 0,
            Some(WindowPublishedSnapshot::Sealed(_)) => true,
        };
        if admitted {
            self.publish(None);
        }
        admitted
    }

    /// Whether the window published last asks to be persisted at the snapshot task's next poll
    /// rather than on its interval.
    pub(super) fn persists_promptly(&self) -> bool {
        let published = self.generations.load();
        let Some(WindowPublishedSnapshot::Live(snapshot)) = &published.value else {
            return false;
        };
        snapshot.pace == WindowSavePace::Prompt
    }

    /// Encode the window published last, stamped with the revision it stands at.
    pub(super) async fn latest_snapshot(
        &self,
        executor: &Executor,
    ) -> Result<PersistedRuntimeStateEntry, Report<RuntimePersistenceError>> {
        let published = self.generations.load();
        self.snapshot_of(&published, executor).await
    }

    /// Encode the window published last when its revision is after `after_lsm`. A requester that
    /// already holds that revision costs no encode.
    pub(super) async fn snapshot_after(
        &self,
        after_lsm: Option<u64>,
        executor: &Executor,
    ) -> Result<Option<PersistedRuntimeStateEntry>, Report<RuntimePersistenceError>> {
        let Some(published) = self.generations.load_after(after_lsm) else {
            return Ok(None);
        };
        Ok(Some(self.snapshot_of(&published, executor).await?))
    }

    /// What persisting the window published after `after_lsm` writes, or nothing when that window
    /// is already persisted.
    ///
    /// A live window whose retained rows exceed one snapshot section is sealed in bounded pieces on
    /// quota-owned disk instead of being encoded in memory, so the windows the runtime persists are
    /// bounded by its staging quota rather than by the bulk budget.
    pub(super) async fn persistence_after(
        &self,
        after_lsm: u64,
        executor: &Executor,
        staging: &SnapshotStaging,
    ) -> Result<Option<WindowPersistence>, Report<RuntimePersistenceError>> {
        let Some(published) = self.generations.load_after(Some(after_lsm)) else {
            return Ok(None);
        };
        let section_limit = executor.limits().snapshot_section_bytes.as_u64();
        if let Some(WindowPublishedSnapshot::Live(snapshot)) = &published.value
            && snapshot.retains_more_than(section_limit)
        {
            let lineage = self.placement.checkpoint_lineage.current();
            let artifact =
                seal_window_processor_snapshot(snapshot, published.revision, executor, staging)
                    .await
                    .change_context(RuntimePersistenceError::WindowSnapshot)?;
            return Ok(Some(WindowPersistence::Sealed {
                revision: nervix_models::CheckpointRevision::new(lineage, published.revision),
                artifact,
            }));
        }
        let entry = self.snapshot_of(&published, executor).await?;
        Ok(Some(WindowPersistence::Resident(entry)))
    }

    async fn snapshot_of(
        &self,
        published: &Generation<Option<WindowPublishedSnapshot>>,
        executor: &Executor,
    ) -> Result<PersistedRuntimeStateEntry, Report<RuntimePersistenceError>> {
        let lineage = self.placement.checkpoint_lineage.current();
        let payload = match &published.value {
            Some(WindowPublishedSnapshot::Live(snapshot)) => {
                encode_window_processor_snapshot(snapshot, published.revision, executor)
                    .await
                    .change_context(RuntimePersistenceError::WindowSnapshot)?
            }
            Some(WindowPublishedSnapshot::Sealed(sealed)) => sealed.bytes().to_vec(),
            None => encode_window_processor_snapshot(
                &WindowProcessorStateSnapshot {
                    live_private_bytes: 0,
                    retained: None,
                    private: None,
                    entries: Vec::new(),
                    next_sequence: 0,
                    incarnation: None,
                    accumulators: Vec::new(),
                    copy: WindowCopy::Final,
                    pace: WindowSavePace::Interval,
                },
                published.revision,
                executor,
            )
            .await
            .change_context(RuntimePersistenceError::WindowSnapshot)?,
        };
        Ok(PersistedRuntimeStateEntry {
            lineage,
            lsm: published.revision,
            payload,
        })
    }
}

impl BranchSnapshotCodec for WindowSnapshotCodec {
    type Published = Option<WindowPublishedSnapshot>;

    async fn persist_after(
        state: &ReplicatedWindowProcessorState,
        after_lsm: u64,
        store: &RuntimeStateStore,
        executor: &Executor,
        staging: &SnapshotStaging,
    ) -> RuntimeStateResult<Option<u64>> {
        let persistence = state
            .persistence_after(after_lsm, executor, staging)
            .await
            .change_context(RuntimeStateOperationError::Persistence)?;
        let revision = match persistence {
            None => return Ok(None),
            Some(WindowPersistence::Resident(snapshot)) => {
                store
                    .persist_captured_snapshot(&state.placement, &snapshot)
                    .change_context(RuntimeStateOperationError::Persistence)?;
                snapshot.lsm
            }
            Some(WindowPersistence::Sealed { revision, artifact }) => {
                store
                    .publish_checkpoint_artifact(&state.placement, revision, Arc::new(artifact))
                    .await
                    .change_context(RuntimeStateOperationError::Persistence)?;
                revision.lsm
            }
        };
        Ok(Some(revision))
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod restore_tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
pub(super) mod tests {
    use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
    use meticulous::ResultExt as _;
    use nervix_models::{ParseAsType, SettingDefinition as _};

    use super::*;
    use crate::{
        runtime::{
            RestoreStagingMaxBytes, WindowArgumentColumns, test_schema,
            window_checkpoint_cases::WindowCheckpointCase, window_plan,
        },
        runtime_schema::{
            CompiledSchema, RuntimeRecordBatch, RuntimeRecordMetadata, RuntimeRow, RuntimeValue,
        },
    };

    /// Decodes `payload` as the branch lifetime `incarnation` of a window compiled from `plan`.
    async fn decode_for_branch(
        payload: &[u8],
        executor: &Executor,
        plan: &WindowAccumulatorPlan,
        input_schema: &CompiledSchema,
        incarnation: u64,
    ) -> Result<Option<WindowProcessorStateSnapshot>, Report<WindowSnapshotError>> {
        let arguments = WindowArgumentColumns::snapshot_schema(plan);
        decode_window_processor_snapshot(
            payload,
            executor,
            WindowSnapshotSchemas {
                input: &input_schema.arrow_schema(),
                arguments: &arguments,
            },
            incarnation,
        )
        .await
    }

    #[test]
    fn bolero_window_archive_counts_round_trip() {
        use meticulous::ResultExt as _;
        use nervix_arbitrary::Entropy;

        bolero::check!()
            .with_iterations(256)
            .with_max_len(32)
            .for_each(|bytes: &[u8]| {
                let mut entropy = Entropy::new(bytes);
                let generated = entropy.any_u64();
                let expires_at = Timestamp::from_unix_nanos(entropy.any_i64());
                for bucket in [0, u64::from(u32::MAX) + 1, u64::MAX, generated] {
                    let bucket = usize::try_from(bucket)
                        .assured("the native test and fuzz targets address 64 bits");
                    let value = LinearHistogramDelayedRemovalSnapshot { expires_at, bucket };
                    let encoded = rkyv::to_bytes::<rkyv::rancor::Error>(&value)
                        .assured("the bounded current typed snapshot section encodes");
                    let decoded = rkyv::from_bytes::<
                        LinearHistogramDelayedRemovalSnapshot,
                        rkyv::rancor::Error,
                    >(&encoded)
                    .assured("a current typed snapshot section reads back its own encoding");
                    assert_eq!(decoded, value);
                }
            });
    }

    #[nervix_primitives::test]
    async fn window_snapshot_seals_and_restores_shared_arrow_columns() {
        let plan = window_plan(
            "SET count = COUNT(input.latency)",
            ParseAsType::I64,
            &[("count", ParseAsType::I64)],
        );
        let input_schema = test_schema(&[("latency", ParseAsType::I64)]);
        let at = Timestamp::from_unix_nanos(42);
        let metadata = RuntimeRecordMetadata::from_ingested_at_watermarks(at, at);
        let record = crate::runtime_schema::test_runtime_row([(
            "latency".to_string(),
            RuntimeValue::I64(10),
        )])
        .with_metadata(metadata.clone());
        let argument_schema = WindowArgumentColumns::snapshot_schema(&plan);
        let argument_array: ArrayRef = StdArc::new(Int64Array::from(vec![Some(10)]));
        let argument_batch = RecordBatch::try_new(argument_schema.clone(), vec![argument_array])
            .expect("the argument batch matches its plan");
        let argument_batch = RuntimeRecordBatch::from_record_batch(argument_schema, argument_batch)
            .expect("the argument batch has its declared schema");
        let arguments = RuntimeRow::new(Arc::new(argument_batch), 0, metadata)
            .expect("the argument batch has one row");
        let snapshot = WindowProcessorStateSnapshot {
            live_private_bytes: 0,
            retained: None,
            private: None,
            entries: vec![WindowEntrySnapshot {
                sequence: 5,
                timestamp: at,
                key: None,
                record,
                arguments,
            }],
            next_sequence: 6,
            incarnation: Some(7),
            accumulators: vec![WindowAccumulatorSnapshot::Retained],
            copy: WindowCopy::Final,
            pace: WindowSavePace::Interval,
        };
        let executor = Executor::default();
        let payload = encode_window_processor_snapshot(&snapshot, 3, &executor)
            .await
            .expect("the current snapshot should seal");
        let restored = decode_for_branch(&payload, &executor, &plan, &input_schema, 7)
            .await
            .expect("the current snapshot should open")
            .expect("the incarnation matches");
        assert_eq!(restored.entries.len(), 1);
        assert_eq!(restored.entries[0].sequence, 5);
        assert_eq!(restored.entries[0].timestamp, at);
        assert_eq!(
            restored.entries[0]
                .record
                .value("latency")
                .expect("the record column should be readable"),
            Some(RuntimeValue::I64(10))
        );
        assert_eq!(
            restored.entries[0]
                .arguments
                .value("argument_0")
                .expect("the argument column should be readable"),
            Some(RuntimeValue::I64(10))
        );
        let live = WindowProcessorState::from_snapshot(&plan, &input_schema, &restored)
            .expect("the restored columns should rebuild the accumulator");
        assert_eq!(live.entries.len(), 1);
        assert_eq!(live.incarnation, 7);

        assert!(
            decode_for_branch(&payload, &executor, &plan, &input_schema, 8)
                .await
                .expect("the sealed header is valid")
                .is_none(),
            "a different branch lifetime must not decode the old Arrow sections"
        );
        let mut malformed = payload;
        malformed[0] = b'X';
        let Err(error) = decode_for_branch(&malformed, &executor, &plan, &input_schema, 7).await
        else {
            panic!("a damaged current snapshot header must fail before section decoding");
        };
        assert!(matches!(
            error.current_context(),
            WindowSnapshotError::Invalid {
                issue: WindowSnapshotIssue::Header
            }
        ));
        assert!(
            error
                .to_string()
                .contains("recreate the stored window state")
        );
    }

    #[nervix_primitives::test]
    async fn empty_window_snapshot_preserves_typed_delayed_removals() {
        let plan = window_plan(
            "SET count = COUNT(input.latency)",
            ParseAsType::I64,
            &[("count", ParseAsType::I64)],
        );
        let input_schema = test_schema(&[("latency", ParseAsType::I64)]);
        let removal = LinearHistogramDelayedRemovalSnapshot {
            expires_at: Timestamp::from_unix_nanos(500),
            bucket: 3,
        };
        let snapshot = WindowProcessorStateSnapshot {
            live_private_bytes: 0,
            retained: None,
            private: None,
            entries: Vec::new(),
            next_sequence: 12,
            incarnation: Some(9),
            accumulators: vec![WindowAccumulatorSnapshot::LinearHistogram {
                delayed_removals: vec![removal],
            }],
            copy: WindowCopy::Final,
            pace: WindowSavePace::Interval,
        };
        let executor = Executor::default();
        let payload = encode_window_processor_snapshot(&snapshot, 4, &executor)
            .await
            .expect("an empty window with typed state should seal");
        let restored = decode_for_branch(&payload, &executor, &plan, &input_schema, 9)
            .await
            .expect("the typed section should open")
            .expect("the branch lifetime matches");
        assert!(restored.entries.is_empty());
        assert_eq!(restored.next_sequence, 12);
        match &restored.accumulators[0] {
            WindowAccumulatorSnapshot::LinearHistogram { delayed_removals } => {
                assert_eq!(delayed_removals.len(), 1);
                assert_eq!(
                    delayed_removals[0].expires_at,
                    Timestamp::from_unix_nanos(500)
                );
                assert_eq!(delayed_removals[0].bucket, 3);
            }
            WindowAccumulatorSnapshot::Retained => {
                panic!("the typed aggregate state should survive the snapshot")
            }
        }

        let truncated = &payload[..payload.len() - 1];
        assert!(
            decode_for_branch(truncated, &executor, &plan, &input_schema, 9)
                .await
                .is_err(),
            "a truncated typed section must fail to load"
        );
    }

    /// The plan and schemas of a window that counts `input.latency`, shared by the window snapshot
    /// properties.
    struct WindowSnapshotFixture {
        plan: WindowAccumulatorPlan,
        input_schema: Arc<crate::runtime_schema::CompiledSchema>,
        argument_schema: StdArc<ArrowSchema>,
        argument_nullable: bool,
        nested: bool,
    }

    /// A generated window, the argument value each of its rows holds, and the branch lifetime and
    /// revision it is sealed at.
    struct GeneratedWindow {
        snapshot: WindowProcessorStateSnapshot,
        argument_values: Vec<Option<RuntimeValue>>,
        incarnation: u64,
        revision: u64,
    }

    impl WindowSnapshotFixture {
        fn new() -> Self {
            Self::with_input_type(ParseAsType::I64)
        }

        fn checkpoint() -> Self {
            Self::with_input_type(ParseAsType::String)
        }

        fn checkpoint_lists() -> Self {
            Self::with_input_type(ParseAsType::Vec {
                element: Box::new(ParseAsType::Array {
                    element: Box::new(ParseAsType::String),
                    len: std::num::NonZeroU32::new(2).assured("a pair has two elements"),
                }),
            })
        }

        fn with_input_type(input_type: ParseAsType) -> Self {
            let nested = matches!(input_type, ParseAsType::Vec { .. });
            let plan = window_plan(
                "SET count = COUNT(input.latency)",
                input_type.clone(),
                &[("count", ParseAsType::I64)],
            );
            let input_schema = test_schema(&[("latency", input_type)]);
            let argument_schema = WindowArgumentColumns::snapshot_schema(&plan);
            let argument_nullable = argument_schema.field(0).is_nullable();
            Self {
                plan,
                input_schema,
                argument_schema,
                argument_nullable,
                nested,
            }
        }

        /// Empty and nonempty vectors of fixed string pairs, bounded by the case's scalar
        /// payload budget so a nested row still fits the smallest generated checkpoint section.
        fn nested_value(
            arbitrary: &mut nervix_arbitrary::Arbitrary<'_>,
            bytes: usize,
        ) -> RuntimeValue {
            let count = arbitrary.entropy().count(2);
            let mut values = Vec::with_capacity(count);
            for _ in 0..count {
                let text = arbitrary
                    .entropy()
                    .pick(["a", "b", "c"])
                    .repeat(bytes / count);
                values.push(RuntimeValue::Array(vec![
                    RuntimeValue::String(text),
                    RuntimeValue::String(String::new()),
                ]));
            }
            RuntimeValue::Vec(values)
        }

        fn value_batch(&self, value: &RuntimeValue) -> RuntimeRecordBatch {
            let mut builder = self.input_schema.batch_builder(1);
            builder
                .append(Some(value))
                .assured("the generated value matches its declared type");
            builder.finish_row().assured("the input has one field");
            builder
                .finish()
                .assured("the generated row has its declared schema")
        }

        /// A window of `rows` unparametrized rows sharing one input and one argument batch, admitted at
        /// consecutive sequences from 100 in branch lifetime `incarnation`.
        fn window_of(&self, rows: usize, incarnation: u64) -> WindowProcessorStateSnapshot {
            use meticulous::ResultExt as _;

            let count = i64::try_from(rows).assured("a test window's row count fits i64");
            let latencies: ArrayRef = StdArc::new(Int64Array::from_iter_values(0..count));
            let input_schema = self.input_schema.arrow_schema();
            let input = RecordBatch::try_new(StdArc::clone(&input_schema), vec![latencies])
                .assured("the latency column matches the input schema");
            let input = Arc::new(
                RuntimeRecordBatch::from_record_batch(input_schema, input)
                    .assured("the input batch has its declared schema"),
            );
            let values: ArrayRef = StdArc::new(Int64Array::from_iter_values(0..count));
            let arguments = RecordBatch::try_new(self.argument_schema.clone(), vec![values])
                .assured("the argument column matches its plan's schema");
            let arguments = Arc::new(
                RuntimeRecordBatch::from_record_batch(self.argument_schema.clone(), arguments)
                    .assured("the argument batch has its declared schema"),
            );
            let mut entries = Vec::with_capacity(rows);
            for row in 0..rows {
                let offset = u64::try_from(row).assured("a test row index fits u64");
                let at = Timestamp::from_unix_nanos(
                    i64::try_from(row).assured("a test row index fits i64"),
                );
                let metadata = RuntimeRecordMetadata::from_ingested_at_watermarks(at, at);
                entries.push(WindowEntrySnapshot {
                    sequence: 100_u64
                        .checked_add(offset)
                        .assured("a test window stays far below u64::MAX"),
                    timestamp: at,
                    key: None,
                    record: RuntimeRow::new(Arc::clone(&input), row, metadata.clone())
                        .assured("the row is inside its input batch"),
                    arguments: RuntimeRow::new(Arc::clone(&arguments), row, metadata)
                        .assured("the row is inside its argument batch"),
                });
            }
            let rows = u64::try_from(rows).assured("a test window's row count fits u64");
            WindowProcessorStateSnapshot {
                live_private_bytes: 0,
                retained: None,
                private: None,
                entries,
                next_sequence: 100_u64
                    .checked_add(rows)
                    .assured("a test window stays far below u64::MAX"),
                incarnation: Some(incarnation),
                accumulators: vec![WindowAccumulatorSnapshot::Retained],
                copy: WindowCopy::Final,
                pace: WindowSavePace::Interval,
            }
        }

        /// A window of up to three rows with consecutive sequences and typed aggregate state.
        fn generated(&self, arbitrary: &mut nervix_arbitrary::Arbitrary<'_>) -> GeneratedWindow {
            // A window belongs to one branch, so every row it retains carries the same key.
            let key = crate::runtime::BranchKey::generated_scope(arbitrary);
            let count = arbitrary.entropy().between(0..=3);
            self.generated_rows(arbitrary, key, count, 3, None, None)
        }

        fn generated_checkpoint(
            &self,
            arbitrary: &mut nervix_arbitrary::Arbitrary<'_>,
            case: &WindowCheckpointCase,
        ) -> GeneratedWindow {
            use meticulous::ResultExt as _;

            let rows = u64::try_from(case.rows).assured("at most 192 rows fit in u64");
            self.generated_rows(
                arbitrary,
                case.branch.clone(),
                rows,
                WindowCheckpointCase::MAX_ROWS,
                Some(case.removals),
                Some(case.column_bytes),
            )
        }

        fn generated_rows(
            &self,
            arbitrary: &mut nervix_arbitrary::Arbitrary<'_>,
            key: Option<crate::runtime::BranchKey>,
            count: u64,
            sequence_room: u64,
            removals: Option<usize>,
            column_bytes: Option<usize>,
        ) -> GeneratedWindow {
            use meticulous::{OptionExt as _, ResultExt as _};

            let last_first = u64::MAX
                .checked_sub(sequence_room)
                .assured("the generated row bound is at most 192");
            let first = arbitrary.entropy().boundary_biased(0..=last_first);
            let mut entries = Vec::new();
            let mut argument_values = Vec::new();
            for index in 0..count {
                let low = arbitrary.timestamp();
                let high = arbitrary.timestamp();
                let metadata = RuntimeRecordMetadata::from_ingested_at_watermarks(low, high);
                let (latency, argument, argument_array): (_, _, ArrayRef) = match column_bytes {
                    Some(bytes) if self.nested => {
                        let latency = Self::nested_value(arbitrary, bytes);
                        let argument = if self.argument_nullable && arbitrary.entropy().flag() {
                            None
                        } else {
                            Some(Self::nested_value(arbitrary, bytes))
                        };
                        let array = match &argument {
                            Some(value) => self.value_batch(value).batch().column(0).clone(),
                            None => arrow_array::new_null_array(
                                self.argument_schema.field(0).data_type(),
                                1,
                            ),
                        };
                        (latency, argument, array)
                    }
                    Some(bytes) => {
                        let latency = arbitrary.entropy().pick(["a", "b", "c"]).repeat(bytes);
                        let argument = if self.argument_nullable && arbitrary.entropy().flag() {
                            None
                        } else {
                            Some(arbitrary.entropy().pick(["a", "b", "c"]).repeat(bytes))
                        };
                        let array = StdArc::new(StringArray::from(vec![argument.as_deref()]));
                        (
                            RuntimeValue::String(latency),
                            argument.map(RuntimeValue::String),
                            array,
                        )
                    }
                    None => {
                        let latency = arbitrary.entropy().any_i64();
                        let argument = if self.argument_nullable && arbitrary.entropy().flag() {
                            None
                        } else {
                            Some(arbitrary.entropy().any_i64())
                        };
                        let array = StdArc::new(Int64Array::from(vec![argument]));
                        (
                            RuntimeValue::I64(latency),
                            argument.map(RuntimeValue::I64),
                            array,
                        )
                    }
                };
                let record =
                    RuntimeRow::new(Arc::new(self.value_batch(&latency)), 0, metadata.clone())
                        .assured("the declared input batch holds one row");
                argument_values.push(argument);
                let argument_batch =
                    RecordBatch::try_new(self.argument_schema.clone(), vec![argument_array])
                        .assured("the argument column matches its plan's schema");
                let argument_batch = RuntimeRecordBatch::from_record_batch(
                    self.argument_schema.clone(),
                    argument_batch,
                )
                .assured("the argument batch has its declared schema");
                let arguments = RuntimeRow::new(Arc::new(argument_batch), 0, metadata)
                    .assured("the argument batch has one row");
                entries.push(WindowEntrySnapshot {
                    sequence: first
                        .checked_add(index)
                        .verified("the first sequence leaves room for the generated row bound"),
                    // A window orders its rows by the time each was ingested.
                    timestamp: low,
                    key: key.clone(),
                    record,
                    arguments,
                });
            }
            let next_sequence = if count == 0 {
                arbitrary.entropy().any_u64()
            } else {
                first
                    .checked_add(count)
                    .verified("the first sequence leaves room for the generated row bound")
            };
            let incarnation = arbitrary.entropy().any_u64();
            let accumulators = match removals {
                Some(count) => {
                    let mut delayed_removals = Vec::with_capacity(count);
                    for _ in 0..count {
                        delayed_removals.push(Self::generated_removal(arbitrary));
                    }
                    vec![
                        WindowAccumulatorSnapshot::Retained,
                        WindowAccumulatorSnapshot::LinearHistogram { delayed_removals },
                    ]
                }
                None => arbitrary.records(|arbitrary| {
                    if arbitrary.entropy().flag() {
                        return WindowAccumulatorSnapshot::Retained;
                    }
                    let delayed_removals = arbitrary.records(Self::generated_removal);
                    WindowAccumulatorSnapshot::LinearHistogram { delayed_removals }
                }),
            };
            let copy = if arbitrary.entropy().flag() {
                WindowCopy::Final
            } else {
                WindowCopy::Running {
                    published_at: arbitrary.timestamp(),
                }
            };
            let snapshot = WindowProcessorStateSnapshot {
                live_private_bytes: 0,
                retained: None,
                private: None,
                entries,
                next_sequence,
                incarnation: Some(incarnation),
                accumulators,
                copy,
                pace: WindowSavePace::Interval,
            };
            GeneratedWindow {
                snapshot,
                argument_values,
                incarnation,
                revision: arbitrary.entropy().any_u64(),
            }
        }

        fn generated_removal(
            arbitrary: &mut nervix_arbitrary::Arbitrary<'_>,
        ) -> LinearHistogramDelayedRemovalSnapshot {
            use meticulous::ResultExt as _;

            LinearHistogramDelayedRemovalSnapshot {
                expires_at: arbitrary.timestamp(),
                bucket: usize::try_from(arbitrary.entropy().any_u64())
                    .assured("the native test and fuzz targets address 64 bits"),
            }
        }

        async fn open(
            &self,
            payload: &[u8],
            executor: &Executor,
            incarnation: u64,
        ) -> Result<Option<WindowProcessorStateSnapshot>, Report<WindowSnapshotError>> {
            decode_for_branch(
                payload,
                executor,
                &self.plan,
                &self.input_schema,
                incarnation,
            )
            .await
        }

        /// Asserts that `payload` fails to open with the snapshot's typed failure, opens nothing
        /// for this branch lifetime, or opens a window that seals to a payload which opens and
        /// seals back to the same bytes.
        async fn assert_opens_typed_or_canonically(
            &self,
            payload: &[u8],
            executor: &Executor,
            incarnation: u64,
            revision: u64,
        ) {
            use meticulous::{OptionExt as _, ResultExt as _};

            let restored = match self.open(payload, executor, incarnation).await {
                Ok(Some(restored)) => restored,
                Ok(None) => return,
                Err(report) => {
                    // A damaged header can declare more rows than the node's state-read memory
                    // could ever hold, which is refused before either section is opened.
                    assert!(
                        matches!(
                            report.current_context(),
                            WindowSnapshotError::Decode { .. }
                                | WindowSnapshotError::Invalid { .. }
                                | WindowSnapshotError::Admission
                        ),
                        "{report:?}"
                    );
                    return;
                }
            };
            let sealed = encode_window_processor_snapshot(&restored, revision, executor)
                .await
                .assured("a window that opened seals again");
            let reopened = self
                .open(&sealed, executor, incarnation)
                .await
                .assured("a sealed window opens")
                .verified("it was sealed for this branch lifetime");
            let resealed = encode_window_processor_snapshot(&reopened, revision, executor)
                .await
                .assured("a reopened window seals again");
            assert_eq!(resealed, sealed);
        }
    }

    /// `payload` damaged once at a generated position: a flipped bit, a cut, appended bytes, or a
    /// four-byte little-endian length overwritten with a boundary value.
    pub(in crate::runtime) fn damaged(
        arbitrary: &mut nervix_arbitrary::Arbitrary<'_>,
        mut payload: Vec<u8>,
    ) -> Vec<u8> {
        use meticulous::{OptionExt as _, ResultExt as _};

        let length = u64::try_from(payload.len()).assured("a payload length fits in u64");
        let position = arbitrary.entropy().up_to(length);
        let position = usize::try_from(position).verified("a position at most the payload length");
        match arbitrary.entropy().byte() % 4 {
            0 => {
                let bit = arbitrary.entropy().byte() % 8;
                if let Some(byte) = payload.get_mut(position) {
                    *byte ^= 1_u8 << bit;
                }
            }
            1 => payload.truncate(position),
            2 => {
                let added = arbitrary.entropy().count(16);
                for _ in 0..added {
                    payload.push(arbitrary.entropy().byte());
                }
            }
            _ => {
                let whole =
                    u32::try_from(payload.len()).assured("a sealed test window is far below 4 GiB");
                let value = arbitrary.entropy().pick([0, 1, whole, u32::MAX]);
                for (offset, byte) in value.to_le_bytes().into_iter().enumerate() {
                    let index = position.checked_add(offset).verified(
                        "a position at most a test payload's length is far below usize::MAX",
                    );
                    if let Some(slot) = payload.get_mut(index) {
                        *slot = byte;
                    }
                }
            }
        }
        payload
    }

    /// A sealed window restores every retained row: its sequence, its ingestion time, its branch
    /// bit for bit, its input and argument values with their metadata, and the window's next
    /// sequence, branch lifetime and every aggregate's typed state. A snapshot of another branch
    /// lifetime restores nothing, and its header alone names the lifetime it was sealed for.
    #[test]
    fn bolero_window_snapshots_restore_every_retained_row_and_typed_state() {
        use meticulous::{OptionExt as _, ResultExt as _};
        use nervix_arbitrary::{Arbitrary, Domain};

        let scalar = WindowSnapshotFixture::checkpoint();
        let nested = WindowSnapshotFixture::checkpoint_lists();
        bolero::check!()
            .with_iterations(128)
            .with_max_len(2048)
            .for_each(|bytes: &[u8]| {
                let runtime = nervix_primitives::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .assured("a property runtime opens");
                let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);
                let fixture = if arbitrary.entropy().flag() {
                    &nested
                } else {
                    &scalar
                };
                let case = WindowCheckpointCase::generated(arbitrary.entropy());
                let executor = case.executor();
                let generated = fixture.generated_checkpoint(&mut arbitrary, &case);
                runtime.block_on(async {
                    let payload = encode_window_processor_snapshot(
                        &generated.snapshot,
                        generated.revision,
                        &executor,
                    )
                    .await
                    .assured("a bounded generated window seals");
                    let restored = fixture
                        .open(&payload, &executor, generated.incarnation)
                        .await
                        .assured("a sealed window opens")
                        .verified("the branch lifetime is the one it was sealed for");
                    assert_window_snapshots_match(
                        &restored,
                        &generated.snapshot,
                        &generated.argument_values,
                    );
                    let other = fixture
                        .open(&payload, &executor, generated.incarnation ^ 1)
                        .await
                        .assured("a sealed window header opens");
                    assert!(other.is_none(), "another branch lifetime restores nothing");
                    let recorded =
                        layout::WindowCheckpointLayout::recorded_lifetime(&payload, &executor)
                            .assured("a sealed window header opens");
                    assert_eq!(
                        recorded,
                        Some(generated.incarnation),
                        "the header names the lifetime the window was sealed for"
                    );
                });
            });
    }

    /// A window sealed in pieces on quota-owned disk is the same container, byte for byte, as its
    /// resident encoding, so either one restores the window the other does.
    #[test]
    fn bolero_sealed_window_checkpoints_match_their_resident_encoding() {
        use meticulous::{OptionExt as _, ResultExt as _};
        use nervix_arbitrary::{Arbitrary, Domain};

        let scalar = WindowSnapshotFixture::checkpoint();
        let nested = WindowSnapshotFixture::checkpoint_lists();
        bolero::check!()
            .with_iterations(64)
            .with_max_len(2048)
            .for_each(|bytes: &[u8]| {
                let runtime = nervix_primitives::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .assured("a property runtime opens");
                let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);
                let fixture = if arbitrary.entropy().flag() {
                    &nested
                } else {
                    &scalar
                };
                let case = WindowCheckpointCase::generated(arbitrary.entropy());
                let executor = case.executor();
                let directory = tempfile::tempdir().assured("the staging directory opens");
                let staging = SnapshotStaging::new(
                    directory.path().to_path_buf(),
                    executor.clone(),
                    crate::runtime::snapshot_staging::SnapshotStagingLimits::default(),
                );
                let generated = fixture.generated_checkpoint(&mut arbitrary, &case);
                runtime.block_on(async {
                    let resident = encode_window_processor_snapshot(
                        &generated.snapshot,
                        generated.revision,
                        &executor,
                    )
                    .await
                    .assured("a bounded generated window encodes in memory");
                    let sealed = seal_window_processor_snapshot(
                        &generated.snapshot,
                        generated.revision,
                        &executor,
                        &staging,
                    )
                    .await
                    .assured("a bounded generated window seals in pieces");
                    let sealed_bytes =
                        std::fs::read(sealed.path()).assured("the sealed checkpoint reads");
                    assert_eq!(
                        sealed.length(),
                        u64::try_from(sealed_bytes.len()).assured("fits")
                    );
                    assert_eq!(sealed.digest(), *blake3::hash(&sealed_bytes).as_bytes());
                    assert_eq!(
                        sealed_bytes, resident,
                        "the sealed pieces concatenate into the resident container"
                    );
                    let restored = fixture
                        .open(&sealed_bytes, &executor, generated.incarnation)
                        .await
                        .assured("a sealed checkpoint opens")
                        .verified("the checkpoint preserves its branch lifetime");
                    assert_window_snapshots_match(
                        &restored,
                        &generated.snapshot,
                        &generated.argument_values,
                    );
                });
                assert_eq!(executor.data_memory().total_bytes, 0);
            });
    }

    /// An executor whose snapshot sections and identity records are small, so a test window
    /// counts as one too large to persist in memory and seals in several groups.
    fn narrow_executor() -> Executor {
        use meticulous::ResultExt as _;

        Executor::new(nervix_execution::ExecutionConfig {
            limits: nervix_execution::OperationLimits {
                snapshot_section_bytes: ubyte::ByteUnit::Byte(4096),
                snapshot_record_bytes: ubyte::ByteUnit::Byte(512),
                ..nervix_execution::OperationLimits::default()
            },
            ..nervix_execution::ExecutionConfig::default()
        })
        .assured("narrow snapshot limits within the default bulk budget are valid")
    }

    #[nervix_primitives::test]
    async fn generated_checkpoint_cases_split_columns_identities_and_typed_sections() {
        use meticulous::{OptionExt as _, ResultExt as _};
        use nervix_arbitrary::{Arbitrary, Domain};

        let fixture = WindowSnapshotFixture::checkpoint();
        for parametrized in [false, true] {
            nervix_primitives::task::consume_budget().await;
            let mut identity_groups = None;
            let mut column_groups = None;
            for (section_limit, record_limit, padded) in
                [(0, 0, false), (0, 2, false), (0, 2, true), (2, 2, true)]
            {
                nervix_primitives::task::consume_budget().await;
                let seed = [
                    section_limit,
                    record_limit,
                    192,
                    96,
                    u8::from(padded),
                    u8::from(parametrized),
                ];
                let mut arbitrary = Arbitrary::new(&seed, Domain::Vocabulary);
                let case = WindowCheckpointCase::generated(arbitrary.entropy());
                let executor = case.executor();
                let generated = fixture.generated_checkpoint(&mut arbitrary, &case);
                let payload = encode_window_processor_snapshot(
                    &generated.snapshot,
                    generated.revision,
                    &executor,
                )
                .await
                .assured("a bounded generated checkpoint encodes");
                let length = u32::from_le_bytes(
                    payload[WINDOW_SNAPSHOT_MAGIC.len()..WINDOW_SNAPSHOT_FRAME_BYTES]
                        .try_into()
                        .assured("the checkpoint frame contains a four-byte header length"),
                );
                let length = usize::try_from(length).assured("the bounded header is addressable");
                let header_end = WINDOW_SNAPSHOT_FRAME_BYTES
                    .checked_add(length)
                    .assured("the bounded header and its frame fit in memory");
                let header = decode_aligned_rkyv::<WindowSnapshotHeader>(
                    &payload[WINDOW_SNAPSHOT_FRAME_BYTES..header_end],
                )
                .assured("the current checkpoint header opens");
                assert_eq!(header.revision, generated.revision);
                let input_end = header_end
                    .checked_add(usize::try_from(header.input_bytes).assured("input fits memory"))
                    .assured("the bounded input container fits memory");
                let arguments_end = input_end
                    .checked_add(
                        usize::try_from(header.argument_bytes).assured("arguments fit memory"),
                    )
                    .assured("the bounded argument container fits memory");
                let header_limit = executor.limits().snapshot_header_bytes.as_u64();
                let input = crate::runtime::inspect_sealed_container(
                    &payload[header_end..input_end],
                    header_limit,
                )
                .assured("the input container has valid bounded sections");
                let arguments = crate::runtime::inspect_sealed_container(
                    &payload[input_end..arguments_end],
                    header_limit,
                )
                .assured("the argument container has valid bounded sections");
                assert_eq!(input.records, WindowCheckpointCase::MAX_ROWS);
                assert_eq!(arguments.records, WindowCheckpointCase::MAX_ROWS);
                if record_limit == 0 {
                    assert!(input.groups > 1 && arguments.groups > 1);
                    assert!(
                        header.typed_sections > 1,
                        "delayed removals span typed sections"
                    );
                    identity_groups = Some(arguments.groups);
                } else if !padded {
                    assert!(
                        arguments.groups < identity_groups.verified("the narrow record ran first"),
                        "the wider identities preserve more rows in each group"
                    );
                } else if section_limit == 0 {
                    assert!(input.groups > 1 && arguments.groups > 1);
                    column_groups = Some(arguments.groups);
                } else {
                    assert!(
                        arguments.groups < column_groups.verified("the narrow columns ran first"),
                        "the wider columns preserve more rows in each group"
                    );
                }
                let restored = fixture
                    .open(&payload, &executor, generated.incarnation)
                    .await
                    .assured("the split checkpoint opens")
                    .verified("the checkpoint keeps its branch lifetime");
                assert_window_snapshots_match(
                    &restored,
                    &generated.snapshot,
                    &generated.argument_values,
                );
            }
        }
    }

    /// A published window persists in memory while its rows fit one snapshot section, and is
    /// sealed in pieces for segmented publication once they do not; both persist the window it
    /// published.
    #[nervix_primitives::test]
    async fn a_window_beyond_one_section_persists_through_sealed_pieces() {
        use meticulous::{OptionExt as _, ResultExt as _};

        let fixture = WindowSnapshotFixture::new();
        let executor = narrow_executor();
        let directory = tempfile::tempdir().assured("the staging directory opens");
        let staging = SnapshotStaging::new(
            directory.path().to_path_buf(),
            executor.clone(),
            crate::runtime::snapshot_staging::SnapshotStagingLimits::default(),
        );
        let small = fixture.window_of(1, 9);
        let large = fixture.window_of(300, 9);
        let placement = RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: nervix_models::DomainName::parse("test").assured("a valid domain name"),
            state: super::super::RuntimeState::WindowProcessor {
                schema: nervix_models::SchemaFingerprint::from_digest([3; 32]),
            },
            kind: nervix_models::ModelKind::WindowProcessor,
            identifier: nervix_models::ModelName::parse("latency_window")
                .assured("a valid model name"),
            unit: nervix_models::Unit::SINGLE,
            branch_key: None,
        };
        let state = ReplicatedWindowProcessorState::new(placement, None);
        assert!(
            state
                .persistence_after(0, &executor, &staging)
                .await
                .assured("an unpublished window needs no persistence")
                .is_none()
        );
        let small_revision = state
            .generations
            .publish(Some(WindowPublishedSnapshot::Live(small.clone())));
        let resident = state
            .persistence_after(0, &executor, &staging)
            .await
            .assured("a small window persists")
            .verified("a newer window was published");
        let WindowPersistence::Resident(entry) = resident else {
            panic!("a window within one section persists in memory");
        };
        assert_eq!(entry.lsm, small_revision);
        assert_eq!(
            entry.payload,
            encode_window_processor_snapshot(&small, small_revision, &executor)
                .await
                .assured("the small window encodes")
        );
        let large_revision = state
            .generations
            .publish(Some(WindowPublishedSnapshot::Live(large.clone())));
        let sealed = state
            .persistence_after(small_revision, &executor, &staging)
            .await
            .assured("a large window persists")
            .verified("a newer window was published");
        let WindowPersistence::Sealed { revision, artifact } = sealed else {
            panic!("a window beyond one section seals in pieces");
        };
        assert_eq!(revision.lsm, large_revision);
        let payload = std::fs::read(artifact.path()).assured("the sealed window reads");
        assert_eq!(
            payload,
            encode_window_processor_snapshot(&large, large_revision, &executor)
                .await
                .assured("the large window still fits the bulk budget in memory"),
            "the window sealed in several groups is its resident container"
        );
        let restored = fixture
            .open(&payload, &executor, 9)
            .await
            .assured("the sealed window opens")
            .verified("the sealed window names its branch lifetime");
        assert_eq!(restored.entries.len(), 300);
        assert_eq!(restored.next_sequence, large.next_sequence);
        assert!(
            state
                .persistence_after(large_revision, &executor, &staging)
                .await
                .assured("a persisted window needs nothing more")
                .is_none()
        );

        let storage_directory = tempfile::tempdir().assured("the state directory opens");
        let database = fjall::Database::builder(storage_directory.path())
            .open()
            .assured("the state database opens");
        let store = RuntimeStateStore::from_database(
            database,
            Executor::default(),
            RestoreStagingMaxBytes::default_value(&()).as_u64(),
            nervix_models::LocalDatabaseFailures::unowned(nervix_models::LocalDatabase::Node),
        )
        .assured("the state store opens");
        assert_eq!(
            state
                .persist_published(&store, &executor, &staging)
                .await
                .assured("the branch owner persists the segmented window"),
            Some(large_revision)
        );
        let stored = store
            .latest_snapshot(&state.placement)
            .assured("the stored window reads")
            .verified("the branch owner published the window");
        assert_eq!(stored.lsm, large_revision);
        assert_eq!(stored.payload, payload);
        assert_eq!(state.generations.last_persisted_lsm(), large_revision);
        assert!(
            state
                .persist_published(&store, &executor, &staging)
                .await
                .assured("the branch owner already persisted this generation")
                .is_none()
        );
    }

    /// Delayed removals that need several typed sections are sealed one section at a time into
    /// the container the resident encoding writes, and the window opens with every one of them.
    #[nervix_primitives::test]
    async fn delayed_removals_beyond_one_typed_section_seal_into_the_resident_container() {
        use meticulous::{OptionExt as _, ResultExt as _};

        let fixture = WindowSnapshotFixture::new();
        // A typed section of 512 bytes carries eight delayed removals.
        let executor = narrow_executor();
        let directory = tempfile::tempdir().assured("the staging directory opens");
        let staging = SnapshotStaging::new(
            directory.path().to_path_buf(),
            executor.clone(),
            crate::runtime::snapshot_staging::SnapshotStagingLimits::default(),
        );
        let mut delayed_removals = Vec::new();
        for removal in 0..20_usize {
            let expires_at = i64::try_from(removal).assured("a test removal index fits i64");
            delayed_removals.push(LinearHistogramDelayedRemovalSnapshot {
                expires_at: Timestamp::from_unix_nanos(expires_at),
                bucket: removal % 5,
            });
        }
        let mut window = fixture.window_of(3, 9);
        window.accumulators = vec![
            WindowAccumulatorSnapshot::Retained,
            WindowAccumulatorSnapshot::LinearHistogram {
                delayed_removals: delayed_removals.clone(),
            },
        ];
        let resident = encode_window_processor_snapshot(&window, 4, &executor)
            .await
            .assured("the window encodes in memory");
        let sealed = seal_window_processor_snapshot(&window, 4, &executor, &staging)
            .await
            .assured("the window seals in pieces");
        let sealed = std::fs::read(sealed.path()).assured("the sealed checkpoint reads");
        assert_eq!(
            sealed, resident,
            "typed sections sealed one at a time concatenate into the resident container"
        );
        let restored = fixture
            .open(&sealed, &executor, 9)
            .await
            .assured("the sealed window opens")
            .verified("the sealed window names its branch lifetime");
        let WindowAccumulatorSnapshot::LinearHistogram {
            delayed_removals: restored_removals,
        } = &restored.accumulators[1]
        else {
            panic!("the second aggregate is a linear histogram");
        };
        assert_eq!(restored_removals, &delayed_removals);
        assert_eq!(executor.data_memory().total_bytes, 0);
    }

    /// A window may retain more rows than one relay's row-view metadata ceiling, and a branch
    /// reopens all of them, reserved in the node's total while it does.
    #[nervix_primitives::test]
    async fn a_window_beyond_one_relays_row_view_ceiling_reopens() {
        use meticulous::{OptionExt as _, ResultExt as _};

        let fixture = WindowSnapshotFixture::new();
        let executor = Executor::default();
        let window = fixture.window_of(100_000, 9);
        let payload = encode_window_processor_snapshot(&window, 5, &executor)
            .await
            .assured("a window of small rows encodes in memory");
        let restored = fixture
            .open(&payload, &executor, 9)
            .await
            .assured("every retained row reopens")
            .verified("the window names its branch lifetime");
        assert_eq!(restored.entries.len(), 100_000);
        assert_eq!(restored.entries[99_999].sequence, 100_099);
        drop(restored);
        assert_eq!(executor.snapshot().data.total_bytes, 0);
    }

    /// A window whose rows alone exceed the whole bulk budget is refused by the resident encoding
    /// before it encodes a section for nothing.
    #[nervix_primitives::test]
    async fn the_resident_encoding_refuses_a_window_beyond_the_bulk_budget_first() {
        use meticulous::ResultExt as _;

        let fixture = WindowSnapshotFixture::new();
        let executor = Executor::new(nervix_execution::ExecutionConfig {
            data: nervix_execution::DataLimits {
                data: ubyte::ByteUnit::Byte((ubyte::ByteUnit::Kibibyte(512)).as_u64() / 2),
                quiesce_extra: ubyte::ByteUnit::Byte(
                    (ubyte::ByteUnit::Kibibyte(512)).as_u64().div_ceil(2),
                ),
                ..nervix_execution::ExecutionConfig::default().data
            },
            limits: nervix_execution::OperationLimits {
                relay_encoded_bytes: ubyte::ByteUnit::Kibibyte(1),
                relay_decoded_bytes: ubyte::ByteUnit::Kibibyte(1),
                relay_scratch_bytes: ubyte::ByteUnit::Kibibyte(1),
                snapshot_section_bytes: ubyte::ByteUnit::Kibibyte(64),
                snapshot_record_bytes: ubyte::ByteUnit::Kibibyte(16),
                snapshot_header_bytes: ubyte::ByteUnit::Kibibyte(16),
                bulk_chunk_bytes: ubyte::ByteUnit::Kibibyte(16),
                ..nervix_execution::OperationLimits::default()
            },
            ..nervix_execution::ExecutionConfig::default()
        })
        .assured("a small bulk budget above two sections is valid");
        let window = fixture.window_of(40_000, 9);
        let granted = executor.snapshot().data.granted;
        let error = encode_window_processor_snapshot(&window, 1, &executor)
            .await
            .expect_err("a window larger than the whole bulk budget is refused");
        assert!(matches!(
            error.current_context(),
            WindowSnapshotError::Admission
        ));
        assert_eq!(
            executor.snapshot().data.granted,
            granted,
            "no section was encoded for a window that can never be held whole"
        );
    }

    /// A sealed window damaged once, and arbitrary bytes behind the snapshot's magic, either fail
    /// to open with the snapshot's typed failure, open nothing for the branch lifetime, or open a
    /// window that seals to a payload which opens and seals back to the same bytes.
    #[test]
    fn bolero_malformed_window_snapshots_fail_typed() {
        use meticulous::ResultExt as _;
        use nervix_arbitrary::{Arbitrary, Domain};

        let fixture = WindowSnapshotFixture::new();
        bolero::check!()
            .with_iterations(256)
            .with_max_len(4096)
            .for_each(|bytes: &[u8]| {
                let runtime = nervix_primitives::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .assured("a property runtime opens");
                let executor = Executor::default();
                let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);
                let generated = fixture.generated(&mut arbitrary);
                runtime.block_on(async {
                    let payload = encode_window_processor_snapshot(
                        &generated.snapshot,
                        generated.revision,
                        &executor,
                    )
                    .await
                    .assured("a bounded generated window seals");
                    let payload = damaged(&mut arbitrary, payload);
                    fixture
                        .assert_opens_typed_or_canonically(
                            &payload,
                            &executor,
                            generated.incarnation,
                            generated.revision,
                        )
                        .await;

                    let mut framed = WINDOW_SNAPSHOT_MAGIC.to_vec();
                    framed.extend_from_slice(bytes);
                    fixture
                        .assert_opens_typed_or_canonically(
                            &framed,
                            &executor,
                            generated.incarnation,
                            generated.revision,
                        )
                        .await;
                });
            });
    }

    /// Asserts that `restored` holds exactly the rows, sequences and typed state of `expected`.
    fn assert_window_snapshots_match(
        restored: &WindowProcessorStateSnapshot,
        expected: &WindowProcessorStateSnapshot,
        arguments: &[Option<RuntimeValue>],
    ) {
        use meticulous::ResultExt as _;

        let key_bits = |key: &Option<crate::runtime::BranchKey>| {
            rkyv::to_bytes::<rkyv::rancor::Error>(&crate::runtime::BranchKey::to_remote_key(key))
                .assured("a remote branch key archives")
                .to_vec()
        };
        assert_eq!(restored.entries.len(), expected.entries.len());
        assert_eq!(arguments.len(), expected.entries.len());
        for ((restored, expected), argument) in restored
            .entries
            .iter()
            .zip(&expected.entries)
            .zip(arguments)
        {
            assert_eq!(restored.sequence, expected.sequence);
            assert_eq!(restored.timestamp, expected.timestamp);
            assert_eq!(key_bits(&restored.key), key_bits(&expected.key));
            assert_eq!(
                restored.record.one_row_batch().batch(),
                expected.record.one_row_batch().batch(),
                "the input schema and complete row survive"
            );
            assert_eq!(
                restored.arguments.one_row_batch().batch(),
                expected.arguments.one_row_batch().batch(),
                "the argument schema and complete row survive"
            );
            assert_eq!(
                restored
                    .record
                    .value("latency")
                    .assured("the restored row reads"),
                expected
                    .record
                    .value("latency")
                    .assured("the generated row reads")
            );
            for (restored, expected) in [
                (restored.record.metadata(), expected.record.metadata()),
                (restored.arguments.metadata(), expected.arguments.metadata()),
            ] {
                assert_eq!(
                    restored.ingested_at_low_watermark(),
                    expected.ingested_at_low_watermark()
                );
                assert_eq!(
                    restored.ingested_at_high_watermark(),
                    expected.ingested_at_high_watermark()
                );
            }
            assert_eq!(
                restored
                    .arguments
                    .value("argument_0")
                    .assured("the restored argument reads"),
                argument.clone()
            );
        }
        assert_eq!(restored.next_sequence, expected.next_sequence);
        assert_eq!(restored.incarnation, expected.incarnation);
        assert_eq!(
            restored.copy, expected.copy,
            "the copy kind and its instant survive"
        );
        assert_eq!(restored.accumulators.len(), expected.accumulators.len());
        for (restored, expected) in restored.accumulators.iter().zip(&expected.accumulators) {
            match (restored, expected) {
                (WindowAccumulatorSnapshot::Retained, WindowAccumulatorSnapshot::Retained) => {}
                (
                    WindowAccumulatorSnapshot::LinearHistogram {
                        delayed_removals: restored,
                    },
                    WindowAccumulatorSnapshot::LinearHistogram {
                        delayed_removals: expected,
                    },
                ) => assert_eq!(restored, expected),
                (restored, expected) => panic!("{restored:?} restored as {expected:?}"),
            }
        }
    }
}
