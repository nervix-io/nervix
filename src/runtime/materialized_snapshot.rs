//! The sealed columnar form one relay's materialized records are captured and restored in.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The sealed snapshot container, the immutable generation captured under the
//!   ownership barrier, encoding that generation into a header and bounded Arrow sections, and
//!   decoding a sealed snapshot back into rows.
//! - **Depends on.** The Arrow body codec, the executor that admits and charges the work, and the
//!   vocabulary's branch keys, watermarks and timestamps.
//! - **Must not know.** Who asked for a snapshot, where a sealed snapshot is stored, or how its
//!   bytes reach another node.
//!
//! Records travel as Arrow columns and nothing else. Branch keys, revisions, fences and watermarks
//! are scalar identities and stay scalar; they are described beside the columns rather than folded
//! into them. A snapshot larger than one section limit becomes more sections, never one larger
//! section, so a receiver never decodes a whole snapshot as a single value.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

#[path = "materialized_checkpoint_reader.rs"]
mod checkpoint_reader;
#[path = "materialized_container_memory.rs"]
mod container_memory;

use std::{
    io::{Read as _, Write as _},
    ops::Range,
};

pub(in crate::runtime) mod column_index;

use arch_into::ArchInto as _;
use arrow_schema::Schema as ArrowSchema;
pub(crate) use checkpoint_reader::CapturedMaterializedCheckpoint;
pub(in crate::runtime) use container_memory::{
    ContainerOpening, ResidentContainer, ResidentEncodingPlan, SealedContainerLayout,
    SealedGroupLayout,
};
use container_memory::{
    EncodingCharges, GroupFill, GroupOpening, IdentityTally, column_decoding, column_encoding,
    empty_section_length, header_bytes, identity_kept_bound, identity_kept_bytes,
    identity_open_scratch,
};
use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_execution::{
    AdmissionError, BudgetedBuffer, ChargedBytes, CpuForm, CpuSemaphore, Executor, MemoryClass,
    Reservation,
};
use nervix_models::RemoteRuntimeRecordMetadata;
use nervix_primitives::sync::{Arc, StdArc};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use thiserror::Error;

#[cfg(test)]
use super::snapshot_staging::StagedArtifactReader;
use super::{
    BranchKey,
    snapshot_staging::{
        SnapshotStaging, StagedArtifact, StagedPieces, StagedPiecesMark, StagedSnapshot,
    },
};
use crate::runtime_schema::{
    ArrowBodyError, RowsLayout, RuntimeRecordBatch, RuntimeRecordMetadata, RuntimeRow,
};

/// The first bytes of every sealed runtime snapshot. A file that does not start with them is not
/// one of ours, and is refused before any length it declares is believed.
const SEALED_SNAPSHOT_MAGIC: [u8; 8] = *b"NVXSNAPS";

/// How many bytes every declared length occupies, in the container header and in each section.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the sealed snapshot format encodes lengths as four-byte words"
    )
)]
const LENGTH_PREFIX_BYTES: usize = 4;

/// The prefix each section carries: one byte of kind and its declared length.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a sealed section carries one kind byte and one length word"
    )
)]
const SECTION_FRAME_BYTES: usize = 1 + LENGTH_PREFIX_BYTES;

/// The prefix the container carries: the magic and the header length that follows it.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the sealed container prefixes its header with magic and one length word"
    )
)]
const CONTAINER_FRAME_BYTES: usize = SEALED_SNAPSHOT_MAGIC.len() + LENGTH_PREFIX_BYTES;

/// Why a materialized relay snapshot could not be sealed or opened.
#[derive(Debug, Error)]
pub(crate) enum MaterializedSnapshotError {
    #[error("materialized snapshot memory admission was refused")]
    Admission,
    #[error("materialized row views exceed their addressable runtime metadata bound")]
    MetadataTooLarge,
    #[error("metadata for {records} materialized row views cannot fit an addressable allocation")]
    MetadataAddressability { records: usize },
    #[error("the snapshot could not be admitted for execution")]
    Execution,
    #[error("failed to encode the materialized relay snapshot: {reason}")]
    Encode { reason: String },
    #[error("the sealed snapshot does not begin with a Nervix snapshot header")]
    NotASnapshot,
    #[error("the sealed snapshot ends inside its {section}")]
    Truncated { section: &'static str },
    #[error("a sealed snapshot header of {size} bytes exceeds the {limit} byte limit")]
    HeaderTooLarge { size: u64, limit: u64 },
    #[error("a sealed snapshot record of {size} bytes exceeds the {limit} byte limit")]
    RecordTooLarge { size: u64, limit: u64 },
    #[error("a sealed snapshot Arrow section of {size} bytes exceeds the {limit} byte limit")]
    SectionTooLarge { size: u64, limit: u64 },
    #[error("the sealed snapshot carries section kind {kind} where {expected} was declared")]
    UnexpectedSection { kind: u8, expected: &'static str },
    #[error(
        "the sealed snapshot describes {declared} records where its columns carry {actual} rows"
    )]
    LengthMismatch { declared: usize, actual: usize },
    #[error(
        "the ownership assignment changed from fence {captured} to {current} while the snapshot          was being sealed"
    )]
    OwnershipChanged { captured: u64, current: u64 },
    #[error("failed to decode the materialized relay snapshot: {reason}")]
    Decode { reason: String },
}

impl MaterializedSnapshotError {
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies the typed snapshot error conversion")
    )]
    fn encoding(error: impl ToString) -> Report<Self> {
        Report::new(Self::Encode {
            reason: error.to_string(),
        })
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies the typed snapshot error conversion")
    )]
    fn decoding(error: impl ToString) -> Report<Self> {
        Report::new(Self::Decode {
            reason: error.to_string(),
        })
    }

    fn arrow(error: Report<ArrowBodyError>, failure: Self) -> Report<Self> {
        let context = match error.current_context() {
            ArrowBodyError::Admission => Self::Admission,
            ArrowBodyError::Execution | ArrowBodyError::Cancelled => Self::Execution,
            _ => failure,
        };
        error.change_context(context)
    }
}

macro_rules! declare_sealed_section_kinds {
    ($($(#[$doc:meta])* $Kind:ident = $tag:literal,)+) => {
        /// The kind of one section in a sealed snapshot, and the byte it occupies on disk. Each
        /// kind is bounded by its own limit, so no section can be enlarged by claiming to be a
        /// different one.
        #[derive(Debug, Clone, Copy, PartialEq, Eq, strum::FromRepr, strum::IntoStaticStr)]
        #[strum(serialize_all = "snake_case")]
        #[repr(u8)]
        enum SealedSectionKind {
            $($(#[$doc])* $Kind = $tag,)+
        }

        impl From<SealedSectionKind> for u8 {
            fn from(kind: SealedSectionKind) -> Self {
                match kind {
                    $(SealedSectionKind::$Kind => $tag,)+
                }
            }
        }
    };
}

declare_sealed_section_kinds! {
    /// The scalar identity of one group of records: their branch keys and watermarks.
    RecordIdentities = 1,
    /// The Arrow columns of one group of records.
    RecordColumns = 2,
}

/// What one sealed snapshot states about itself before any of its sections are read.
#[derive(Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
struct SealedSnapshotHeader {
    /// The state revision every section in this snapshot was captured at.
    revision: u64,
    /// The ownership assignment that captured it. A snapshot sealed under a superseded assignment
    /// is refused rather than installed.
    fence: u64,
    /// The branch lifecycle generation the capture observed, so an evicted and reappearing branch
    /// cannot be restored from a snapshot taken before it left.
    branch_generation: u64,
    /// How many records the sections together carry.
    records: u64,
    /// How many groups follow, each an identity record and the Arrow section it describes.
    groups: u32,
}

/// Validated capacities and the charge for the row views retained during installation.
struct MaterializedRecordLayout {
    records: usize,
    groups: usize,
    metadata_bytes: u64,
}

/// Whose rows an opened container restores, which decides how many row views it may hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum RestoredRows {
    /// A relay's materialized records, within the resolved relay memory budget.
    Relay,
    /// The rows a processor branch keeps, which its processor's own model bounds: a window's retained
    /// rows, or the rows a reorderer holds and their order. As many as the state-read memory class
    /// holds while the branch reopens.
    Window,
}

impl RestoredRows {
    /// The row-view metadata this kind of container may restore, when it has its own ceiling.
    fn ceiling(self, relay_budget: u64) -> Option<u64> {
        match self {
            Self::Relay => Some(relay_budget),
            Self::Window => None,
        }
    }

    /// Whether `bytes` of row-view metadata exceed this kind's own ceiling.
    fn exceeds_ceiling(self, bytes: u64, relay_budget: u64) -> bool {
        match self.ceiling(relay_budget) {
            Some(ceiling) => bytes > ceiling,
            None => false,
        }
    }
}

impl SealedSnapshotHeader {
    fn metadata_layout(
        &self,
        rows: RestoredRows,
        relay_budget: u64,
    ) -> Result<MaterializedRecordLayout, Report<MaterializedSnapshotError>> {
        MaterializedRecordLayout::of(self.records, self.groups, rows, relay_budget)
    }
}

/// The scalar identity of the records one Arrow section carries, in that section's row order.
#[derive(Debug, Clone, PartialEq, Archive, RkyvSerialize, RkyvDeserialize)]
struct SealedRecordIdentities {
    identities: Vec<SealedRecordIdentity>,
}

/// One record's typed branch identity and the watermarks it was materialized with. An
/// absent branch is the unparametrized record, never every branch.
#[derive(Debug, Clone, PartialEq, Archive, RkyvSerialize, RkyvDeserialize)]
struct SealedRecordIdentity {
    branch: nervix_models::RemoteBranchKey,
    watermarks: RemoteRuntimeRecordMetadata,
}

/// One relay's materialized records exactly as they stood at one revision.
///
/// Capturing shares the carrier columns rather than copying them, so the barrier that produces a
/// generation holds only long enough to clone row views and read the revision, fence and branch
/// generation together. Everything after that reads an immutable value.
#[derive(Debug, Clone)]
pub(crate) struct MaterializedGeneration {
    revision: u64,
    fence: u64,
    branch_generation: u64,
    schema: StdArc<ArrowSchema>,
    records: Arc<Vec<MaterializedGenerationRecord>>,
    _private: Option<Arc<nervix_execution::HeldBytes>>,
    _observe: Option<Arc<super::state_memory::ObserveStateMemory>>,
}

/// One captured record: its branch identity and the shared row view holding its columns.
#[derive(Debug, Clone)]
pub(crate) struct MaterializedGenerationRecord {
    pub(crate) branch: Option<BranchKey>,
    pub(crate) row: RuntimeRow,
    pub(super) _identity: Option<Arc<nervix_execution::HeldBytes>>,
}

impl MaterializedGenerationRecord {
    /// One resident record's row view, branch identity and membership slot.
    pub(super) fn private_state_bytes(&self) -> u64 {
        super::materialized_state::materialized_identity_bytes(&self.branch)
            + super::state_memory::slots::<RuntimeRow>(1)
    }
}

/// One sealed snapshot's bytes together with what a receiver checks them against.
#[derive(Debug, Clone)]
pub(in crate::runtime) struct SealedMaterializedSnapshot {
    pub(in crate::runtime) descriptor: SealedSnapshotDescriptor,
    pub(in crate::runtime) artifact: Arc<StagedArtifact>,
}

/// What a sealed snapshot supplies about itself before a byte of it is transferred.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub(in crate::runtime) struct SealedSnapshotDescriptor {
    pub(in crate::runtime) length: u64,
    pub(in crate::runtime) digest: [u8; 32],
    pub(in crate::runtime) lineage: nervix_models::CheckpointLineage,
    pub(in crate::runtime) revision: u64,
    pub(in crate::runtime) fence: u64,
    pub(in crate::runtime) branch_generation: u64,
}

/// What a sealed container states about itself, read without decoding a single column.
///
/// Structural validation stops here: it proves the magic, the header and every section frame are
/// consistent and within their limits. Turning sections into rows is a separate step that needs
/// the schema and the bulk budget.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SealedSnapshotSummary {
    pub(crate) revision: u64,
    pub(crate) fence: u64,
    pub(crate) branch_generation: u64,
    pub(crate) records: u64,
    pub(crate) groups: u32,
}

/// The container an empty generation seals into: one header and no sections.
///
/// It carries no columns, so it needs no schema. This is what a destination is handed when an
/// entity moves with no materialized records behind it.
pub(in crate::runtime) fn empty_sealed_container()
-> Result<Vec<u8>, Report<MaterializedSnapshotError>> {
    let header = rkyv::to_bytes::<rkyv::rancor::Error>(&SealedSnapshotHeader {
        revision: 0,
        fence: 0,
        branch_generation: 0,
        records: 0,
        groups: 0,
    })
    .map_err(MaterializedSnapshotError::encoding)?;
    let header_length = u32::try_from(header.len())
        .map_err(|_| MaterializedSnapshotError::encoding("the snapshot header is unaddressable"))?;
    let capacity = CONTAINER_FRAME_BYTES
        .checked_add(header.len())
        .assured("a bounded header plus its fixed frame fits an address");
    let mut container = Vec::with_capacity(capacity);
    container.extend_from_slice(&SEALED_SNAPSHOT_MAGIC);
    container.extend_from_slice(&header_length.to_le_bytes());
    container.extend_from_slice(&header);
    Ok(container)
}

/// Validate a sealed container's frame and read what it declares, without decoding its columns.
///
/// The header is bounded by its own limit and every section frame is checked against the bytes
/// that remain, so a truncated, overstated or foreign payload is refused here rather than by the
/// decoder that would otherwise allocate for it.
pub(in crate::runtime) fn inspect_sealed_container(
    payload: &[u8],
    header_limit: u64,
) -> Result<SealedSnapshotSummary, Report<MaterializedSnapshotError>> {
    let mut cursor = SliceCursor::new(payload);
    let header = cursor.take_header(header_limit)?;
    for _ in 0..header.groups {
        cursor.take_group()?;
    }
    cursor.finish()?;
    Ok(SealedSnapshotSummary {
        revision: header.revision,
        fence: header.fence,
        branch_generation: header.branch_generation,
        records: header.records,
        groups: header.groups,
    })
}

/// A forward-only position in a container held whole in memory, used by the frame validation that
/// reads nothing beyond the bounded header.
struct SliceCursor<'a> {
    payload: &'a [u8],
    offset: usize,
}

impl<'a> SliceCursor<'a> {
    fn new(payload: &'a [u8]) -> Self {
        Self { payload, offset: 0 }
    }

    /// Read the container's frame and its header, whose declared length `limit` bounds.
    fn take_header(
        &mut self,
        limit: u64,
    ) -> Result<SealedSnapshotHeader, Report<MaterializedSnapshotError>> {
        if self.take(SEALED_SNAPSHOT_MAGIC.len(), "magic")? != SEALED_SNAPSHOT_MAGIC {
            return Err(Report::new(MaterializedSnapshotError::NotASnapshot));
        }
        let length = u64::from(self.take_u32("header length")?);
        if length > limit {
            return Err(Report::new(MaterializedSnapshotError::HeaderTooLarge {
                size: length,
                limit,
            }));
        }
        let length = usize::try_from(length)
            .map_err(|_| Report::new(MaterializedSnapshotError::Truncated { section: "header" }))?;
        decode_aligned_rkyv::<SealedSnapshotHeader>(self.take(length, "header")?)
    }

    /// Move past the next group's two sections and return their lengths, which this imposes only
    /// the container's own bounds on: a reader that decodes a section supplies its limit.
    fn take_group(&mut self) -> Result<SealedGroupLayout, Report<MaterializedSnapshotError>> {
        let identities = self.section_range(SealedSectionKind::RecordIdentities, u64::MAX)?;
        let columns = self.section_range(SealedSectionKind::RecordColumns, u64::MAX)?;
        Ok(SealedGroupLayout {
            identities: identities.len().arch_into(),
            columns: columns.len().arch_into(),
        })
    }

    /// Refuse a container that carries more than the sections its header declares.
    fn finish(&self) -> Result<(), Report<MaterializedSnapshotError>> {
        if self.offset != self.payload.len() {
            return Err(Report::new(MaterializedSnapshotError::Truncated {
                section: "section body",
            }));
        }
        Ok(())
    }

    fn section_range(
        &mut self,
        expected: SealedSectionKind,
        limit: u64,
    ) -> Result<Range<usize>, Report<MaterializedSnapshotError>> {
        let kind = self.take(1, "section kind")?[0];
        if SealedSectionKind::from_repr(kind) != Some(expected) {
            return Err(Report::new(MaterializedSnapshotError::UnexpectedSection {
                kind,
                expected: expected.into(),
            }));
        }
        let length = u64::from(self.take_u32("section length")?);
        if length > limit {
            return Err(Report::new(MaterializedSnapshotError::SectionTooLarge {
                size: length,
                limit,
            }));
        }
        let length = usize::try_from(length).map_err(MaterializedSnapshotError::decoding)?;
        let start = self.offset;
        self.take(length, "section body")?;
        Ok(start..self.offset)
    }

    fn take(
        &mut self,
        length: usize,
        section: &'static str,
    ) -> Result<&'a [u8], Report<MaterializedSnapshotError>> {
        let truncated = || Report::new(MaterializedSnapshotError::Truncated { section });
        let end = self.offset.checked_add(length).ok_or_else(truncated)?;
        let slice = self.payload.get(self.offset..end).ok_or_else(truncated)?;
        self.offset = end;
        Ok(slice)
    }

    fn take_u32(
        &mut self,
        section: &'static str,
    ) -> Result<u32, Report<MaterializedSnapshotError>> {
        let bytes: [u8; LENGTH_PREFIX_BYTES] = self
            .take(LENGTH_PREFIX_BYTES, section)?
            .try_into()
            .map_err(|_| Report::new(MaterializedSnapshotError::Truncated { section }))?;
        Ok(u32::from_le_bytes(bytes))
    }
}

impl SealedMaterializedSnapshot {
    /// The handoff metadata boundary accepts an admitted resident entry. Large checkpoint
    /// transfer and persistence use the artifact directly, independently of this memory bound.
    pub(in crate::runtime) async fn into_persisted_entry(
        self,
        executor: &Executor,
    ) -> Result<super::PersistedRuntimeStateEntry, Report<MaterializedSnapshotError>> {
        let length = self.descriptor.length;
        let chunk_bytes = executor.limits().bulk_chunk_bytes.as_u64();
        // The payload and the one chunk it is read in at a time are one share of the bulk class,
        // which the read waits for while holding nothing, so no chunk waits while the payload
        // holds part of the class.
        let share = length
            .checked_add(chunk_bytes.min(length))
            .ok_or_else(|| Report::new(MaterializedSnapshotError::Admission))?;
        let bulk = executor
            .reserve_allowance(MemoryClass::Bulk, share)
            .await
            .change_context(MaterializedSnapshotError::Admission)?;
        let _payload_charge = bulk
            .reserve(MemoryClass::Bulk, length)
            .await
            .change_context(MaterializedSnapshotError::Admission)?;
        let mut reader = self
            .artifact
            .open_reader_with(&bulk)
            .await
            .change_context(MaterializedSnapshotError::Execution)?;
        let mut payload = Vec::with_capacity(
            usize::try_from(self.descriptor.length).map_err(MaterializedSnapshotError::encoding)?,
        );
        while let Some(chunk) = reader
            .next_chunk(chunk_bytes)
            .await
            .change_context(MaterializedSnapshotError::Execution)?
        {
            payload.extend_from_slice(&chunk);
        }
        Ok(super::PersistedRuntimeStateEntry {
            lineage: self.descriptor.lineage,
            lsm: self.descriptor.revision,
            payload,
        })
    }
}

impl MaterializedGeneration {
    pub(in crate::runtime) fn new(
        revision: u64,
        fence: u64,
        branch_generation: u64,
        schema: StdArc<ArrowSchema>,
        records: Vec<MaterializedGenerationRecord>,
    ) -> Self {
        Self {
            revision,
            fence,
            branch_generation,
            schema,
            records: Arc::new(records),
            _private: None,
            _observe: None,
        }
    }

    pub(super) fn account(
        mut self,
        line: Option<&nervix_execution::HeldLine>,
        observations: Option<&super::state_memory::StateMemoryObservations>,
    ) -> Self {
        self._private = line.map(|line| {
            Arc::new(
                line.hold(super::state_memory::slots::<MaterializedGenerationRecord>(
                    self.records.capacity(),
                )),
            )
        });
        if let Some(observations) = observations {
            let records = self.records.clone();
            self._observe = Some(Arc::new(observations.observe(None, move |memory| {
                let mut batches = ahash::HashSet::default();
                for record in records.iter() {
                    let batch = record.row.batch();
                    if batches.insert(Arc::as_ptr(batch)) {
                        memory.include_input(batch);
                    }
                }
            })));
        }
        self
    }

    pub(crate) fn revision(&self) -> u64 {
        self.revision
    }

    pub(crate) fn fence(&self) -> u64 {
        self.fence
    }

    pub(crate) fn records(&self) -> &[MaterializedGenerationRecord] {
        &self.records
    }

    /// Seal this generation into one container: a header, then a bounded identity record and a
    /// bounded Arrow section for each group of records.
    ///
    /// The encoding runs behind the data-path semaphore and holds no mutation lock, so updates and
    /// deletions continue against the live state while this immutable generation is written out.
    pub(in crate::runtime) async fn seal(
        &self,
        executor: &Executor,
        staging: &SnapshotStaging,
    ) -> Result<SealedMaterializedSnapshot, Report<MaterializedSnapshotError>> {
        let mut container =
            SealedContainerPieces::new(staging, self.revision, self.fence, self.branch_generation);
        container.append_generation(executor, self).await?;
        let artifact = container
            .finish(executor)
            .await?
            .concatenate(executor)
            .await
            .change_context(MaterializedSnapshotError::Execution)?;
        let artifact = Arc::new(artifact);
        Ok(SealedMaterializedSnapshot {
            descriptor: SealedSnapshotDescriptor {
                length: artifact.length(),
                digest: artifact.digest(),
                lineage: nervix_models::CheckpointLineage::new(0),
                revision: self.revision,
                fence: self.fence,
                branch_generation: self.branch_generation,
            },
            artifact,
        })
    }

    /// The bounded resident container a window checkpoint nests inside its own admitted payload,
    /// or an inspection page carries, with the layout it was written in. Materialized relay
    /// persistence and transfer call `seal`, which retains a file instead.
    pub(in crate::runtime) async fn encode_resident_container(
        &self,
        executor: &Executor,
    ) -> Result<ResidentContainer, Report<MaterializedSnapshotError>> {
        self.encode_resident_container_with(executor, &mut EncodingCharges::Pools)
            .await
    }

    /// Encodes these records' resident container as [`Self::encode_resident_container`] does,
    /// every step drawing on `memory`, which the page another node reads set aside for its
    /// container as it selected these records: what [`ResidentEncodingPlan`] names for them. A
    /// section that came out larger than the plan's bound for it tops its container up from the
    /// bulk pool at once, or the encoding is refused. A step that cannot yield and is larger than an
    /// inline job waits for a permit of `semaphore`, the semaphore of the work the page serves.
    pub(in crate::runtime) async fn encode_resident_container_within(
        &self,
        executor: &Executor,
        semaphore: CpuSemaphore,
        memory: Reservation,
    ) -> Result<ResidentContainer, Report<MaterializedSnapshotError>> {
        let mut charges = EncodingCharges::SetAside {
            memory: Some(memory),
            semaphore,
        };
        self.encode_resident_container_with(executor, &mut charges)
            .await
    }

    async fn encode_resident_container_with(
        &self,
        executor: &Executor,
        charges: &mut EncodingCharges,
    ) -> Result<ResidentContainer, Report<MaterializedSnapshotError>> {
        let framing = empty_section_length(&self.schema)?;
        let groups = self.groups(executor, framing)?;
        let mut sections = Vec::new();
        let mut group_layouts = Vec::with_capacity(groups.len());
        for group in &groups {
            nervix_primitives::task::consume_budget().await;
            let identities = self.seal_identities_with(executor, group, charges).await?;
            let columns = self
                .seal_columns_with(executor, group, framing, charges)
                .await?;
            group_layouts.push(SealedGroupLayout {
                identities: identities.bytes.len().arch_into(),
                columns: columns.bytes.len().arch_into(),
            });
            sections.push(identities);
            sections.push(columns);
        }
        let groups = u32::try_from(groups.len())
            .map_err(|_| MaterializedSnapshotError::encoding("too many snapshot groups"))?;
        let records: u64 = self.records.len().arch_into();
        let bytes = encode_resident_container(
            executor,
            SealedSnapshotHeader {
                revision: self.revision,
                fence: self.fence,
                branch_generation: self.branch_generation,
                records,
                groups,
            },
            sections,
            charges,
        )
        .await?;
        Ok(ResidentContainer {
            bytes,
            layout: SealedContainerLayout {
                records,
                groups: group_layouts,
            },
        })
    }

    /// Split the records into groups that each fit one Arrow section and one identity record,
    /// for a schema whose empty column section takes `framing` bytes.
    ///
    /// Grouping is by the bound of the sections each group seals into rather than by a row-count
    /// guess, so one enormous record occupies a group of its own instead of pushing a section past
    /// its limit.
    fn groups(
        &self,
        executor: &Executor,
        framing: u64,
    ) -> Result<Vec<Range<usize>>, Report<MaterializedSnapshotError>> {
        self.groups_within(
            framing,
            executor.limits().snapshot_record_bytes.as_u64(),
            executor.limits().snapshot_section_bytes.as_u64(),
        )
    }

    pub(crate) fn branch_generation(&self) -> u64 {
        self.branch_generation
    }

    pub(crate) async fn encode_columns(
        &self,
        executor: &Executor,
        group: &Range<usize>,
    ) -> Result<ChargedBytes, Report<MaterializedSnapshotError>> {
        Ok(self.seal_columns(executor, group).await?.bytes)
    }

    /// Bound both scalar identities and columns independently before either conversion allocates:
    /// every group's identity section within `identity_limit` and its column section within
    /// `section_limit`, by the bounds the seals charge.
    pub(crate) fn bounded_groups(
        &self,
        identity_limit: u64,
        section_limit: u64,
    ) -> Result<Vec<Range<usize>>, Report<MaterializedSnapshotError>> {
        let framing = empty_section_length(&self.schema)?;
        self.groups_within(framing, identity_limit, section_limit)
    }

    fn groups_within(
        &self,
        framing: u64,
        identity_limit: u64,
        section_limit: u64,
    ) -> Result<Vec<Range<usize>>, Report<MaterializedSnapshotError>> {
        let mut groups = Vec::new();
        let mut start = 0;
        let mut fill = GroupFill::new(&self.schema, framing, identity_limit, section_limit)?;
        for (index, record) in self.records.iter().enumerate() {
            if fill.add(record)? {
                groups.push(start..index);
                start = index;
            }
        }
        if start < self.records.len() {
            groups.push(start..self.records.len());
        }
        Ok(groups)
    }

    async fn seal_identities(
        &self,
        executor: &Executor,
        group: &Range<usize>,
    ) -> Result<SealedSection, Report<MaterializedSnapshotError>> {
        self.seal_identities_with(executor, group, &mut EncodingCharges::Pools)
            .await
    }

    async fn seal_identities_with(
        &self,
        executor: &Executor,
        group: &Range<usize>,
        charges: &mut EncodingCharges,
    ) -> Result<SealedSection, Report<MaterializedSnapshotError>> {
        let limit = executor.limits().snapshot_record_bytes.as_u64();
        let mut tally = IdentityTally::default();
        for record in &self.records[group.clone()] {
            tally.add(&record.branch)?;
        }
        let seal = tally.seal()?;
        if seal.section > limit {
            return Err(Report::new(MaterializedSnapshotError::RecordTooLarge {
                size: seal.section,
                limit,
            }));
        }
        // The remote identities, the serializer's arena and the section overlap in one job. Admit
        // all three before converting a branch key or allocating any of them.
        let job = seal
            .working
            .checked_add(seal.section)
            .ok_or_else(|| Report::new(MaterializedSnapshotError::Admission))?;
        let job = charges.take(executor, job).await?;
        let records = Arc::clone(&self.records);
        let group = group.clone();
        let (bytes, working) = executor
            .run(
                CpuForm::Behind(charges.semaphore()),
                job,
                move |charge, cancellation| {
                    // The section takes its bound of the job, and the rest covers the identities and
                    // the arena while they exist.
                    let (output, working) = charge
                        .split(seal.section)
                        .change_context(MaterializedSnapshotError::Admission)?;
                    let mut identities = Vec::with_capacity(group.len());
                    for record in &records[group] {
                        cancellation
                            .check()
                            .change_context(MaterializedSnapshotError::Execution)?;
                        identities.push(SealedRecordIdentity {
                            branch: BranchKey::to_remote_key(&record.branch),
                            watermarks: record.row.metadata().to_remote(),
                        });
                    }
                    let section = archive_identities(
                        SealedRecordIdentities { identities },
                        seal.arena,
                        BudgetedBuffer::with_limit(output, limit),
                    )?;
                    let written: u64 = section.len().arch_into();
                    debug_assert!(
                        written <= seal.section,
                        "an identity section of {written} bytes outgrew the {} bytes it was \
                         charged",
                        seal.section
                    );
                    Ok::<_, Report<MaterializedSnapshotError>>((
                        ChargedBytes::from_buffer(section),
                        working,
                    ))
                },
            )
            .await
            .change_context(MaterializedSnapshotError::Execution)??;
        charges.give_back(working)?;
        Ok(SealedSection {
            kind: SealedSectionKind::RecordIdentities,
            bytes,
        })
    }

    async fn seal_columns(
        &self,
        executor: &Executor,
        group: &Range<usize>,
    ) -> Result<SealedSection, Report<MaterializedSnapshotError>> {
        let framing = empty_section_length(&self.schema)?;
        self.seal_columns_with(executor, group, framing, &mut EncodingCharges::Pools)
            .await
    }

    /// Seals the columns of `group`'s records, of a schema whose empty column section takes
    /// `framing` bytes.
    async fn seal_columns_with(
        &self,
        executor: &Executor,
        group: &Range<usize>,
        framing: u64,
        charges: &mut EncodingCharges,
    ) -> Result<SealedSection, Report<MaterializedSnapshotError>> {
        let mut layout =
            RowsLayout::new(&self.schema).change_context(MaterializedSnapshotError::Admission)?;
        for record in &self.records[group.clone()] {
            layout
                .add(&record.row)
                .change_context(MaterializedSnapshotError::Admission)?;
        }
        let charge = column_encoding(&layout, framing)?;
        let limit = executor.limits().snapshot_section_bytes.as_u64();
        if charge.encoded > limit {
            return Err(Report::new(MaterializedSnapshotError::SectionTooLarge {
                size: charge.encoded,
                limit,
            }));
        }
        let schema = StdArc::clone(&self.schema);
        let records = Arc::clone(&self.records);
        let group = group.clone();
        let bytes = charges
            .encode_columns(executor, charge, move || {
                RuntimeRecordBatch::from_rows_in_layout(
                    StdArc::clone(&schema),
                    records[group.clone()].iter().map(|record| &record.row),
                    &layout,
                )
            })
            .await?;
        Ok(SealedSection {
            kind: SealedSectionKind::RecordColumns,
            bytes,
        })
    }
}

/// Archives `identities` into `section`, giving rkyv's serializer an arena of `arena` bytes, which
/// its one block holds when the identities' resolvers fit it, as the seal's charge counts.
fn archive_identities(
    identities: SealedRecordIdentities,
    arena: usize,
    section: BudgetedBuffer,
) -> Result<BudgetedBuffer, Report<MaterializedSnapshotError>> {
    let mut arena = rkyv::ser::allocator::Arena::with_capacity(arena);
    let capacity = arena.capacity();
    let writer = rkyv::api::high::to_bytes_in_with_alloc::<_, _, rkyv::rancor::Error>(
        &identities,
        rkyv::ser::writer::IoWriter::new(section),
        arena.acquire(),
    )
    .map_err(MaterializedSnapshotError::encoding)?;
    debug_assert_eq!(
        arena.capacity(),
        capacity,
        "archiving the identities outgrew the arena block their seal was charged"
    );
    Ok(writer.into_inner())
}

/// One sealed container staged group by group on quota-owned disk.
///
/// Each group's identity record and Arrow section are staged as soon as they are encoded, so their
/// bulk charge ends there and the container never exists whole in memory. `finish` places the
/// header, which counts every record and group, ahead of the groups.
pub(in crate::runtime) struct SealedContainerPieces {
    revision: u64,
    fence: u64,
    branch_generation: u64,
    records: u64,
    groups: u32,
    sections: StagedPieces,
}

/// What a container under assembly held at one moment: its counted records and groups, and where
/// its staged sections ended.
#[derive(Debug, Clone, Copy)]
struct SealedContainerMark {
    records: u64,
    groups: u32,
    sections: StagedPiecesMark,
}

impl SealedContainerPieces {
    pub(in crate::runtime) fn new(
        staging: &SnapshotStaging,
        revision: u64,
        fence: u64,
        branch_generation: u64,
    ) -> Self {
        Self {
            revision,
            fence,
            branch_generation,
            records: 0,
            groups: 0,
            sections: StagedPieces::new(staging.clone()),
        }
    }

    /// Seal every bounded group of `generation` behind the groups already staged.
    pub(in crate::runtime) async fn append_generation(
        &mut self,
        executor: &Executor,
        generation: &MaterializedGeneration,
    ) -> Result<(), Report<MaterializedSnapshotError>> {
        let framing = empty_section_length(&generation.schema)?;
        for group in generation.groups(executor, framing)? {
            nervix_primitives::task::consume_budget().await;
            let identities = generation.seal_identities(executor, &group).await?;
            self.stage_section(executor, identities).await?;
            let columns = generation
                .seal_columns_with(executor, &group, framing, &mut EncodingCharges::Pools)
                .await?;
            self.stage_section(executor, columns).await?;
            self.count_group(group.len())?;
        }
        Ok(())
    }

    /// Append the records of `generation`, whose Arrow columns `columns` already holds as one
    /// section of the generation's schema, such as a group read from an archive.
    ///
    /// The records stay one group, with `columns` as its section, when their identities fit one
    /// identity record and `columns` fits one section. Otherwise they are sealed in bounded groups
    /// of their own, whose columns are projected again.
    ///
    /// An append that fails stages nothing: the container is as it was before, so a caller the
    /// node refused only for room can release what it holds and append the same records again.
    pub(in crate::runtime) async fn append_encoded(
        &mut self,
        executor: &Executor,
        generation: &MaterializedGeneration,
        columns: ChargedBytes,
    ) -> Result<(), Report<MaterializedSnapshotError>> {
        let mark = SealedContainerMark {
            records: self.records,
            groups: self.groups,
            sections: self.sections.mark(),
        };
        let appended = self
            .append_encoded_groups(executor, generation, columns)
            .await;
        if appended.is_err() {
            self.records = mark.records;
            self.groups = mark.groups;
            self.sections.rewind(mark.sections);
        }
        appended
    }

    /// The groups [`Self::append_encoded`] stages, without its return to the state before a
    /// failure.
    async fn append_encoded_groups(
        &mut self,
        executor: &Executor,
        generation: &MaterializedGeneration,
        columns: ChargedBytes,
    ) -> Result<(), Report<MaterializedSnapshotError>> {
        let records = generation.records.len();
        if records == 0 {
            return Ok(());
        }
        let identity_limit = executor.limits().snapshot_record_bytes.as_u64();
        let section_limit = executor.limits().snapshot_section_bytes.as_u64();
        // A count that does not fit a u64 is past every limit there is.
        let mut identities = Some(IdentityTally::default());
        for record in generation.records.iter() {
            if let Some(tally) = &mut identities
                && tally.add(&record.branch).is_err()
            {
                identities = None;
            }
        }
        let columns_bytes: u64 = columns.len().arch_into();
        let identity_bytes = match identities {
            Some(tally) => tally.section().ok(),
            None => None,
        };
        let fits = match identity_bytes {
            Some(bytes) => bytes <= identity_limit && columns_bytes <= section_limit,
            None => false,
        };
        if !fits {
            return self.append_generation(executor, generation).await;
        }
        let identities = generation.seal_identities(executor, &(0..records)).await?;
        self.stage_section(executor, identities).await?;
        self.stage_section(
            executor,
            SealedSection {
                kind: SealedSectionKind::RecordColumns,
                bytes: columns,
            },
        )
        .await?;
        self.count_group(records)
    }

    /// Stage one section and the frame that names its kind and length.
    async fn stage_section(
        &mut self,
        executor: &Executor,
        section: SealedSection,
    ) -> Result<(), Report<MaterializedSnapshotError>> {
        let frame = section_frame(section.kind, section.bytes.len())?;
        // A frame is five bytes, staged at once. It takes no charge of its own: a wait for one
        // would hold its section's charge while it waited.
        let frame = ChargedBytes::from_owned(frame, executor.charge_nothing(MemoryClass::Bulk));
        self.sections
            .stage(frame)
            .await
            .change_context(MaterializedSnapshotError::Execution)?;
        self.sections
            .stage(section.bytes)
            .await
            .change_context(MaterializedSnapshotError::Execution)
    }

    fn count_group(&mut self, records: usize) -> Result<(), Report<MaterializedSnapshotError>> {
        let records: u64 = records.arch_into();
        self.records = self.records.checked_add(records).ok_or_else(|| {
            MaterializedSnapshotError::encoding("the snapshot record count is unaddressable")
        })?;
        self.groups = self
            .groups
            .checked_add(1)
            .ok_or_else(|| MaterializedSnapshotError::encoding("too many snapshot groups"))?;
        Ok(())
    }

    /// The header, followed by every staged group, in container order.
    pub(in crate::runtime) async fn finish(
        self,
        executor: &Executor,
    ) -> Result<StagedPieces, Report<MaterializedSnapshotError>> {
        let header = materialized_container_header(
            self.revision,
            self.fence,
            self.branch_generation,
            self.records,
            self.groups,
        )?;
        let header = executor
            .charge_owned(MemoryClass::Bulk, header)
            .await
            .change_context(MaterializedSnapshotError::Admission)?;
        let mut pieces = self.sections;
        pieces
            .stage_first(header)
            .await
            .change_context(MaterializedSnapshotError::Execution)?;
        Ok(pieces)
    }
}

/// Native framing for a generation assembled from bounded external column sections.
pub(crate) fn materialized_container_header(
    revision: u64,
    fence: u64,
    branch_generation: u64,
    records: u64,
    groups: u32,
) -> Result<Vec<u8>, Report<MaterializedSnapshotError>> {
    let header = rkyv::to_bytes::<rkyv::rancor::Error>(&SealedSnapshotHeader {
        revision,
        fence,
        branch_generation,
        records,
        groups,
    })
    .map_err(MaterializedSnapshotError::encoding)?;
    let length = u32::try_from(header.len()).map_err(MaterializedSnapshotError::encoding)?;
    let mut bytes = SEALED_SNAPSHOT_MAGIC.to_vec();
    bytes.extend_from_slice(&length.to_le_bytes());
    bytes.extend_from_slice(&header);
    Ok(bytes)
}

/// Convert bounded typed identities into their native record frame, without any payload rows.
pub(crate) fn materialized_identity_section(
    identities: Vec<(nervix_models::RemoteBranchKey, RemoteRuntimeRecordMetadata)>,
) -> Result<Vec<u8>, Report<MaterializedSnapshotError>> {
    let identities = identities
        .into_iter()
        .map(|(branch, watermarks)| SealedRecordIdentity { branch, watermarks })
        .collect();
    let encoded = rkyv::to_bytes::<rkyv::rancor::Error>(&SealedRecordIdentities { identities })
        .map_err(MaterializedSnapshotError::encoding)?;
    let mut bytes = section_frame(SealedSectionKind::RecordIdentities, encoded.len())?;
    bytes.extend_from_slice(&encoded);
    Ok(bytes)
}

pub(crate) fn materialized_columns_frame(
    length: usize,
) -> Result<Vec<u8>, Report<MaterializedSnapshotError>> {
    section_frame(SealedSectionKind::RecordColumns, length)
}

fn section_frame(
    kind: SealedSectionKind,
    length: usize,
) -> Result<Vec<u8>, Report<MaterializedSnapshotError>> {
    let length = u32::try_from(length).map_err(MaterializedSnapshotError::encoding)?;
    let mut bytes = vec![kind.into()];
    bytes.extend_from_slice(&length.to_le_bytes());
    Ok(bytes)
}

/// One encoded section waiting to be written into a container.
struct SealedSection {
    kind: SealedSectionKind,
    bytes: ChargedBytes,
}

/// One record restored from a sealed snapshot, ready to be installed under the ownership barrier.
#[derive(Debug, Clone)]
pub(in crate::runtime) struct RestoredMaterializedRecord {
    pub(crate) branch: Option<BranchKey>,
    pub(crate) row: RuntimeRow,
}

/// Everything a sealed snapshot restores into: the records, and the revision, fence and branch
/// generation they belong to.
#[derive(Debug, Clone)]
pub(in crate::runtime) struct RestoredMaterializedSnapshot {
    pub(in crate::runtime) lineage: nervix_models::CheckpointLineage,
    pub(in crate::runtime) revision: u64,
    pub(in crate::runtime) fence: u64,
    pub(in crate::runtime) branch_generation: u64,
    pub(in crate::runtime) records: Vec<RestoredMaterializedRecord>,
    _metadata_charge: Arc<nervix_execution::Reservation>,
    _columns_charge: Arc<Vec<nervix_execution::Reservation>>,
}

impl RestoredMaterializedSnapshot {
    /// Admit optional retention without occupying the live relay pool between reads. A full
    /// cache leaves the snapshot's current admission intact for this one uncached read.
    pub(in crate::runtime) fn try_retain_for_reads(
        &mut self,
        executor: &Executor,
    ) -> Result<bool, Report<MaterializedSnapshotError>> {
        let metadata_bytes = self._metadata_charge.bytes();
        let bytes = self
            ._columns_charge
            .iter()
            .fold(metadata_bytes, |total, charge| {
                total.checked_add(charge.bytes()).assured(
                    "a snapshot's reservations together fit the state-read pool that admitted them",
                )
            });
        let charge = match executor.try_reserve(MemoryClass::StateReadCache, bytes) {
            Ok(charge) => charge,
            Err(error)
                if matches!(
                    error.current_context(),
                    AdmissionError::BudgetExhausted { .. }
                ) =>
            {
                return Ok(false);
            }
            Err(error) => return Err(error.change_context(MaterializedSnapshotError::Admission)),
        };
        let (metadata, columns) = charge
            .split(metadata_bytes)
            .change_context(MaterializedSnapshotError::Admission)?;
        // Reserve the complete replacement first: no allocation ever outlives its byte charge.
        self._metadata_charge = Arc::new(metadata);
        self._columns_charge = Arc::new(vec![columns]);
        Ok(true)
    }

    #[cfg(test)]
    pub(in crate::runtime) fn from_captured_generation(
        executor: &Executor,
        generation: MaterializedGeneration,
    ) -> Self {
        use meticulous::ResultExt as _;
        let bytes = generation
            .records
            .len()
            .checked_mul(std::mem::size_of::<RestoredMaterializedRecord>())
            .assured("a bounded test generation fits");
        let charge = executor
            .try_reserve(
                MemoryClass::StateRead,
                u64::try_from(bytes)
                    .verified("a bounded test generation fits")
                    .max(1),
            )
            .assured("a bounded test generation is admitted");
        Self {
            lineage: nervix_models::CheckpointLineage::new(0),
            revision: generation.revision,
            fence: generation.fence,
            branch_generation: generation.branch_generation,
            records: generation
                .records
                .iter()
                .map(|record| RestoredMaterializedRecord {
                    branch: record.branch.clone(),
                    row: record.row.clone(),
                })
                .collect(),
            _metadata_charge: Arc::new(charge),
            _columns_charge: Arc::new(Vec::new()),
        }
    }

    /// Apply the relay's one-record-per-branch contract after decoding the shared
    /// columnar container. A window's retained-row container permits repeated keys instead.
    pub(in crate::runtime) async fn open_relay(
        executor: &Executor,
        schema: &StdArc<ArrowSchema>,
        source: RelayContainerSource<'_>,
    ) -> Result<Self, Report<MaterializedSnapshotError>> {
        let snapshot = match source {
            // A relay's sealed state is opened for a transfer, a replication stream or a stored
            // read, none of which answers a caller that waits on it, so a full memory class holds
            // it back.
            RelayContainerSource::Sealed(source) => {
                Self::open_sealed_relay(executor, schema, source).await?
            }
            RelayContainerSource::Received {
                sealed,
                layout,
                memory,
                semaphore,
            } => {
                Self::open_received_relay(executor, semaphore, schema, sealed, layout, memory)
                    .await?
            }
        };
        // The check runs on this task in cooperative units of records, yielding between them.
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "materialized or emitter state groups its data by branch; move it to the branch in https://app.clickup.com/t/86bd1z3bd"
            )
        )]
        let mut branches = ahash::HashSet::with_capacity_and_hasher(
            snapshot.records.len(),
            ahash::RandomState::default(),
        );
        for unit in snapshot
            .records
            .chunks(nervix_execution::COOPERATIVE_UNIT_ITEMS)
        {
            for record in unit {
                if record.branch.is_none() && snapshot.records.len() != 1 {
                    return Err(MaterializedSnapshotError::decoding(
                        "an unparametrized materialized relay contains one record",
                    ));
                }
                if !branches.insert(record.branch.clone()) {
                    return Err(MaterializedSnapshotError::decoding(
                        "duplicate materialized branch identity",
                    ));
                }
            }
            nervix_execution::yield_unit().await;
        }
        drop(branches);
        Ok(snapshot)
    }

    /// Opens a relay container a reader received into memory it admitted before receiving it.
    /// `memory` holds what [`SealedContainerLayout::relay_opening`] names for `layout` and the
    /// container's length: its decoders' scratch and the share the opened rows keep. Every step
    /// draws on it, so none of them waits for memory. A container whose sections differ from the
    /// declared layout is refused before any of it is decoded, and an opening that needs more than
    /// `memory` holds is refused as an admission failure rather than opened again. What the opened
    /// rows do not keep goes back once the container is open.
    async fn open_received_relay(
        executor: &Executor,
        semaphore: CpuSemaphore,
        schema: &StdArc<ArrowSchema>,
        sealed: ChargedBytes,
        layout: &SealedContainerLayout,
        memory: Reservation,
    ) -> Result<Self, Report<MaterializedSnapshotError>> {
        let opening = layout.relay_opening(executor, schema)?;
        let (scratch, share) = memory
            .split(opening.scratch)
            .change_context(MaterializedSnapshotError::Admission)?;
        let container = AdmittedContainer {
            sealed,
            scratch,
            share,
            sections: opening.sections,
        };
        Self::open_admitted_relay(executor, semaphore, schema, container).await
    }

    /// Opens a relay container whose whole opening its owner admitted, drawing every step from that
    /// memory. An opening that needs more is refused as an admission failure rather than opened
    /// again.
    async fn open_admitted_relay(
        executor: &Executor,
        semaphore: CpuSemaphore,
        schema: &StdArc<ArrowSchema>,
        container: AdmittedContainer,
    ) -> Result<Self, Report<MaterializedSnapshotError>> {
        let AdmittedContainer {
            sealed,
            scratch,
            share,
            sections,
        } = container;
        let mut cursor = SealedSource::memory_with_working(sealed, scratch);
        Self::open_provided(
            executor,
            semaphore,
            schema,
            &mut cursor,
            RestoredRows::Relay,
            ProvidedShare { share, sections },
        )
        .await
    }

    /// Opens one of the two containers of a window's or a reorderer's checkpoint, held in memory by
    /// its owner, within `share`, the state-read memory its owner admitted for what `opening` says
    /// its rows keep.
    ///
    /// Each section's bytes and its decoder's scratch are one bulk charge, which the opening takes
    /// while it holds nothing else of the bulk class. So it never waits for state-read memory, and
    /// for bulk memory only while it holds none.
    pub(in crate::runtime) async fn open_window(
        executor: &Executor,
        schema: &StdArc<ArrowSchema>,
        container: &[u8],
        opening: ContainerOpening,
        share: Reservation,
    ) -> Result<Self, Report<MaterializedSnapshotError>> {
        let mut cursor = SealedSource::borrowed(executor, container);
        Self::open_provided(
            executor,
            CpuSemaphore::DataPath,
            schema,
            &mut cursor,
            RestoredRows::Window,
            ProvidedShare {
                share,
                sections: opening.sections,
            },
        )
        .await
    }

    /// Opens a container within the share its caller admitted for its whole opening, drawing every
    /// charge its rows keep from that share. An opening that needs more is refused as an admission
    /// failure rather than opened again.
    async fn open_provided(
        executor: &Executor,
        semaphore: CpuSemaphore,
        schema: &StdArc<ArrowSchema>,
        cursor: &mut SealedSource<'_>,
        rows: RestoredRows,
        provided: ProvidedShare,
    ) -> Result<Self, Report<MaterializedSnapshotError>> {
        let attempt = Self::open_within(
            executor,
            semaphore,
            schema,
            cursor,
            rows,
            ShareSource::Provided(provided),
        )
        .await?;
        let OpenAttempt::Opened(snapshot) = attempt else {
            // The memory admitted for the container does not hold its opening: less than its layout
            // names, or a header that declares more records than that layout does.
            return Err(Report::new(MaterializedSnapshotError::Admission));
        };
        Ok(snapshot)
    }

    /// Open a relay's sealed snapshot against the schema installed here.
    ///
    /// Every length the container declares is checked against the limit for the section it names
    /// and against the bytes that actually remain, so a truncated or overstated snapshot is
    /// refused before it allocates anything.
    ///
    /// The decoded columns and their row metadata stay charged to the state-read class until
    /// installation consumes the snapshot. An attempt takes one share of that class while it holds
    /// nothing of it, and draws each of those charges from the share without waiting. An attempt
    /// the share cannot cover gives everything back and opens the container again within the share
    /// it needed. Each section's bytes and its decoder's scratch are one bulk charge, which the
    /// open takes while it holds nothing else of the bulk class. So the open waits for room only
    /// while it holds nothing of the class it waits for, and it fails only for a share larger than
    /// the whole class.
    async fn open_sealed_relay(
        executor: &Executor,
        schema: &StdArc<ArrowSchema>,
        source: SealedSource<'_>,
    ) -> Result<Self, Report<MaterializedSnapshotError>> {
        let mut cursor = source;
        let mut share = None;
        loop {
            nervix_primitives::task::consume_budget().await;
            match Self::open_within(
                executor,
                CpuSemaphore::DataPath,
                schema,
                &mut cursor,
                RestoredRows::Relay,
                ShareSource::Reserve(share),
            )
            .await?
            {
                OpenAttempt::Opened(snapshot) => return Ok(snapshot),
                OpenAttempt::Short {
                    share: held,
                    needed,
                } => {
                    // A share short of the whole class still fits a larger one. A share as large
                    // as the class needs more than the class can ever hold, which the next
                    // reservation reports.
                    let capacity = executor.memory(MemoryClass::StateRead).capacity_bytes;
                    let next = if held < capacity {
                        needed.min(capacity)
                    } else {
                        needed
                    };
                    share = Some(next);
                    cursor.rewind().await?;
                }
            }
        }
    }

    /// One attempt to open the container within the share `share` names: a state-read share the
    /// attempt waits for, of the size an earlier attempt found it needed or of what the container's
    /// size suggests, or a share its caller already holds. A decoding larger than an inline job
    /// waits for a permit of `semaphore`, the semaphore of the work the opening serves.
    async fn open_within(
        executor: &Executor,
        semaphore: CpuSemaphore,
        schema: &StdArc<ArrowSchema>,
        cursor: &mut SealedSource<'_>,
        rows: RestoredRows,
        share: ShareSource,
    ) -> Result<OpenAttempt, Report<MaterializedSnapshotError>> {
        let too_large = || Report::new(MaterializedSnapshotError::MetadataTooLarge);
        let header = cursor.take_header(executor, semaphore).await?;
        let identity_limit = executor.limits().snapshot_record_bytes.as_u64();
        let section_limit = executor.limits().snapshot_section_bytes.as_u64();
        let relay_capacity = executor.memory(MemoryClass::Relay).capacity_bytes;
        let layout = header.metadata_layout(rows, relay_capacity)?;
        let metadata_bytes = layout.metadata_bytes.max(1);
        let mut retained = share
            .retained(executor, cursor, &header, metadata_bytes, schema)
            .await?;
        // Admit the row views and uniqueness table before either grows. The columns become
        // materialized runtime state; these arrays are transient until installation consumes them.
        let Some(mut metadata_charge) = retained.draw(metadata_bytes)? else {
            return retained.short(metadata_bytes, cursor.remaining(), header.groups, schema);
        };
        let mut records = Vec::with_capacity(layout.records);
        let mut column_charges = Vec::with_capacity(layout.groups);
        for _ in 0..header.groups {
            nervix_primitives::task::consume_budget().await;
            let (identities, scratch) = cursor
                .take_section_with_scratch(
                    executor,
                    SealedSectionKind::RecordIdentities,
                    identity_limit,
                    identity_open_scratch,
                )
                .await?;
            let identity_length = u64::try_from(identities.len()).map_err(|_| too_large())?;
            let (identities, scratch) = decode_rkyv_within::<SealedRecordIdentities>(
                executor, semaphore, identities, scratch,
            )
            .await?;
            // What the group's branch keys keep, counted from the keys it decoded, within the bound
            // a reader admits for the section before it holds it.
            let kept = identity_kept_bytes(&identities)?;
            debug_assert!(
                kept <= identity_kept_bound(identity_length)?,
                "the branch keys of a {identity_length}-byte identity section keep {kept} bytes, \
                 past the bound its reader admits"
            );
            let identity_bytes = metadata_charge
                .bytes()
                .checked_add(kept)
                .ok_or_else(too_large)?;
            if rows.exceeds_ceiling(identity_bytes, relay_capacity) {
                return Err(too_large());
            }
            let Some(growth) = retained.draw(kept)? else {
                // The decoder's scratch goes back to the container before the next attempt
                // reads it again.
                cursor.give_back(scratch)?;
                return retained.short(kept, cursor.remaining(), header.groups, schema);
            };
            metadata_charge = metadata_charge
                .merge(growth)
                .change_context(MaterializedSnapshotError::Admission)?;
            // The remote identities become branch keys while the scratch they decoded into is
            // still held, and go with it.
            let keys = Self::convert_identities(identities, kept)?;
            cursor.give_back(scratch)?;
            let (columns, scratch) = cursor
                .take_section_with_scratch(
                    executor,
                    SealedSectionKind::RecordColumns,
                    section_limit,
                    |length| Ok(column_decoding(schema, length)?.scratch),
                )
                .await?;
            // Decoded carrier columns remain retained until installation consumes this snapshot,
            // charged apart from one section's bulk scratch.
            let column_length = u64::try_from(columns.len()).map_err(|_| too_large())?;
            let retained_bytes = column_decoding(schema, column_length)?.kept;
            let Some(column_charge) = retained.draw(retained_bytes)? else {
                cursor.give_back(scratch)?;
                return retained.short(retained_bytes, cursor.remaining(), header.groups, schema);
            };
            column_charges.push(column_charge);
            let (batch, scratch) = RuntimeRecordBatch::decode_arrow_snapshot_section_within(
                executor,
                semaphore,
                StdArc::clone(schema),
                columns,
                scratch,
            )
            .await
            .map_err(|error| {
                MaterializedSnapshotError::arrow(
                    error,
                    MaterializedSnapshotError::Decode {
                        reason: "the Arrow section could not be read".to_string(),
                    },
                )
            })?;
            cursor.give_back(scratch)?;
            Self::append_group_records(&mut records, keys, Arc::new(batch), layout.records)?;
        }
        let restored: u64 = records.len().arch_into();
        if restored != header.records {
            return Err(Report::new(MaterializedSnapshotError::LengthMismatch {
                declared: usize::try_from(header.records).unwrap_or(usize::MAX),
                actual: records.len(),
            }));
        }
        cursor.finish()?;
        // What the share held beyond the snapshot's own charges goes back to the class now.
        drop(retained);
        Ok(OpenAttempt::Opened(Self {
            lineage: nervix_models::CheckpointLineage::new(0),
            revision: header.revision,
            fence: header.fence,
            branch_generation: header.branch_generation,
            records,
            _metadata_charge: Arc::new(metadata_charge),
            _columns_charge: Arc::new(column_charges),
        }))
    }

    /// The share a first attempt takes, within the class. For a container in memory its section
    /// lengths give a bound. For a container read from storage its size gives a first estimate.
    fn first_share(
        executor: &Executor,
        cursor: &SealedSource<'_>,
        header: &SealedSnapshotHeader,
        metadata_bytes: u64,
        schema: &ArrowSchema,
    ) -> Result<u64, Report<MaterializedSnapshotError>> {
        let capacity = executor.memory(MemoryClass::StateRead).capacity_bytes;
        let share = match cursor.scanned_retained_bytes(header.groups, schema)? {
            // A container in memory gives a bound from its sections' lengths, so its open can
            // take that share at once. A total past `u64` is past the class too, so it takes the
            // whole class.
            Some(sections) => match metadata_bytes.checked_add(sections) {
                Some(total) => total.min(capacity),
                None => capacity,
            },
            None => RetainedShare::first(
                metadata_bytes,
                cursor.remaining(),
                header.groups,
                schema,
                capacity,
            )?,
        };
        Ok(share)
    }

    /// Converts one group's decoded identities into the branch keys and watermarks its rows take,
    /// whose keys keep `kept` bytes as [`identity_kept_bytes`] counted them.
    fn convert_identities(
        identities: SealedRecordIdentities,
        kept: u64,
    ) -> Result<Vec<DecodedIdentity>, Report<MaterializedSnapshotError>> {
        let mut keys = Vec::with_capacity(identities.identities.len());
        for identity in identities.identities {
            let branch = BranchKey::from_remote_key(identity.branch).change_context(
                MaterializedSnapshotError::Decode {
                    reason: "a record identity carries an invalid branch key".to_string(),
                },
            )?;
            keys.push(DecodedIdentity {
                branch,
                metadata: RuntimeRecordMetadata::from_remote(identity.watermarks),
            });
        }
        if cfg!(debug_assertions) {
            let retained = Self::retained_key_bytes(&keys);
            debug_assert!(
                retained.is_some_and(|retained| retained <= kept),
                "a group's branch keys keep {retained:?} bytes, past the {kept} they were charged"
            );
        }
        Ok(keys)
    }

    /// What `keys`' branch keys hold, by their representation, or nothing when that does not fit a
    /// `u64`.
    fn retained_key_bytes(keys: &[DecodedIdentity]) -> Option<u64> {
        let mut retained = 0_u64;
        for key in keys {
            let Some(branch) = &key.branch else {
                continue;
            };
            retained = retained.checked_add(branch.retained_bytes()?)?;
        }
        Some(retained)
    }

    /// Append one group's records, each a row of `batch` under its identity's branch, refusing a
    /// group whose identities and rows disagree or that passes the `declared` record count.
    fn append_group_records(
        records: &mut Vec<RestoredMaterializedRecord>,
        keys: Vec<DecodedIdentity>,
        batch: Arc<RuntimeRecordBatch>,
        declared: usize,
    ) -> Result<(), Report<MaterializedSnapshotError>> {
        if keys.len() != batch.batch().num_rows() {
            return Err(Report::new(MaterializedSnapshotError::LengthMismatch {
                declared: keys.len(),
                actual: batch.batch().num_rows(),
            }));
        }
        let record_count = records.len().checked_add(keys.len()).ok_or_else(|| {
            MaterializedSnapshotError::decoding("materialized record count is unaddressable")
        })?;
        if record_count > declared {
            return Err(MaterializedSnapshotError::decoding(
                "materialized records exceed their declared count",
            ));
        }
        for (row, key) in keys.into_iter().enumerate() {
            let row = RuntimeRow::new(batch.clone(), row, key.metadata)
                .map_err(MaterializedSnapshotError::decoding)?;
            records.push(RestoredMaterializedRecord {
                branch: key.branch,
                row,
            });
        }
        Ok(())
    }
}

/// One record's branch key and watermarks, decoded from its group's identity section before the
/// group's rows are.
pub(super) struct DecodedIdentity {
    branch: Option<BranchKey>,
    metadata: RuntimeRecordMetadata,
}

/// How one attempt to open a sealed snapshot ended.
enum OpenAttempt {
    /// The snapshot, with exactly the state-read charges it keeps.
    Opened(RestoredMaterializedSnapshot),
    /// The attempt's share of `share` bytes could not cover what it decoded; the next attempt
    /// needs `needed`.
    Short { share: u64, needed: u64 },
}

/// Where one attempt to open a snapshot takes the share it draws the charges it keeps from.
enum ShareSource {
    /// A state-read share the attempt waits for: of this many bytes, or of what the container's
    /// size suggests.
    Reserve(Option<u64>),
    /// A share its caller already holds.
    Provided(ProvidedShare),
}

/// A state-read share admitted for a container whose section lengths give a bound of `sections`
/// bytes for the keys and columns it keeps once decoded.
struct ProvidedShare {
    share: Reservation,
    sections: u64,
}

impl ShareSource {
    /// The share an attempt on the container `cursor` reads, whose header is `header`, draws the
    /// charges it keeps from: one it waits for now, of the size this source names or of what the
    /// container's size suggests, or the one its caller admitted for the container's declared
    /// layout, which the container must then have.
    async fn retained(
        self,
        executor: &Executor,
        cursor: &SealedSource<'_>,
        header: &SealedSnapshotHeader,
        metadata_bytes: u64,
        schema: &ArrowSchema,
    ) -> Result<RetainedShare, Report<MaterializedSnapshotError>> {
        match self {
            Self::Reserve(share) => {
                let share = match share {
                    Some(share) => share,
                    None => RestoredMaterializedSnapshot::first_share(
                        executor,
                        cursor,
                        header,
                        metadata_bytes,
                        schema,
                    )?,
                };
                RetainedShare::reserve(executor, share.max(metadata_bytes)).await
            }
            Self::Provided(ProvidedShare { share, sections }) => {
                // The charge from the actual section lengths must match the charge admitted for
                // those sections.
                if cursor.scanned_retained_bytes(header.groups, schema)? != Some(sections) {
                    return Err(MaterializedSnapshotError::decoding(
                        "the container differs from its declared layout",
                    ));
                }
                Ok(RetainedShare::provided(share))
            }
        }
    }
}

/// The state-read share one attempt to open a snapshot draws the charges it keeps from.
struct RetainedShare {
    /// What no charge has taken from the share yet; absent only while a draw splits it.
    spare: Option<Reservation>,
    /// The share's whole size.
    share: u64,
    /// What the attempt's charges took from the share so far.
    drawn: u64,
}

impl RetainedShare {
    /// The share a first attempt on a container of `schema`'s records read from storage takes,
    /// within the whole class `capacity`: the row metadata its header declares, and what the bytes
    /// still to read keep were they all column sections, the sections that make up most
    /// containers: each section's bytes and each group's decoded structures.
    fn first(
        metadata_bytes: u64,
        remaining: u64,
        groups: u32,
        schema: &ArrowSchema,
        capacity: u64,
    ) -> Result<u64, Report<MaterializedSnapshotError>> {
        let structures = column_decoding(schema, 0)?.kept;
        // The estimate is clamped to the class, and a total past `u64` is past the class too: an
        // attempt that needs more finds out, and asks for the whole class before it reports that
        // even that is too little.
        let share = match Self::first_estimate(metadata_bytes, remaining, groups, structures) {
            Some(estimate) => estimate.min(capacity),
            None => capacity,
        };
        Ok(share)
    }

    /// The row metadata, the bytes still to read and each group's decoded structures of
    /// `structures` bytes, or nothing when that sum passes `u64`.
    fn first_estimate(
        metadata_bytes: u64,
        remaining: u64,
        groups: u32,
        structures: u64,
    ) -> Option<u64> {
        u64::from(groups)
            .checked_mul(structures)?
            .checked_add(remaining)?
            .checked_add(metadata_bytes)
    }

    /// A share its caller already holds, `spare`.
    fn provided(spare: Reservation) -> Self {
        Self {
            share: spare.bytes(),
            spare: Some(spare),
            drawn: 0,
        }
    }

    /// Wait for a share of `share` bytes while the open holds nothing of the class.
    async fn reserve(
        executor: &Executor,
        share: u64,
    ) -> Result<Self, Report<MaterializedSnapshotError>> {
        let spare = executor
            .reserve(MemoryClass::StateRead, share)
            .await
            .change_context(MaterializedSnapshotError::Admission)?;
        Ok(Self {
            spare: Some(spare),
            share,
            drawn: 0,
        })
    }

    /// Take `bytes` from the share for a charge the snapshot keeps, or nothing when the share
    /// has no room left for it.
    fn draw(
        &mut self,
        bytes: u64,
    ) -> Result<Option<Reservation>, Report<MaterializedSnapshotError>> {
        let Some(spare) = self.spare.take() else {
            return Ok(None);
        };
        if spare.bytes() < bytes {
            self.spare = Some(spare);
            return Ok(None);
        }
        let (charge, rest) = spare
            .split(bytes)
            .change_context(MaterializedSnapshotError::Admission)?;
        self.spare = Some(rest);
        self.drawn = self
            .drawn
            .checked_add(bytes)
            .assured("the charges drawn from one share add up to at most the share");
        Ok(Some(charge))
    }

    /// The end of an attempt whose share had no room for a charge of `bytes`, with `remaining`
    /// bytes of a container of `schema`'s records still unread in `groups` groups at most. The next
    /// attempt needs everything this one drew, the charge it missed, and the most the rest can
    /// keep: what the rest keeps were it all identity sections, which keep more of each byte than
    /// column sections do, beside each group's decoded structures. So an open runs at most twice,
    /// and at least twice its last share.
    fn short(
        self,
        bytes: u64,
        remaining: u64,
        groups: u32,
        schema: &ArrowSchema,
    ) -> Result<OpenAttempt, Report<MaterializedSnapshotError>> {
        let structures = column_decoding(schema, 0)?.kept;
        // The class bounds every share, and a share larger than the class is refused as one. A
        // bound past `u64` is past every class, so the next attempt then asks for the most a share
        // can be and is refused.
        let rest = match identity_kept_bound(remaining) {
            Ok(kept) => Self::rerun_estimate(self.drawn, bytes, kept, groups, structures),
            Err(_past_every_class) => None,
        };
        let needed = match (rest, self.share.checked_mul(2)) {
            (Some(estimate), Some(twice)) => estimate.max(twice),
            _ => u64::MAX,
        };
        Ok(OpenAttempt::Short {
            share: self.share,
            needed,
        })
    }

    /// Everything an attempt drew, the charge it missed, the `kept` bytes the rest can keep at most
    /// and each group's decoded structures of `structures` bytes, or nothing when that sum passes
    /// `u64`.
    fn rerun_estimate(
        drawn: u64,
        missed: u64,
        kept: u64,
        groups: u32,
        structures: u64,
    ) -> Option<u64> {
        u64::from(groups)
            .checked_mul(structures)?
            .checked_add(kept)?
            .checked_add(drawn)?
            .checked_add(missed)
    }
}

/// A relay container held whole in memory with everything its opening takes admitted.
struct AdmittedContainer {
    sealed: ChargedBytes,
    /// The bulk memory its decoders draw from, one section at a time.
    scratch: Reservation,
    /// What the opened rows draw their charges from, admitted with `sections` as the bound on the
    /// decoded keys and columns.
    share: Reservation,
    sections: u64,
}

/// Where a relay container [`RestoredMaterializedSnapshot::open_relay`] opens comes from.
pub(in crate::runtime) enum RelayContainerSource<'a> {
    /// A sealed container this node holds, opened under a state-read share the opening waits for.
    Sealed(SealedSource<'a>),
    /// A container another node sent, opened within `memory`, which its reader admitted by the
    /// container's declared `layout` before receiving it. Its decodings wait behind `semaphore`,
    /// the semaphore of the work the container serves.
    Received {
        sealed: ChargedBytes,
        layout: &'a SealedContainerLayout,
        memory: Reservation,
        semaphore: CpuSemaphore,
    },
}

/// Where a sealed container's bytes come from while it is opened.
///
/// A container that already sits in memory under one charge is read in place. A container that
/// arrived over the interconnect is read from the file it was staged into, one bounded section at
/// a time, so a snapshot larger than the node's transfer-memory budget opens without ever being
/// held whole.
pub(in crate::runtime) enum SealedSource<'a> {
    Memory {
        sealed: ChargedBytes,
        offset: usize,
        /// The bulk scratch the container's decoders draw from, when the container itself is
        /// charged to the bulk class and its decoders therefore cannot wait for room of their own.
        working: Option<Reservation>,
    },
    Borrowed {
        bytes: &'a [u8],
        offset: usize,
        executor: &'a Executor,
    },
    Staged(StagedSnapshot),
    #[cfg(test)]
    Artifact {
        _artifact: Arc<StagedArtifact>,
        reader: StagedArtifactReader,
    },
    Stored {
        reader: Option<super::state_store::checkpoint_reader::CheckpointReader>,
        executor: Executor,
    },
}

impl<'a> SealedSource<'a> {
    /// Validate and admit the container header before reading any row metadata or columns.
    async fn take_header(
        &mut self,
        executor: &Executor,
        semaphore: CpuSemaphore,
    ) -> Result<SealedSnapshotHeader, Report<MaterializedSnapshotError>> {
        let magic = self
            .take(SEALED_SNAPSHOT_MAGIC.len().arch_into(), "magic")
            .await?;
        if magic.as_ref() != SEALED_SNAPSHOT_MAGIC {
            return Err(Report::new(MaterializedSnapshotError::NotASnapshot));
        }
        drop(magic);
        let header_length = u64::from(self.take_u32("header length").await?);
        let header_limit = executor.limits().snapshot_header_bytes.as_u64();
        if header_length > header_limit {
            return Err(Report::new(MaterializedSnapshotError::HeaderTooLarge {
                size: header_length,
                limit: header_limit,
            }));
        }
        // A header is exactly its archive, which its decoder copies to an aligned buffer and
        // reads in place.
        if header_length != header_bytes() {
            return Err(MaterializedSnapshotError::decoding(
                "the container header is not one header's archive",
            ));
        }
        let (header, scratch) = self
            .take_with_scratch(executor, header_length, header_length, "header")
            .await?;
        let (header, scratch) =
            decode_rkyv_within::<SealedSnapshotHeader>(executor, semaphore, header, scratch)
                .await?;
        self.give_back(scratch)?;
        Ok(header)
    }

    fn finish(&self) -> Result<(), Report<MaterializedSnapshotError>> {
        let complete = match self {
            Self::Memory { sealed, offset, .. } => sealed.len() == *offset,
            Self::Borrowed { bytes, offset, .. } => bytes.len() == *offset,
            Self::Staged(staged) => staged.remaining() == 0,
            #[cfg(test)]
            Self::Artifact { reader, .. } => reader.remaining() == 0,
            Self::Stored { reader, .. } => reader
                .as_ref()
                .is_some_and(|reader| reader.remaining() == 0),
        };
        if !complete {
            return Err(MaterializedSnapshotError::decoding(
                "sealed snapshot has trailing bytes",
            ));
        }
        Ok(())
    }

    /// A container held under a bulk charge, with `working`, the bulk scratch its decoders draw
    /// from, at least the [`ContainerOpening::scratch`] of its opening. An opening that holds
    /// both waits for no memory, so only an opening whose whole need was admitted reads one.
    fn memory_with_working(sealed: ChargedBytes, working: Reservation) -> Self {
        Self::Memory {
            sealed,
            offset: 0,
            working: Some(working),
        }
    }

    /// Open an already resident snapshot one bounded section at a time, charging each copied
    /// section only while its decoder reads it. A persisted window container can exceed the bulk
    /// budget without holding the whole container under that budget during restore.
    pub(in crate::runtime) fn borrowed(executor: &'a Executor, bytes: &'a [u8]) -> Self {
        Self::Borrowed {
            bytes,
            offset: 0,
            executor,
        }
    }

    pub(in crate::runtime) fn staged(staged: StagedSnapshot) -> Self {
        Self::Staged(staged)
    }

    #[cfg(test)]
    pub(in crate::runtime) async fn artifact(
        artifact: Arc<StagedArtifact>,
    ) -> Result<Self, Report<MaterializedSnapshotError>> {
        let reader = artifact
            .open_reader()
            .await
            .change_context(MaterializedSnapshotError::Execution)?;
        Ok(Self::Artifact {
            _artifact: artifact,
            reader,
        })
    }

    pub(in crate::runtime) fn stored(
        executor: Executor,
        reader: super::state_store::checkpoint_reader::CheckpointReader,
    ) -> Self {
        Self::Stored {
            reader: Some(reader),
            executor,
        }
    }

    /// Read the next `length` bytes, naming the part of the container they belong to so a
    /// truncated snapshot reports where it ended instead of which arithmetic failed.
    async fn take(
        &mut self,
        length: u64,
        section: &'static str,
    ) -> Result<ChargedBytes, Report<MaterializedSnapshotError>> {
        let truncated = || Report::new(MaterializedSnapshotError::Truncated { section });
        match self {
            Self::Stored { reader, executor } => {
                let working = length
                    .checked_add(super::RESTORE_STATE_WORKING_BYTES)
                    .ok_or_else(truncated)?;
                let charge = executor
                    .reserve(MemoryClass::Bulk, working)
                    .await
                    .change_context(MaterializedSnapshotError::Admission)?;
                Self::read_stored(reader, executor, length, charge).await
            }
            Self::Memory { sealed, offset, .. } => {
                let length = usize::try_from(length).map_err(|_| truncated())?;
                let end = offset.checked_add(length).ok_or_else(truncated)?;
                let slice = sealed.slice(*offset, end).ok_or_else(truncated)?;
                *offset = end;
                Ok(slice)
            }
            Self::Borrowed {
                bytes,
                offset,
                executor,
            } => {
                let length = usize::try_from(length).map_err(|_| truncated())?;
                let end = offset.checked_add(length).ok_or_else(truncated)?;
                let slice = bytes.get(*offset..end).ok_or_else(truncated)?;
                *offset = end;
                executor
                    .charge_owned(MemoryClass::Bulk, slice.to_vec())
                    .await
                    .change_context(MaterializedSnapshotError::Admission)
            }
            #[cfg(test)]
            Self::Artifact { reader, .. } => reader
                .read(length)
                .await
                .change_context(MaterializedSnapshotError::Truncated { section }),
            Self::Staged(staged) => staged
                .read(length)
                .await
                .change_context(MaterializedSnapshotError::Truncated { section }),
        }
    }

    /// Read the next `length` bytes of a stored checkpoint under `charge` on a filesystem place.
    async fn read_stored(
        reader: &mut Option<super::state_store::checkpoint_reader::CheckpointReader>,
        executor: &Executor,
        length: u64,
        charge: Reservation,
    ) -> Result<ChargedBytes, Report<MaterializedSnapshotError>> {
        let mut source = reader
            .take()
            .assured("the selected checkpoint is held between storage reads");
        let result = executor
            .run_blocking(charge, move |charge, cancellation| {
                let result = (|| {
                    cancellation
                        .check()
                        .change_context(MaterializedSnapshotError::Execution)?;
                    let capacity =
                        usize::try_from(length).map_err(MaterializedSnapshotError::decoding)?;
                    let mut bytes = vec![0; capacity];
                    source
                        .read_exact(&mut bytes)
                        .map_err(MaterializedSnapshotError::decoding)?;
                    Ok::<_, Report<MaterializedSnapshotError>>(ChargedBytes::from_owned(
                        bytes, charge,
                    ))
                })();
                (source, result)
            })
            .await
            .change_context(MaterializedSnapshotError::Execution)?;
        *reader = Some(result.0);
        result.1
    }

    /// What the `groups` record groups of `schema`'s records still to be read keep charged to the
    /// state-read class once decoded, at most, when the container is in memory: what
    /// [`GroupOpening`] names for each group's section lengths. Nothing for a container read from
    /// storage, or one whose framing ends early, which its open reports.
    fn scanned_retained_bytes(
        &self,
        groups: u32,
        schema: &ArrowSchema,
    ) -> Result<Option<u64>, Report<MaterializedSnapshotError>> {
        let too_large = || Report::new(MaterializedSnapshotError::MetadataTooLarge);
        let (bytes, offset) = match self {
            Self::Memory { sealed, offset, .. } => (sealed.as_ref(), *offset),
            Self::Borrowed { bytes, offset, .. } => (*bytes, *offset),
            Self::Staged(_) | Self::Stored { .. } => return Ok(None),
            #[cfg(test)]
            Self::Artifact { .. } => return Ok(None),
        };
        let mut position = offset;
        let mut retained: u64 = 0;
        for _ in 0..groups {
            let Some(identities) = framed_section_length(bytes, &mut position) else {
                return Ok(None);
            };
            let Some(columns) = framed_section_length(bytes, &mut position) else {
                return Ok(None);
            };
            let opening = GroupOpening::of(schema, identities, columns)?;
            retained = retained.checked_add(opening.kept).ok_or_else(too_large)?;
        }
        Ok(Some(retained))
    }

    /// How many bytes of the container are still to be read.
    fn remaining(&self) -> u64 {
        match self {
            Self::Memory { sealed, offset, .. } => sealed
                .len()
                .checked_sub(*offset)
                .assured("a container's read position stays within it")
                .arch_into(),
            Self::Borrowed { bytes, offset, .. } => bytes
                .len()
                .checked_sub(*offset)
                .assured("a container's read position stays within it")
                .arch_into(),
            Self::Staged(staged) => staged.remaining(),
            #[cfg(test)]
            Self::Artifact { reader, .. } => reader.remaining(),
            Self::Stored { reader, .. } => match reader {
                Some(reader) => reader.remaining(),
                None => 0,
            },
        }
    }

    /// Start reading the container again from its first byte, for an open that gave back
    /// everything it held and opens it again within a larger share.
    async fn rewind(&mut self) -> Result<(), Report<MaterializedSnapshotError>> {
        match self {
            Self::Memory { offset, .. } | Self::Borrowed { offset, .. } => {
                *offset = 0;
                Ok(())
            }
            Self::Staged(staged) => {
                staged.rewind();
                Ok(())
            }
            #[cfg(test)]
            Self::Artifact { _artifact, reader } => {
                *reader = _artifact
                    .open_reader()
                    .await
                    .change_context(MaterializedSnapshotError::Execution)?;
                Ok(())
            }
            Self::Stored { reader, .. } => {
                if let Some(reader) = reader.as_mut() {
                    reader.rewind();
                }
                Ok(())
            }
        }
    }

    /// Read the next `length` bytes together with `scratch` bytes of bulk room for the decoder
    /// that reads them, as one charge taken while the open holds nothing else of the class, and
    /// return the scratch beside the bytes. A container in memory is read in place: only its
    /// decoder's scratch is charged, drawn from the container's working charge when it has one.
    async fn take_with_scratch(
        &mut self,
        executor: &Executor,
        length: u64,
        scratch: u64,
        section: &'static str,
    ) -> Result<(ChargedBytes, Reservation), Report<MaterializedSnapshotError>> {
        let truncated = || Report::new(MaterializedSnapshotError::Truncated { section });
        let charge = |bytes: u64| {
            bytes
                .checked_add(scratch)
                .ok_or_else(|| Report::new(MaterializedSnapshotError::MetadataTooLarge))
        };
        match self {
            Self::Memory {
                sealed,
                offset,
                working,
            } => {
                let length = usize::try_from(length).map_err(|_| truncated())?;
                let end = offset.checked_add(length).ok_or_else(truncated)?;
                let slice = sealed.slice(*offset, end).ok_or_else(truncated)?;
                *offset = end;
                let scratch = match working.take() {
                    Some(held) => {
                        let (scratch, rest) = held
                            .split(scratch)
                            .change_context(MaterializedSnapshotError::Admission)?;
                        *working = Some(rest);
                        scratch
                    }
                    None => executor
                        .reserve(MemoryClass::Bulk, scratch)
                        .await
                        .change_context(MaterializedSnapshotError::Admission)?,
                };
                Ok((slice, scratch))
            }
            Self::Borrowed { bytes, offset, .. } => {
                let start = *offset;
                let size = usize::try_from(length).map_err(|_| truncated())?;
                let end = start.checked_add(size).ok_or_else(truncated)?;
                let slice = bytes.get(start..end).ok_or_else(truncated)?;
                *offset = end;
                let held = executor
                    .reserve(MemoryClass::Bulk, charge(length.max(1))?)
                    .await
                    .change_context(MaterializedSnapshotError::Admission)?;
                let (body, scratch) = held
                    .split(length.max(1))
                    .change_context(MaterializedSnapshotError::Admission)?;
                Ok((ChargedBytes::from_owned(slice.to_vec(), body), scratch))
            }
            Self::Staged(staged) => {
                let held = executor
                    .reserve(MemoryClass::Bulk, charge(length.max(1))?)
                    .await
                    .change_context(MaterializedSnapshotError::Admission)?;
                let (body, scratch) = held
                    .split(length.max(1))
                    .change_context(MaterializedSnapshotError::Admission)?;
                let bytes = staged
                    .read_admitted(length, body)
                    .await
                    .change_context(MaterializedSnapshotError::Truncated { section })?;
                Ok((bytes, scratch))
            }
            #[cfg(test)]
            Self::Artifact { reader, .. } => {
                let scratch = executor
                    .reserve(MemoryClass::Bulk, scratch)
                    .await
                    .change_context(MaterializedSnapshotError::Admission)?;
                let bytes = reader
                    .read(length)
                    .await
                    .change_context(MaterializedSnapshotError::Truncated { section })?;
                Ok((bytes, scratch))
            }
            Self::Stored {
                reader,
                executor: storage,
            } => {
                let working = length
                    .checked_add(super::RESTORE_STATE_WORKING_BYTES)
                    .ok_or_else(truncated)?;
                let held = executor
                    .reserve(MemoryClass::Bulk, charge(working)?)
                    .await
                    .change_context(MaterializedSnapshotError::Admission)?;
                let (body, scratch) = held
                    .split(working)
                    .change_context(MaterializedSnapshotError::Admission)?;
                let bytes = Self::read_stored(reader, storage, length, body).await?;
                Ok((bytes, scratch))
            }
        }
    }

    /// Take back the scratch a decoder of this container is done with: a container in memory
    /// keeps it for its next decoder, and every other source gives it back to the class.
    fn give_back(&mut self, scratch: Reservation) -> Result<(), Report<MaterializedSnapshotError>> {
        let Self::Memory { working, .. } = self else {
            return Ok(());
        };
        let Some(held) = working.take() else {
            return Ok(());
        };
        let merged = held
            .merge(scratch)
            .change_context(MaterializedSnapshotError::Admission)?;
        *working = Some(merged);
        Ok(())
    }

    async fn take_u32(
        &mut self,
        section: &'static str,
    ) -> Result<u32, Report<MaterializedSnapshotError>> {
        let bytes = self.take(LENGTH_PREFIX_BYTES.arch_into(), section).await?;
        let bytes: [u8; LENGTH_PREFIX_BYTES] = bytes
            .as_ref()
            .try_into()
            .map_err(|_| Report::new(MaterializedSnapshotError::Truncated { section }))?;
        Ok(u32::from_le_bytes(bytes))
    }

    /// Read the next section with the bulk scratch its decoder needs, `scratch` of the section's
    /// length, as one charge; refuses a section that names another kind or overstates its limit.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies the scratch its section's decoder needs for the \
                      section's length, a size computation without effects"
        )
    )]
    async fn take_section_with_scratch(
        &mut self,
        executor: &Executor,
        expected: SealedSectionKind,
        limit: u64,
        scratch: impl FnOnce(u64) -> Result<u64, Report<MaterializedSnapshotError>>,
    ) -> Result<(ChargedBytes, Reservation), Report<MaterializedSnapshotError>> {
        let length = self.take_section_length(expected, limit).await?;
        let scratch = scratch(length)?;
        self.take_with_scratch(executor, length, scratch, "section body")
            .await
    }

    /// Read the kind and length that frame the next section, refusing a section that names
    /// another kind or overstates its limit before anything of its body is read.
    async fn take_section_length(
        &mut self,
        expected: SealedSectionKind,
        limit: u64,
    ) -> Result<u64, Report<MaterializedSnapshotError>> {
        let kind_bytes = self.take(1, "section kind").await?;
        let Some(&kind) = kind_bytes.as_ref().first() else {
            return Err(Report::new(MaterializedSnapshotError::Truncated {
                section: "section kind",
            }));
        };
        if SealedSectionKind::from_repr(kind) != Some(expected) {
            return Err(Report::new(MaterializedSnapshotError::UnexpectedSection {
                kind,
                expected: expected.into(),
            }));
        }
        drop(kind_bytes);
        let length = u64::from(self.take_u32("section length").await?);
        if length > limit {
            return Err(Report::new(match expected {
                SealedSectionKind::RecordIdentities => MaterializedSnapshotError::RecordTooLarge {
                    size: length,
                    limit,
                },
                SealedSectionKind::RecordColumns => MaterializedSnapshotError::SectionTooLarge {
                    size: length,
                    limit,
                },
            }));
        }
        Ok(length)
    }

    /// Read the next section, refusing one that names another kind or overstates its limit.
    async fn take_section(
        &mut self,
        expected: SealedSectionKind,
        limit: u64,
    ) -> Result<ChargedBytes, Report<MaterializedSnapshotError>> {
        let length = self.take_section_length(expected, limit).await?;
        self.take(length, "section body").await
    }
}

/// Encode the bounded resident container nested in a window checkpoint. Its caller admits the
/// complete window payload; relay persistence and transfer use staged files.
async fn encode_resident_container(
    executor: &Executor,
    header: SealedSnapshotHeader,
    sections: Vec<SealedSection>,
    charges: &mut EncodingCharges,
) -> Result<ChargedBytes, Report<MaterializedSnapshotError>> {
    let header_charge = charges.header(executor).await?;
    let header = encode_header_within(executor, header, header_charge).await?;
    let unaddressable =
        || MaterializedSnapshotError::encoding("the sealed snapshot exceeds an addressable size");
    let header_length = u32::try_from(header.len()).map_err(|_| unaddressable())?;
    let container_frame: u64 = CONTAINER_FRAME_BYTES.arch_into();
    let section_frame: u64 = SECTION_FRAME_BYTES.arch_into();
    let mut length = container_frame
        .checked_add(header.len().arch_into())
        .ok_or_else(unaddressable)?;
    for section in &sections {
        let section_bytes: u64 = section.bytes.len().arch_into();
        let Some(framed) = length.checked_add(section_frame) else {
            return Err(unaddressable());
        };
        let Some(next) = framed.checked_add(section_bytes) else {
            return Err(unaddressable());
        };
        length = next;
    }
    let reservation = charges.container(executor, length).await?;
    // The copy runs on this task in cooperative units, yielding between them, so a container of
    // large sections never keeps the async worker from its other tasks.
    let mut buffer = BudgetedBuffer::with_limit(reservation, length);
    write_in_units(&mut buffer, &SEALED_SNAPSHOT_MAGIC).await?;
    write_in_units(&mut buffer, &header_length.to_le_bytes()).await?;
    write_in_units(&mut buffer, header.as_ref()).await?;
    for section in &sections {
        let section_length = u32::try_from(section.bytes.len())
            .map_err(|_| MaterializedSnapshotError::encoding("a section is unaddressable"))?;
        write_in_units(&mut buffer, &[u8::from(section.kind)]).await?;
        write_in_units(&mut buffer, &section_length.to_le_bytes()).await?;
        write_in_units(&mut buffer, section.bytes.as_ref()).await?;
    }
    let bytes = ChargedBytes::from_buffer(buffer);
    Ok(bytes)
}

/// Write `bytes` into `buffer` one cooperative unit at a time, yielding between units.
async fn write_in_units(
    buffer: &mut BudgetedBuffer,
    bytes: &[u8],
) -> Result<(), Report<MaterializedSnapshotError>> {
    let unit: usize = nervix_execution::COOPERATIVE_UNIT_BYTES.arch_into();
    for chunk in bytes.chunks(unit) {
        buffer
            .write_all(chunk)
            .map_err(MaterializedSnapshotError::encoding)?;
        nervix_execution::yield_unit().await;
    }
    Ok(())
}
/// Encodes `header` as its archive on `charge`, memory its caller already holds for exactly that
/// archive, which the encoded bytes keep. The header holds nothing out of line, so its serializer
/// takes no scratch.
async fn encode_header_within(
    executor: &Executor,
    header: SealedSnapshotHeader,
    charge: Reservation,
) -> Result<ChargedBytes, Report<MaterializedSnapshotError>> {
    executor
        .run(CpuForm::Inline, charge, move |charge, cancellation| {
            cancellation
                .check()
                .change_context(MaterializedSnapshotError::Execution)?;
            let length = header_bytes();
            let writer = rkyv::api::low::to_bytes_in_with_alloc::<_, _, rkyv::rancor::Error>(
                &header,
                rkyv::ser::writer::IoWriter::new(BudgetedBuffer::with_limit(charge, length)),
                rkyv::ser::allocator::SubAllocator::empty(),
            )
            .map_err(MaterializedSnapshotError::encoding)?;
            let buffer = writer.into_inner();
            let written: u64 = buffer.len().arch_into();
            debug_assert_eq!(
                written, length,
                "a container header archived to other than its archive's size"
            );
            Ok(ChargedBytes::from_buffer(buffer))
        })
        .await
        .change_context(MaterializedSnapshotError::Execution)?
}

/// Decode an archived value of `bytes`, behind the data-path semaphore above the inline size,
/// drawing `scratch` bytes of room for it from the bulk share its caller's operation holds, which
/// come back with the value. A share without room reports the shortfall its operation gives
/// everything back for and waits on, never a wait behind the input it holds.
pub(in crate::runtime) async fn decode_rkyv<T>(
    executor: &Executor,
    bytes: ChargedBytes,
    scratch: u64,
) -> Result<(T, Reservation), Report<MaterializedSnapshotError>>
where
    T: Archive + Send + 'static,
    T::Archived: for<'a> rkyv::bytecheck::CheckBytes<rkyv::api::high::HighValidator<'a, rkyv::rancor::Error>>
        + RkyvDeserialize<T, rkyv::api::high::HighDeserializer<rkyv::rancor::Error>>,
{
    let scratch = executor
        .try_reserve(MemoryClass::Bulk, scratch)
        .change_context(MaterializedSnapshotError::Admission)?;
    decode_rkyv_within(executor, CpuSemaphore::DataPath, bytes, scratch).await
}

/// Decode an archived value of `bytes`, behind `semaphore` above the inline size, under
/// `scratch`, a bulk charge of the decoder's limit that its caller took together with the input,
/// while it held nothing else of the class, and hand the charge back with the value.
async fn decode_rkyv_within<T>(
    executor: &Executor,
    semaphore: CpuSemaphore,
    bytes: ChargedBytes,
    scratch: Reservation,
) -> Result<(T, Reservation), Report<MaterializedSnapshotError>>
where
    T: Archive + Send + 'static,
    T::Archived: for<'a> rkyv::bytecheck::CheckBytes<rkyv::api::high::HighValidator<'a, rkyv::rancor::Error>>
        + RkyvDeserialize<T, rkyv::api::high::HighDeserializer<rkyv::rancor::Error>>,
{
    let (decoded, scratch) = executor
        .run(
            CpuForm::BySize(semaphore),
            scratch,
            move |charge, cancellation| {
                let decoded = match cancellation
                    .check()
                    .change_context(MaterializedSnapshotError::Execution)
                {
                    Ok(()) => decode_aligned_rkyv(bytes.as_ref()),
                    Err(error) => Err(error),
                };
                (decoded, charge)
            },
        )
        .await
        .change_context(MaterializedSnapshotError::Execution)?;
    Ok((decoded?, scratch))
}

/// The length of the section framed at `position` in `bytes`, its kind byte and length prefix
/// before it, moving `position` past the section; nothing when the framing ends early.
fn framed_section_length(bytes: &[u8], position: &mut usize) -> Option<u64> {
    let length_start = position.checked_add(1)?;
    let body_start = length_start.checked_add(LENGTH_PREFIX_BYTES)?;
    let prefix: [u8; LENGTH_PREFIX_BYTES] = bytes.get(length_start..body_start)?.try_into().ok()?;
    let length = u32::from_le_bytes(prefix);
    let body_end = body_start.checked_add(usize::try_from(length).ok()?)?;
    if body_end > bytes.len() {
        return None;
    }
    *position = body_end;
    Some(u64::from(length))
}

/// Read an archived value out of a container.
///
/// A section starts wherever the framing put it, and rkyv reads its relative pointers from an
/// eight-byte aligned base, so the bytes are moved into an aligned buffer first. Every caller has
/// already bounded the slice by the limit for the section it belongs to, so the copy is bounded
/// too.
pub(in crate::runtime) fn decode_aligned_rkyv<T>(
    bytes: &[u8],
) -> Result<T, Report<MaterializedSnapshotError>>
where
    T: Archive,
    T::Archived: for<'a> rkyv::bytecheck::CheckBytes<rkyv::api::high::HighValidator<'a, rkyv::rancor::Error>>
        + RkyvDeserialize<T, rkyv::api::high::HighDeserializer<rkyv::rancor::Error>>,
{
    #[cfg(test)]
    crate::archive_allocation_tests::assert_decode_frees_allocations(|| {
        decode_aligned_rkyv_once::<T>(bytes)
    });
    decode_aligned_rkyv_once(bytes)
}

/// Reads an archived value out of `bytes` once: the aligned copy rkyv reads from, then the value.
fn decode_aligned_rkyv_once<T>(bytes: &[u8]) -> Result<T, Report<MaterializedSnapshotError>>
where
    T: Archive,
    T::Archived: for<'a> rkyv::bytecheck::CheckBytes<rkyv::api::high::HighValidator<'a, rkyv::rancor::Error>>
        + RkyvDeserialize<T, rkyv::api::high::HighDeserializer<rkyv::rancor::Error>>,
{
    let mut aligned = rkyv::util::AlignedVec::<16>::with_capacity(bytes.len());
    aligned.extend_from_slice(bytes);
    rkyv::from_bytes::<T, rkyv::rancor::Error>(&aligned)
        .map_err(MaterializedSnapshotError::decoding)
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "materialized_snapshot_tests.rs"]
mod tests;
