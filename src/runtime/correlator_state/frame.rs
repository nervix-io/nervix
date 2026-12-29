//! The frame of one saved copy of a correlator branch's waiting records.
//!
//! Layer: data plane.
//! - **Owns.** The copy's header, the index of its table sections, writing both around what they
//!   describe, in memory or in pieces on quota-owned disk, and checking and dividing a stored copy
//!   before any of its columns is decoded.
//! - **Depends on.** The sealed containers of each side's rows, the copy's tables, and admitted
//!   memory and staging.
//! - **Must not know.** What a restored record does, branch lifetimes, or where a copy is kept.
//!
//! A copy is eight magic bytes, the length of its header as a little-endian `u32`, the header, the
//! sealed container of the left side's rows and the one of the right side's, each in arrival order,
//! the index, and the sections the index lists: first the waiting order's, then the observed
//! values'. The copy of a branch that holds nothing ends behind its header.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use arch_into::ArchInto as _;
use error_stack::{Report, ResultExt as _};
use nervix_execution::{
    BudgetedBuffer, ChargedBytes, CooperativeUnits, Executor, HeldBytes, HeldLine, Reservation,
};
use nervix_models::CorrelatorSide;
use nervix_primitives::sync::StdArc;
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

use super::{
    CorrelatorSnapshotError, SavedIssue, SavedPart, WaitingRecords,
    tables::{PlannedSections, SavedTables},
};
use crate::runtime::{
    BranchKey,
    materialized_snapshot::{
        ContainerPlan, MaterializedGeneration, MaterializedGenerationRecord, SealedContainer,
        decode_aligned_rkyv,
    },
    snapshot_staging::{LaidOutCheckpoint, StagedDestination, StagedSnapshotWriter},
    state_memory::slots,
};

#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the stored copy of a correlator's waiting records opens with these eight bytes"
    )
)]
const COPY_MAGIC: [u8; 8] = *b"NVXCORRL";

/// The bytes of one index entry: how many rows a section holds and its length, each a little-endian
/// `u32`.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the stored index lists every section as two little-endian u32 values"
    )
)]
const INDEX_ENTRY_BYTES: u64 = 8;

/// The header of a stored copy. It holds counts alone, so a branch of any size keeps it within the
/// node's header limit.
#[derive(Debug, Archive, RkyvSerialize, RkyvDeserialize)]
struct CopyHeader {
    revision: u64,
    /// The branch the copy holds records of, or none when it holds none.
    branch: Option<BranchHeader>,
}

#[derive(Debug, Archive, RkyvSerialize, RkyvDeserialize)]
struct BranchHeader {
    incarnation: u64,
    left: SideHeader,
    right: SideHeader,
    /// The rows of the observed values.
    observed: u64,
    waiting_sections: u32,
    observed_sections: u32,
}

#[derive(Debug, Archive, RkyvSerialize, RkyvDeserialize)]
struct SideHeader {
    records: u64,
    /// The bytes of the sealed container that holds the side's rows.
    bytes: u64,
}

impl CopyHeader {
    /// The magic, the header's length and the header, refused beyond the node's header limit.
    fn framed(&self, executor: &Executor) -> Result<Vec<u8>, Report<CorrelatorSnapshotError>> {
        let unencoded = CorrelatorSnapshotError::Encode {
            part: SavedPart::Header,
        };
        let encoded = rkyv::to_bytes::<rkyv::rancor::Error>(self).change_context(unencoded)?;
        let length = u32::try_from(encoded.len()).change_context(unencoded)?;
        if u64::from(length) > executor.limits().snapshot_header_bytes.as_u64() {
            return Err(invalid(SavedIssue::HeaderLimit));
        }
        let mut framed = Vec::new();
        framed.extend_from_slice(&COPY_MAGIC);
        framed.extend_from_slice(&length.to_le_bytes());
        framed.extend_from_slice(&encoded);
        Ok(framed)
    }
}

/// The copy at `revision` of a branch that holds no record.
pub(super) fn empty_copy(
    revision: u64,
    executor: &Executor,
) -> Result<Vec<u8>, Report<CorrelatorSnapshotError>> {
    let header = CopyHeader {
        revision,
        branch: None,
    };
    header.framed(executor)
}

/// One side of a copy under save: its rows in arrival order, shared with the publication.
struct SavedSide {
    part: SavedPart,
    records: usize,
    rows: MaterializedGeneration,
}

impl SavedSide {
    /// The rows of `side`, each under `branch`, the branch it waits in.
    async fn of(
        records: &WaitingRecords,
        side: CorrelatorSide,
        revision: u64,
        branch: &Option<BranchKey>,
    ) -> Self {
        let entries = records.side(side).entries();
        let mut units = CooperativeUnits::new();
        let mut rows = Vec::with_capacity(entries.len());
        for record in entries {
            units.item().await;
            rows.push(MaterializedGenerationRecord {
                branch: branch.clone(),
                row: record.row.clone(),
                standing: Default::default(),
                _identity: None,
            });
        }
        Self {
            part: SavedPart::rows(side),
            records: rows.len(),
            rows: MaterializedGeneration::new(
                revision,
                records.incarnation,
                StdArc::clone(records.layout.rows(side)),
                rows,
            ),
        }
    }

    async fn encode(
        &self,
        executor: &Executor,
    ) -> Result<ChargedBytes, Report<CorrelatorSnapshotError>> {
        self.rows
            .encode_resident_container(executor)
            .await
            .change_context(CorrelatorSnapshotError::Encode { part: self.part })
    }

    fn header(&self, bytes: u64) -> SideHeader {
        SideHeader {
            records: self.records.arch_into(),
            bytes,
        }
    }
}

/// The index of a copy's table sections, as the copy stores it.
#[derive(Debug, Default)]
struct SectionIndex(Vec<u8>);

impl SectionIndex {
    /// Lists `section`, which holds `rows` rows, behind the sections listed so far.
    fn list(
        &mut self,
        rows: usize,
        section: &ChargedBytes,
    ) -> Result<(), Report<CorrelatorSnapshotError>> {
        let unlisted = CorrelatorSnapshotError::Encode {
            part: SavedPart::Index,
        };
        let rows = u32::try_from(rows).change_context(unlisted)?;
        let bytes = u32::try_from(section.len()).change_context(unlisted)?;
        self.0.extend_from_slice(&rows.to_le_bytes());
        self.0.extend_from_slice(&bytes.to_le_bytes());
        Ok(())
    }
}

/// How many bytes and sections the parts behind a copy's header take.
struct WrittenParts {
    left_bytes: u64,
    right_bytes: u64,
    waiting_sections: usize,
    observed_sections: usize,
}

/// Everything one copy saves, collected from the publication it is a copy of. Writing it whole or
/// in pieces gives the same bytes, so a copy has one form whoever writes it.
pub(super) struct SavedCopy {
    revision: u64,
    incarnation: u64,
    left: SavedSide,
    right: SavedSide,
    tables: SavedTables,
    /// The lists above, counted in the node's state memory while the copy is written. The rows,
    /// keys and values they name belong to the publication.
    _lists: Option<HeldBytes>,
}

impl SavedCopy {
    /// Collects the copy at `revision` of `records`, which wait in `branch`, counting its lists in
    /// `line`.
    pub(super) async fn of(
        records: &WaitingRecords,
        revision: u64,
        branch: &Option<BranchKey>,
        line: Option<&HeldLine>,
    ) -> Result<Self, Report<CorrelatorSnapshotError>> {
        let tables = SavedTables::of(records).await?;
        let left = SavedSide::of(records, CorrelatorSide::Left, revision, branch).await;
        let right = SavedSide::of(records, CorrelatorSide::Right, revision, branch).await;
        let lists = match line {
            Some(line) => {
                let mut bytes = tables.list_bytes();
                for side in [&left, &right] {
                    bytes = bytes
                        .checked_add(slots::<MaterializedGenerationRecord>(side.records))
                        .ok_or_else(|| Report::new(CorrelatorSnapshotError::Admission))?;
                }
                Some(line.hold(bytes))
            }
            None => None,
        };
        Ok(Self {
            revision,
            incarnation: records.incarnation,
            left,
            right,
            tables,
            _lists: lists,
        })
    }

    /// The copy whole in memory, with the charge of its bytes. Everything the encoding holds beside
    /// them is drawn from `executor`, whose caller admitted the complete Quiesce working set.
    pub(super) async fn encode(
        &self,
        executor: &Executor,
    ) -> Result<(Vec<u8>, Reservation), Report<CorrelatorSnapshotError>> {
        let left = self.left.encode(executor).await?;
        let right = self.right.encode(executor).await?;
        let planned = self.tables.plan(executor).await?;
        let mut index = SectionIndex::default();
        let mut sections = Vec::with_capacity(planned.sections.len());
        for plan in planned.sections {
            nervix_primitives::task::consume_budget().await;
            let rows = plan.rows();
            let section = plan.encode(executor).await?;
            index.list(rows, &section)?;
            sections.push(section);
        }
        let header = self.header(
            &WrittenParts {
                left_bytes: left.len().arch_into(),
                right_bytes: right.len().arch_into(),
                waiting_sections: planned.waiting,
                observed_sections: planned.observed,
            },
            executor,
        )?;
        let mut parts = vec![
            (SavedPart::Header, header.as_slice()),
            (self.left.part, left.as_ref()),
            (self.right.part, right.as_ref()),
            (SavedPart::Index, index.0.as_slice()),
        ];
        for section in &sections {
            parts.push((SavedPart::Sections, section.as_ref()));
        }
        let mut length = 0_u64;
        for (_, bytes) in &parts {
            length = length
                .checked_add(bytes.len().arch_into())
                .ok_or_else(|| Report::new(CorrelatorSnapshotError::Admission))?;
        }
        let charge = executor
            .reserve(nervix_execution::DataKind::Quiesce, length)
            .await
            .change_context(CorrelatorSnapshotError::Admission)?;
        let mut buffer = BudgetedBuffer::with_limit(charge, length);
        for (part, bytes) in parts {
            buffer
                .extend_in_units(bytes)
                .await
                .change_context(CorrelatorSnapshotError::Encode { part })?;
        }
        Ok(buffer.into_parts())
    }

    /// Lays out the copy before any of it is encoded, so a save writes it through a staged file
    /// when the area has room and straight into its stored chunks otherwise.
    pub(super) async fn plan(
        &self,
        executor: &Executor,
    ) -> Result<PlannedCorrelatorCopy<'_>, Report<CorrelatorSnapshotError>> {
        let unaddressable = || Report::new(CorrelatorSnapshotError::Admission);
        let left =
            self.left
                .rows
                .plan(executor)
                .change_context(CorrelatorSnapshotError::Encode {
                    part: self.left.part,
                })?;
        let right =
            self.right
                .rows
                .plan(executor)
                .change_context(CorrelatorSnapshotError::Encode {
                    part: self.right.part,
                })?;
        let sections = self.tables.plan(executor).await?;
        let header_len: u64 = self
            .header(
                &WrittenParts {
                    left_bytes: 0,
                    right_bytes: 0,
                    waiting_sections: sections.waiting,
                    observed_sections: sections.observed,
                },
                executor,
            )?
            .len()
            .arch_into();
        let section_count: u64 = sections.sections.len().arch_into();
        let index_len = section_count
            .checked_mul(INDEX_ENTRY_BYTES)
            .ok_or_else(unaddressable)?;
        let mut late = header_len
            .checked_add(index_len)
            .ok_or_else(unaddressable)?;
        for _container in [&left, &right] {
            late = late
                .checked_add(SealedContainer::header_bytes())
                .ok_or_else(unaddressable)?;
        }
        let mut bound = late
            .checked_add(left.groups_bound())
            .ok_or_else(unaddressable)?
            .checked_add(right.groups_bound())
            .ok_or_else(unaddressable)?;
        for section in &sections.sections {
            bound = bound
                .checked_add(section.bound())
                .ok_or_else(unaddressable)?;
        }
        Ok(PlannedCorrelatorCopy {
            copy: self,
            left,
            right,
            sections,
            header_len,
            index_len,
            late,
            bound,
        })
    }

    /// The framed header of the copy whose parts are `written`.
    fn header(
        &self,
        written: &WrittenParts,
        executor: &Executor,
    ) -> Result<Vec<u8>, Report<CorrelatorSnapshotError>> {
        let uncounted = CorrelatorSnapshotError::Encode {
            part: SavedPart::Index,
        };
        let header = CopyHeader {
            revision: self.revision,
            branch: Some(BranchHeader {
                incarnation: self.incarnation,
                left: self.left.header(written.left_bytes),
                right: self.right.header(written.right_bytes),
                observed: self.tables.observed_rows().arch_into(),
                waiting_sections: u32::try_from(written.waiting_sections)
                    .change_context(uncounted)?,
                observed_sections: u32::try_from(written.observed_sections)
                    .change_context(uncounted)?,
            }),
        };
        header.framed(executor)
    }
}

/// A correlator copy laid out before any of it is encoded.
pub(super) struct PlannedCorrelatorCopy<'c> {
    copy: &'c SavedCopy,
    left: ContainerPlan,
    right: ContainerPlan,
    sections: PlannedSections,
    header_len: u64,
    index_len: u64,
    late: u64,
    bound: u64,
}

impl PlannedCorrelatorCopy<'_> {
    async fn seal_side<D: StagedDestination>(
        &self,
        side: &SavedSide,
        plan: &ContainerPlan,
        output: &mut StagedSnapshotWriter<D>,
        executor: &Executor,
    ) -> Result<u64, Report<CorrelatorSnapshotError>> {
        let unencoded = CorrelatorSnapshotError::Encode { part: side.part };
        let mut container =
            SealedContainer::start(output, self.copy.revision, self.copy.incarnation)
                .change_context(unencoded)?;
        container
            .append_planned(output, executor, &side.rows, plan.clone())
            .await
            .change_context(unencoded)?;
        container
            .finish(output, executor)
            .await
            .change_context(unencoded)
    }
}

impl LaidOutCheckpoint for PlannedCorrelatorCopy<'_> {
    type Error = CorrelatorSnapshotError;

    fn bound(&self) -> u64 {
        self.bound
    }

    fn late_bytes(&self) -> u64 {
        self.late
    }

    fn working_bytes(&self, _executor: &Executor) -> Option<u64> {
        let containers = self.left.working_bytes().max(self.right.working_bytes());
        let mut peak = self.header_len;
        for section in &self.sections.sections {
            peak = peak.max(section.working_bytes()?);
        }
        Some(containers.max(peak.checked_add(self.index_len)?))
    }

    async fn write_into<D: StagedDestination>(
        &self,
        output: &mut StagedSnapshotWriter<D>,
        executor: &Executor,
    ) -> Result<(), Report<CorrelatorSnapshotError>> {
        let header_slot = output
            .leave_slot(self.header_len)
            .change_context(CorrelatorSnapshotError::Staging)?;
        let left_bytes = self
            .seal_side(&self.copy.left, &self.left, output, executor)
            .await?;
        let right_bytes = self
            .seal_side(&self.copy.right, &self.right, output, executor)
            .await?;
        let index_slot = if self.index_len > 0 {
            Some(
                output
                    .leave_slot(self.index_len)
                    .change_context(CorrelatorSnapshotError::Staging)?,
            )
        } else {
            None
        };
        let kind = executor.working_data_kind(nervix_execution::DataKind::Quiesce);
        let index_charge = executor
            .reserve(kind, self.index_len)
            .await
            .change_context(CorrelatorSnapshotError::Admission)?;
        let capacity: usize = self.index_len.arch_into();
        let mut index = SectionIndex(Vec::with_capacity(capacity));
        for plan in &self.sections.sections {
            nervix_primitives::task::consume_budget().await;
            let rows = plan.rows();
            let section = plan.encode(executor).await?;
            index.list(rows, &section)?;
            output
                .write_chunk(section)
                .await
                .change_context(CorrelatorSnapshotError::Staging)?;
        }
        let header = self.copy.header(
            &WrittenParts {
                left_bytes,
                right_bytes,
                waiting_sections: self.sections.waiting,
                observed_sections: self.sections.observed,
            },
            executor,
        )?;
        let header = executor
            .charge_owned(
                executor.working_data_kind(nervix_execution::DataKind::Quiesce),
                header,
            )
            .await
            .change_context(CorrelatorSnapshotError::Admission)?;
        output
            .fill_slot(header_slot, header)
            .await
            .change_context(CorrelatorSnapshotError::Staging)?;
        if let Some(index_slot) = index_slot {
            let index = ChargedBytes::from_owned(index.0, index_charge);
            output
                .fill_slot(index_slot, index)
                .await
                .change_context(CorrelatorSnapshotError::Staging)?;
        }
        Ok(())
    }
}

/// A copy that is sealed already, written one bulk chunk at a time.
pub(super) struct SealedCorrelatorCopy<'a>(pub(super) &'a [u8]);

impl LaidOutCheckpoint for SealedCorrelatorCopy<'_> {
    type Error = CorrelatorSnapshotError;

    fn bound(&self) -> u64 {
        self.0.len().arch_into()
    }

    fn late_bytes(&self) -> u64 {
        0
    }

    fn working_bytes(&self, executor: &Executor) -> Option<u64> {
        Some(
            executor
                .limits()
                .bulk_chunk_bytes
                .as_u64()
                .min(self.bound()),
        )
    }

    async fn write_into<D: StagedDestination>(
        &self,
        output: &mut StagedSnapshotWriter<D>,
        executor: &Executor,
    ) -> Result<(), Report<CorrelatorSnapshotError>> {
        let chunk_bytes: usize = executor.limits().bulk_chunk_bytes.as_u64().arch_into();
        for chunk in self.0.chunks(chunk_bytes) {
            nervix_primitives::task::consume_budget().await;
            let charge = executor
                .reserve(
                    executor.working_data_kind(nervix_execution::DataKind::Quiesce),
                    chunk.len().arch_into(),
                )
                .await
                .change_context(CorrelatorSnapshotError::Admission)?;
            let chunk = copy_in_units(chunk, charge, SavedPart::Sections).await?;
            output
                .write_chunk(chunk)
                .await
                .change_context(CorrelatorSnapshotError::Staging)?;
        }
        Ok(())
    }
}

/// `bytes`, part of a stored copy, copied into memory of its own under `charge`, one cooperative
/// unit at a time.
pub(super) async fn copy_in_units(
    bytes: &[u8],
    charge: Reservation,
    part: SavedPart,
) -> Result<ChargedBytes, Report<CorrelatorSnapshotError>> {
    let mut buffer = BudgetedBuffer::with_limit(charge, bytes.len().arch_into());
    buffer
        .extend_in_units(bytes)
        .await
        .change_context(CorrelatorSnapshotError::Decode { part })?;
    Ok(ChargedBytes::from_buffer(buffer))
}

/// A stored copy whose header is read and checked, and whose content is still closed.
pub(super) struct FramedCopy<'a> {
    header: CopyHeader,
    content: &'a [u8],
}

/// One side of a stored copy: how many records it declares, and the container of their rows.
pub(super) struct SidePart<'a> {
    pub(super) records: u64,
    pub(super) container: &'a [u8],
}

/// One section of a stored copy's table: how many rows it declares, and its Arrow bytes.
pub(super) struct SectionPart<'a> {
    pub(super) rows: u32,
    pub(super) bytes: &'a [u8],
}

/// The parts of a stored copy that holds records. Together they are all of its content.
pub(super) struct CopyParts<'a> {
    pub(super) incarnation: u64,
    pub(super) left: SidePart<'a>,
    pub(super) right: SidePart<'a>,
    pub(super) waiting: Vec<SectionPart<'a>>,
    pub(super) observed: Vec<SectionPart<'a>>,
}

impl<'a> FramedCopy<'a> {
    /// Checks the frame of `payload` and decodes its header, which the node's header limit bounds.
    pub(super) fn read(
        payload: &'a [u8],
        executor: &Executor,
    ) -> Result<Self, Report<CorrelatorSnapshotError>> {
        let Some((magic, rest)) = payload.split_first_chunk() else {
            return Err(invalid(SavedIssue::Header));
        };
        if *magic != COPY_MAGIC {
            return Err(invalid(SavedIssue::Header));
        }
        let Some((length, rest)) = rest.split_first_chunk() else {
            return Err(invalid(SavedIssue::Header));
        };
        let length = u32::from_le_bytes(*length);
        if u64::from(length) > executor.limits().snapshot_header_bytes.as_u64() {
            return Err(invalid(SavedIssue::HeaderLimit));
        }
        let Some((header, content)) = rest.split_at_checked(length.arch_into()) else {
            return Err(invalid(SavedIssue::Header));
        };
        let header = decode_aligned_rkyv::<CopyHeader>(header).change_context(
            CorrelatorSnapshotError::Decode {
                part: SavedPart::Header,
            },
        )?;
        if header.branch.is_none() && !content.is_empty() {
            return Err(invalid(SavedIssue::Trailing));
        }
        Ok(Self { header, content })
    }

    /// The revision the copy was published at.
    pub(super) fn revision(&self) -> u64 {
        self.header.revision
    }

    /// The lifetime of the branch whose records the copy holds, or none when it holds none.
    pub(super) fn incarnation(&self) -> Option<u64> {
        let branch = self.header.branch.as_ref()?;
        Some(branch.incarnation)
    }

    /// Divides the content into the parts the header and the index declare, or returns none for a
    /// copy that holds no record. Only the index is read, no column is decoded, and parts that do
    /// not add up to exactly the content are refused.
    pub(super) fn parts(
        &self,
        executor: &Executor,
    ) -> Result<Option<CopyParts<'a>>, Report<CorrelatorSnapshotError>> {
        let Some(branch) = &self.header.branch else {
            return Ok(None);
        };
        let Some(records) = branch.left.records.checked_add(branch.right.records) else {
            return Err(invalid(SavedIssue::Length));
        };
        if records == 0 {
            return Err(invalid(SavedIssue::NoRecords));
        }
        let mut content = Content(self.content);
        let left = content.take_side(&branch.left)?;
        let right = content.take_side(&branch.right)?;
        let waiting_index = content.take_index(branch.waiting_sections)?;
        let observed_index = content.take_index(branch.observed_sections)?;
        let limit = executor.limits().snapshot_section_bytes.as_u64();
        let waiting = content.take_table(waiting_index, records, limit)?;
        let observed = content.take_table(observed_index, branch.observed, limit)?;
        if !content.0.is_empty() {
            return Err(invalid(SavedIssue::Trailing));
        }
        Ok(Some(CopyParts {
            incarnation: branch.incarnation,
            left,
            right,
            waiting,
            observed,
        }))
    }
}

pub(super) fn invalid(issue: SavedIssue) -> Report<CorrelatorSnapshotError> {
    Report::new(CorrelatorSnapshotError::Invalid { issue })
}

/// What is still to divide of a stored copy's content.
struct Content<'a>(&'a [u8]);

impl<'a> Content<'a> {
    fn take(&mut self, length: u64) -> Result<&'a [u8], Report<CorrelatorSnapshotError>> {
        let Ok(length) = usize::try_from(length) else {
            return Err(invalid(SavedIssue::Length));
        };
        let Some((taken, rest)) = self.0.split_at_checked(length) else {
            return Err(invalid(SavedIssue::Length));
        };
        self.0 = rest;
        Ok(taken)
    }

    fn take_side(
        &mut self,
        side: &SideHeader,
    ) -> Result<SidePart<'a>, Report<CorrelatorSnapshotError>> {
        Ok(SidePart {
            records: side.records,
            container: self.take(side.bytes)?,
        })
    }

    /// The index entries of a table of `sections` sections.
    fn take_index(&mut self, sections: u32) -> Result<&'a [u8], Report<CorrelatorSnapshotError>> {
        let Some(length) = u64::from(sections).checked_mul(INDEX_ENTRY_BYTES) else {
            return Err(invalid(SavedIssue::Length));
        };
        self.take(length)
    }

    /// The sections `index` lists, which hold `declared` rows together, none of them without a row
    /// or longer than `limit`.
    fn take_table(
        &mut self,
        index: &[u8],
        declared: u64,
        limit: u64,
    ) -> Result<Vec<SectionPart<'a>>, Report<CorrelatorSnapshotError>> {
        let (words, _) = index.as_chunks::<4>();
        let (entries, _) = words.as_chunks::<2>();
        let mut sections = Vec::with_capacity(entries.len());
        let mut held = 0_u64;
        for [rows, bytes] in entries {
            let rows = u32::from_le_bytes(*rows);
            let bytes = u32::from_le_bytes(*bytes);
            if rows == 0 || u64::from(bytes) > limit {
                return Err(invalid(SavedIssue::Section));
            }
            let Some(next) = held.checked_add(rows.into()) else {
                return Err(invalid(SavedIssue::Length));
            };
            held = next;
            sections.push(SectionPart {
                rows,
                bytes: self.take(bytes.into())?,
            });
        }
        if held != declared {
            return Err(invalid(SavedIssue::RowCount));
        }
        Ok(sections)
    }
}
