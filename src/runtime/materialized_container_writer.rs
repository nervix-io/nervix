//! A sealed container written in order: one generation encoded part by part, and a container that
//! a window checkpoint or a restored relay assembles from groups as they come.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** How much a generation's container takes before any of it is encoded, the order its
//!   parts are encoded in, and the header a container under assembly writes last.
//! - **Depends on.** How a snapshot seals one group and frames a section, the bounds its container
//!   memory works out, and the staged writer the parts land in.
//! - **Must not know.** Who reads the container, or whether its parts become a file, a stream to
//!   another node or only a count.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::ops::Range;

use arch_into::ArchInto as _;
use error_stack::{Report, ResultExt as _};
use nervix_execution::{ChargedBytes, DataKind, Executor, Reservation};
use nervix_models::{RemoteBranchKey, RemoteRuntimeRecordMetadata};
use nervix_primitives::sync::Arc;

use super::{
    IdentityTally, MaterializedGeneration, MaterializedSnapshotError, SealedMaterializedSnapshot,
    SealedSection, SealedSectionKind, SealedSnapshotDescriptor,
    container_memory::{empty_section_length, framed_header_bytes},
    materialized_container_header, materialized_identity_section, section_frame,
};
use crate::runtime::snapshot_staging::{
    Measuring, StagedDestination, StagedSlot, StagedSnapshotWriter, StagingReservation,
};

/// One generation's container, laid out before any of it is encoded.
#[derive(Debug, Clone)]
pub(in crate::runtime) struct ContainerPlan {
    /// The length of the column section an empty batch of the generation's schema encodes to.
    framing: u64,
    groups: Vec<Range<usize>>,
    /// The most bytes the groups take, each section behind its frame.
    groups_bound: u64,
    /// The largest simultaneous memory charge of one group's encoding.
    working: u64,
    /// The most bytes the whole container takes.
    bound: u64,
}

impl ContainerPlan {
    /// The most bytes the container takes.
    pub(in crate::runtime) fn bound(&self) -> u64 {
        self.bound
    }

    /// The most bytes the groups add to a container that takes them behind other groups.
    pub(in crate::runtime) fn groups_bound(&self) -> u64 {
        self.groups_bound
    }

    /// The largest job which writes a section or the container header.
    pub(in crate::runtime) fn working_bytes(&self) -> u64 {
        self.working.max(framed_header_bytes())
    }

    fn group_count(&self) -> Result<u32, Report<MaterializedSnapshotError>> {
        u32::try_from(self.groups.len())
            .map_err(|_| MaterializedSnapshotError::encoding("too many snapshot groups"))
    }
}

impl MaterializedGeneration {
    /// Lays out this generation's container: its groups, by the bound of the sections each seals
    /// into, and the most bytes they take together. Nothing is encoded.
    pub(in crate::runtime) fn plan(
        &self,
        executor: &Executor,
    ) -> Result<ContainerPlan, Report<MaterializedSnapshotError>> {
        let framing = empty_section_length(&self.schema)?;
        let grouped = self.groups(executor, framing)?;
        let bound = framed_header_bytes()
            .checked_add(grouped.framed)
            .ok_or_else(|| Report::new(MaterializedSnapshotError::Admission))?;
        Ok(ContainerPlan {
            framing,
            groups: grouped.groups,
            groups_bound: grouped.framed,
            working: grouped.working,
            bound,
        })
    }

    fn descriptor_of(&self, length: u64, digest: [u8; 32]) -> SealedSnapshotDescriptor {
        SealedSnapshotDescriptor {
            length,
            digest,
            lineage: nervix_models::CheckpointLineage::new(0),
            revision: self.revision,
            branch_generation: self.branch_generation,
        }
    }

    /// Seals this generation into a file, waiting for its room, as a test needs one.
    #[cfg(test)]
    pub(in crate::runtime) async fn seal(
        &self,
        executor: &Executor,
        staging: &crate::runtime::snapshot_staging::SnapshotStaging,
    ) -> Result<SealedMaterializedSnapshot, Report<MaterializedSnapshotError>> {
        let laid_out = LaidOutGeneration::of(self.clone(), executor)?;
        let room = staging
            .reserve(laid_out.bound())
            .await
            .change_context(MaterializedSnapshotError::Execution)?;
        laid_out.seal_into(room, executor).await
    }
}

/// One generation with its container laid out, which is the same bytes each time it is encoded.
///
/// The encoding runs behind the data-path semaphore and holds no mutation lock, so updates and
/// deletions continue against the live state while this immutable generation is written out.
#[derive(Debug, Clone)]
pub(in crate::runtime) struct LaidOutGeneration {
    generation: MaterializedGeneration,
    plan: ContainerPlan,
}

impl LaidOutGeneration {
    /// Lays out the container of `generation`. Nothing is encoded.
    pub(in crate::runtime) fn of(
        generation: MaterializedGeneration,
        executor: &Executor,
    ) -> Result<Self, Report<MaterializedSnapshotError>> {
        let plan = generation.plan(executor)?;
        Ok(Self { generation, plan })
    }

    pub(in crate::runtime) fn generation(&self) -> &MaterializedGeneration {
        &self.generation
    }

    /// The most bytes the container takes, which is the room its file needs.
    pub(in crate::runtime) fn bound(&self) -> u64 {
        self.plan.bound()
    }

    pub(in crate::runtime) fn working_bytes(&self) -> u64 {
        self.plan.working_bytes()
    }

    /// Every part of the container, each encoded when it is asked for.
    pub(in crate::runtime) fn parts(&self) -> ContainerParts {
        ContainerParts::new(self.generation.clone(), self.plan.clone())
    }

    /// Seals the container into a file in `room`, which covers its bound. It needs no more room
    /// than it was given, so it ends by itself.
    pub(in crate::runtime) async fn seal_into(
        &self,
        room: StagingReservation,
        executor: &Executor,
    ) -> Result<SealedMaterializedSnapshot, Report<MaterializedSnapshotError>> {
        let mut file = room
            .open()
            .await
            .change_context(MaterializedSnapshotError::Execution)?;
        self.parts().write_into(&mut file, executor).await?;
        let artifact = file
            .finish_written(executor)
            .await
            .change_context(MaterializedSnapshotError::Execution)?;
        Ok(SealedMaterializedSnapshot {
            descriptor: self
                .generation
                .descriptor_of(artifact.length(), artifact.digest()),
            artifact: Arc::new(artifact),
        })
    }

    /// Encodes the container once without keeping it, for the exact length and digest every other
    /// encoding of it has too.
    pub(in crate::runtime) async fn measure(
        &self,
        executor: &Executor,
    ) -> Result<SealedSnapshotDescriptor, Report<MaterializedSnapshotError>> {
        let mut output = StagedSnapshotWriter::in_order(Measuring::new(executor), Arc::default());
        self.parts().write_into(&mut output, executor).await?;
        let measured = output
            .finish_written(executor)
            .await
            .change_context(MaterializedSnapshotError::Execution)?;
        Ok(self
            .generation
            .descriptor_of(measured.length, measured.digest))
    }
}

/// The parts of one generation's container, each encoded when it is asked for: the header, then
/// every group's identity record and Arrow section, each behind its frame.
///
/// One section exists at a time, under the charge its receiver gives back, so a container of
/// any length takes the memory of one group. The same generation and plan always make the same
/// parts.
#[derive(Debug)]
pub(in crate::runtime) struct ContainerParts {
    generation: MaterializedGeneration,
    plan: ContainerPlan,
    next: NextPart,
    /// The section whose frame was handed out last.
    behind_frame: Option<ChargedBytes>,
}

/// What a container's next part is.
#[derive(Debug, Clone, Copy)]
enum NextPart {
    Header,
    /// The identity record of the group at this place, or the end behind the last group.
    Identities(usize),
    /// The Arrow section of the group at this place.
    Columns(usize),
}

impl ContainerParts {
    /// Every part of the container of `generation`, laid out as `plan` says.
    fn new(generation: MaterializedGeneration, plan: ContainerPlan) -> Self {
        Self {
            generation,
            plan,
            next: NextPart::Header,
            behind_frame: None,
        }
    }

    /// The groups of `generation` alone, for a container that already has its header.
    fn groups_of(generation: MaterializedGeneration, plan: ContainerPlan) -> Self {
        Self {
            next: NextPart::Identities(0),
            ..Self::new(generation, plan)
        }
    }

    /// The next part, which is never empty, or nothing behind the last one.
    pub(in crate::runtime) async fn next(
        &mut self,
        executor: &Executor,
    ) -> Result<Option<ChargedBytes>, Report<MaterializedSnapshotError>> {
        if let Some(section) = self.behind_frame.take() {
            return Ok(Some(section));
        }
        let section = match self.next {
            NextPart::Header => {
                let header = self.header(executor).await?;
                self.next = NextPart::Identities(0);
                return Ok(Some(header));
            }
            NextPart::Identities(place) => {
                let Some(group) = self.plan.groups.get(place) else {
                    return Ok(None);
                };
                let section = self.generation.seal_identities(executor, group).await?;
                self.next = NextPart::Columns(place);
                section
            }
            NextPart::Columns(place) => {
                let Some(group) = self.plan.groups.get(place) else {
                    return Ok(None);
                };
                let section = self
                    .generation
                    .seal_framed_columns(executor, group, self.plan.framing)
                    .await?;
                let following = place.checked_add(1).ok_or_else(|| {
                    MaterializedSnapshotError::encoding("too many snapshot groups")
                })?;
                self.next = NextPart::Identities(following);
                section
            }
        };
        let frame = charged_frame(executor, &section)?;
        self.behind_frame = Some(section.bytes);
        Ok(Some(frame))
    }

    /// Writes every part behind what `output` holds so far.
    pub(in crate::runtime) async fn write_into<D: StagedDestination>(
        mut self,
        output: &mut StagedSnapshotWriter<D>,
        executor: &Executor,
    ) -> Result<(), Report<MaterializedSnapshotError>> {
        while let Some(part) = self.next(executor).await? {
            nervix_primitives::task::consume_budget().await;
            output
                .write_chunk(part)
                .await
                .change_context(MaterializedSnapshotError::Execution)?;
        }
        Ok(())
    }

    async fn header(
        &self,
        executor: &Executor,
    ) -> Result<ChargedBytes, Report<MaterializedSnapshotError>> {
        let header = materialized_container_header(
            self.generation.revision,
            self.generation.branch_generation,
            self.generation.records.len().arch_into(),
            self.plan.group_count()?,
        )?;
        executor
            .charge_owned(executor.working_data_kind(DataKind::Quiesce), header)
            .await
            .change_context(MaterializedSnapshotError::Admission)
    }
}

/// The frame that names a section's kind and length. A frame is five bytes and takes no charge of
/// its own: a wait for one would hold its section's charge while it waited.
fn charged_frame(
    executor: &Executor,
    section: &SealedSection,
) -> Result<ChargedBytes, Report<MaterializedSnapshotError>> {
    let frame = section_frame(section.kind, section.bytes.len())?;
    Ok(ChargedBytes::from_owned(
        frame,
        executor.charge_nothing(executor.working_data_kind(DataKind::Quiesce)),
    ))
}

/// One sealed container under assembly in an output that may hold more around it.
///
/// Each group's identity record and Arrow section are written as soon as they are encoded, so their
/// bulk charge ends there and the container never exists whole in memory. The header, which counts
/// every record and group, fills the slot left for it ahead of the groups.
#[derive(Debug)]
pub(crate) struct SealedContainer {
    revision: u64,
    branch_generation: u64,
    records: u64,
    groups: u32,
    /// Where the container starts in its output.
    start: u64,
    header: StagedSlot,
}

/// One group's identity record in the form a container holds it, and how many records it names.
#[derive(Debug)]
pub(crate) struct IdentitySection {
    records: usize,
    bytes: ChargedBytes,
}

/// The next group of a container, whose identity record is written and whose columns are not.
#[derive(Debug)]
pub(crate) struct SealedIdentities {
    records: usize,
}

impl IdentitySection {
    /// Encodes `identities`, which are in the order of the group's rows, under `charge`, which the
    /// section keeps.
    pub(crate) fn encode(
        identities: Vec<(RemoteBranchKey, RemoteRuntimeRecordMetadata)>,
        charge: Reservation,
    ) -> Result<Self, Report<MaterializedSnapshotError>> {
        let records = identities.len();
        let bytes = materialized_identity_section(identities)?;
        Ok(Self {
            records,
            bytes: ChargedBytes::from_owned(bytes, charge),
        })
    }
}

impl SealedContainer {
    /// What a container takes before it holds a group.
    pub(crate) fn header_bytes() -> u64 {
        framed_header_bytes()
    }

    /// Starts a container behind what `output` holds so far.
    pub(crate) fn start<D: StagedDestination>(
        output: &mut StagedSnapshotWriter<D>,
        revision: u64,
        branch_generation: u64,
    ) -> Result<Self, Report<MaterializedSnapshotError>> {
        let start = output.written();
        let header = output
            .leave_slot(framed_header_bytes())
            .change_context(MaterializedSnapshotError::Execution)?;
        Ok(Self {
            revision,
            branch_generation,
            records: 0,
            groups: 0,
            start,
            header,
        })
    }

    /// Writes every bounded group of `generation`, laid out as `plan` says, behind the groups
    /// already written.
    pub(in crate::runtime) async fn append_planned<D: StagedDestination>(
        &mut self,
        output: &mut StagedSnapshotWriter<D>,
        executor: &Executor,
        generation: &MaterializedGeneration,
        plan: ContainerPlan,
    ) -> Result<(), Report<MaterializedSnapshotError>> {
        let records = generation.records.len();
        let groups = plan.group_count()?;
        ContainerParts::groups_of(generation.clone(), plan)
            .write_into(output, executor)
            .await?;
        self.count(records, groups)
    }

    /// Writes the records of `generation`, whose Arrow columns `columns` already holds as one
    /// section of the generation's schema, such as a group read from an archive.
    ///
    /// The records stay one group, with `columns` as its section, when their identities fit one
    /// identity record and `columns` fits one section. Otherwise they are sealed in bounded groups
    /// of their own, whose columns are projected again.
    pub(in crate::runtime) async fn append_encoded<D: StagedDestination>(
        &mut self,
        output: &mut StagedSnapshotWriter<D>,
        executor: &Executor,
        generation: &MaterializedGeneration,
        columns: ChargedBytes,
    ) -> Result<(), Report<MaterializedSnapshotError>> {
        let records = generation.records.len();
        if records == 0 {
            return Ok(());
        }
        if !generation.is_one_group(executor, &columns) {
            let plan = generation.plan(executor)?;
            return self
                .append_planned(output, executor, generation, plan)
                .await;
        }
        let identities = generation.seal_identities(executor, &(0..records)).await?;
        Self::write_section(output, executor, identities).await?;
        self.append_columns(output, executor, SealedIdentities { records }, columns)
            .await
    }

    /// Writes the identity record of the next group. [`Self::append_columns`] completes the group.
    pub(crate) async fn append_identities<D: StagedDestination>(
        &mut self,
        output: &mut StagedSnapshotWriter<D>,
        identities: IdentitySection,
    ) -> Result<SealedIdentities, Report<MaterializedSnapshotError>> {
        let IdentitySection { records, bytes } = identities;
        output
            .write_chunk(bytes)
            .await
            .change_context(MaterializedSnapshotError::Execution)?;
        Ok(SealedIdentities { records })
    }

    /// Writes `columns`, the Arrow section of the records whose identities were written last.
    pub(crate) async fn append_columns<D: StagedDestination>(
        &mut self,
        output: &mut StagedSnapshotWriter<D>,
        executor: &Executor,
        identities: SealedIdentities,
        columns: ChargedBytes,
    ) -> Result<(), Report<MaterializedSnapshotError>> {
        let columns = SealedSection {
            kind: SealedSectionKind::RecordColumns,
            bytes: columns,
        };
        Self::write_section(output, executor, columns).await?;
        self.count(identities.records, 1)
    }

    /// Writes `section` behind the frame that names it.
    async fn write_section<D: StagedDestination>(
        output: &mut StagedSnapshotWriter<D>,
        executor: &Executor,
        section: SealedSection,
    ) -> Result<(), Report<MaterializedSnapshotError>> {
        let frame = charged_frame(executor, &section)?;
        for part in [frame, section.bytes] {
            output
                .write_chunk(part)
                .await
                .change_context(MaterializedSnapshotError::Execution)?;
        }
        Ok(())
    }

    fn count(
        &mut self,
        records: usize,
        groups: u32,
    ) -> Result<(), Report<MaterializedSnapshotError>> {
        self.records = self
            .records
            .checked_add(records.arch_into())
            .ok_or_else(|| {
                MaterializedSnapshotError::encoding("the snapshot record count is unaddressable")
            })?;
        self.groups = self
            .groups
            .checked_add(groups)
            .ok_or_else(|| MaterializedSnapshotError::encoding("too many snapshot groups"))?;
        Ok(())
    }

    /// Writes the header ahead of the groups, and answers how many bytes the container takes.
    pub(crate) async fn finish<D: StagedDestination>(
        self,
        output: &mut StagedSnapshotWriter<D>,
        executor: &Executor,
    ) -> Result<u64, Report<MaterializedSnapshotError>> {
        let header = materialized_container_header(
            self.revision,
            self.branch_generation,
            self.records,
            self.groups,
        )?;
        let header = executor
            .charge_owned(executor.working_data_kind(DataKind::Quiesce), header)
            .await
            .change_context(MaterializedSnapshotError::Admission)?;
        output
            .fill_slot(self.header, header)
            .await
            .change_context(MaterializedSnapshotError::Execution)?;
        output
            .written()
            .checked_sub(self.start)
            .ok_or_else(|| MaterializedSnapshotError::encoding("the container was taken back"))
    }
}

impl MaterializedGeneration {
    /// Whether these records, whose columns are `columns`, stay one group: their identities fit one
    /// identity record and `columns` fits one section.
    fn is_one_group(&self, executor: &Executor, columns: &ChargedBytes) -> bool {
        let columns: u64 = columns.len().arch_into();
        if columns > executor.limits().snapshot_section_bytes.as_u64() {
            return false;
        }
        let mut identities = IdentityTally::default();
        for record in self.records.iter() {
            // A count that does not fit a u64 is past every limit there is.
            if identities.add(&record.branch).is_err() {
                return false;
            }
        }
        match identities.section() {
            Ok(section) => section <= executor.limits().snapshot_record_bytes.as_u64(),
            Err(_) => false,
        }
    }
}
