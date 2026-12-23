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
/// Non-security BLAKE3: a sealed container's digest checks its bytes against the ones described.
use blake3::Hasher;
use error_stack::{Report, ResultExt as _};
use nervix_execution::{AdmissionError, ChargedBytes, Executor, MemoryClass};
use nervix_primitives::sync::Arc;

use super::{
    EncodingCharges, IdentityTally, MaterializedGeneration, MaterializedSnapshotError,
    SealedMaterializedSnapshot, SealedSection, SealedSectionKind, SealedSnapshotDescriptor,
    container_memory::{empty_section_length, framed_header_bytes},
    materialized_container_header, section_frame,
};
use crate::runtime::snapshot_staging::{
    StagedDestination, StagedSlot, StagedSnapshotWriter, StagingReservation,
};

/// One generation's container, laid out before any of it is encoded.
#[derive(Debug, Clone)]
pub(in crate::runtime) struct ContainerPlan {
    /// The length of the column section an empty batch of the generation's schema encodes to.
    framing: u64,
    groups: Vec<Range<usize>>,
    /// The most bytes the groups take, each section behind its frame.
    groups_bound: u64,
    /// The most bytes the whole container takes.
    bound: u64,
}

impl ContainerPlan {
    /// The most bytes the container takes, which is the room its file needs.
    pub(in crate::runtime) fn bound(&self) -> u64 {
        self.bound
    }

    /// The most bytes the groups add to a container that takes them behind other groups.
    pub(in crate::runtime) fn groups_bound(&self) -> u64 {
        self.groups_bound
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
            bound,
        })
    }

    fn descriptor_of(&self, length: u64, digest: [u8; 32]) -> SealedSnapshotDescriptor {
        SealedSnapshotDescriptor {
            length,
            digest,
            lineage: nervix_models::CheckpointLineage::new(0),
            revision: self.revision,
            fence: self.fence,
            branch_generation: self.branch_generation,
        }
    }

    /// Seals this generation into one container on disk, laid out as `plan` says, in `room`, which
    /// covers the plan's bound.
    ///
    /// The encoding runs behind the data-path semaphore and holds no mutation lock, so updates and
    /// deletions continue against the live state while this immutable generation is written out. It
    /// needs no more room than it was given, so it ends by itself.
    pub(in crate::runtime) async fn seal_into(
        &self,
        room: StagingReservation,
        plan: ContainerPlan,
        executor: &Executor,
    ) -> Result<SealedMaterializedSnapshot, Report<MaterializedSnapshotError>> {
        let mut parts = ContainerParts::new(self.clone(), plan);
        let mut file = room
            .open()
            .await
            .change_context(MaterializedSnapshotError::Execution)?;
        while let Some(part) = parts.next(executor).await? {
            nervix_primitives::task::consume_budget().await;
            file.write_chunk(part)
                .await
                .change_context(MaterializedSnapshotError::Execution)?;
        }
        let artifact = file
            .finish_written(executor)
            .await
            .change_context(MaterializedSnapshotError::Execution)?;
        Ok(SealedMaterializedSnapshot {
            descriptor: self.descriptor_of(artifact.length(), artifact.digest()),
            artifact: Arc::new(artifact),
        })
    }

    /// Encodes this generation's container once without keeping it, for the exact length and digest
    /// every later encoding of the same generation has too.
    /// Non-security BLAKE3: checksums the container this node will send.
    pub(in crate::runtime) async fn measure(
        &self,
        plan: ContainerPlan,
        executor: &Executor,
    ) -> Result<SealedSnapshotDescriptor, Report<MaterializedSnapshotError>> {
        let unit: usize = nervix_execution::COOPERATIVE_UNIT_BYTES.arch_into();
        let mut parts = ContainerParts::new(self.clone(), plan);
        let mut digest = Hasher::new();
        while let Some(part) = parts.next(executor).await? {
            nervix_primitives::task::consume_budget().await;
            for piece in part.chunks(unit) {
                digest.update(piece);
                nervix_execution::yield_unit().await;
            }
        }
        Ok(self.descriptor_of(digest.count(), *digest.finalize().as_bytes()))
    }

    /// Encodes this generation's container whole in memory, for a caller that does without the room
    /// of a file, or answers nothing when the bulk class can never hold the encoding.
    ///
    /// The encoding holds every section it built while it builds the next one, so it takes its whole
    /// working set as one share of the class, which it waits for while holding nothing: its sections
    /// and the container that copies them are about three times what the container takes. A
    /// generation that needs more gives everything back and is encoded again within the share it
    /// needed.
    pub(in crate::runtime) async fn encode_whole(
        &self,
        plan: &ContainerPlan,
        executor: &Executor,
    ) -> Result<Option<Vec<u8>>, Report<MaterializedSnapshotError>> {
        let capacity = executor.memory(MemoryClass::Bulk).capacity_bytes;
        let mut share = capacity;
        if let Some(tripled) = plan.bound.checked_mul(3) {
            share = tripled.min(capacity);
        }
        let encoded = executor
            .within_allowance(MemoryClass::Bulk, share, |bulk| async move {
                let container = self.encode_resident_container(&bulk).await?;
                Ok(container.bytes.to_vec())
            })
            .await;
        match encoded {
            Ok(encoded) => encoded.map(Some),
            Err(refusal) => match refusal.current_context() {
                AdmissionError::ExceedsBudget { .. } => Ok(None),
                _ => Err(refusal.change_context(MaterializedSnapshotError::Admission)),
            },
        }
    }

    /// Seals this generation into a file, waiting for its room, as a test needs one.
    #[cfg(test)]
    pub(in crate::runtime) async fn seal(
        &self,
        executor: &Executor,
        staging: &crate::runtime::snapshot_staging::SnapshotStaging,
    ) -> Result<SealedMaterializedSnapshot, Report<MaterializedSnapshotError>> {
        let plan = self.plan(executor)?;
        let room = staging
            .reserve(plan.bound())
            .await
            .change_context(MaterializedSnapshotError::Execution)?;
        self.seal_into(room, plan, executor).await
    }
}

/// The parts of one generation's container, each encoded when it is asked for: the header, then
/// every group's identity record and Arrow section, each behind its frame.
///
/// One section exists at a time, under the bulk charge its receiver gives back, so a container of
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
    pub(in crate::runtime) fn new(generation: MaterializedGeneration, plan: ContainerPlan) -> Self {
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
                    .seal_columns_with(
                        executor,
                        group,
                        self.plan.framing,
                        &mut EncodingCharges::Pools,
                    )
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

    async fn header(
        &self,
        executor: &Executor,
    ) -> Result<ChargedBytes, Report<MaterializedSnapshotError>> {
        let header = materialized_container_header(
            self.generation.revision,
            self.generation.fence,
            self.generation.branch_generation,
            self.generation.records.len().arch_into(),
            self.plan.group_count()?,
        )?;
        executor
            .charge_owned(MemoryClass::Bulk, header)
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
        executor.charge_nothing(MemoryClass::Bulk),
    ))
}

/// One sealed container under assembly in an output that may hold more around it.
///
/// Each group's identity record and Arrow section are written as soon as they are encoded, so their
/// bulk charge ends there and the container never exists whole in memory. The header, which counts
/// every record and group, fills the slot left for it ahead of the groups.
#[derive(Debug)]
pub(in crate::runtime) struct SealedContainer {
    revision: u64,
    fence: u64,
    branch_generation: u64,
    records: u64,
    groups: u32,
    /// Where the container starts in its output.
    start: u64,
    header: StagedSlot,
}

impl SealedContainer {
    /// What a container takes before it holds a group.
    pub(in crate::runtime) fn header_bytes() -> u64 {
        framed_header_bytes()
    }

    /// Starts a container behind what `output` holds so far.
    pub(in crate::runtime) fn start<D: StagedDestination>(
        output: &mut StagedSnapshotWriter<D>,
        revision: u64,
        fence: u64,
        branch_generation: u64,
    ) -> Result<Self, Report<MaterializedSnapshotError>> {
        let start = output.written();
        let header = output
            .leave_slot(framed_header_bytes())
            .change_context(MaterializedSnapshotError::Execution)?;
        Ok(Self {
            revision,
            fence,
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
        let mut parts = ContainerParts::groups_of(generation.clone(), plan);
        while let Some(part) = parts.next(executor).await? {
            nervix_primitives::task::consume_budget().await;
            output
                .write_chunk(part)
                .await
                .change_context(MaterializedSnapshotError::Execution)?;
        }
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
        let columns = SealedSection {
            kind: SealedSectionKind::RecordColumns,
            bytes: columns,
        };
        for section in [identities, columns] {
            let frame = charged_frame(executor, &section)?;
            for part in [frame, section.bytes] {
                output
                    .write_chunk(part)
                    .await
                    .change_context(MaterializedSnapshotError::Execution)?;
            }
        }
        self.count(records, 1)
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
    pub(in crate::runtime) async fn finish<D: StagedDestination>(
        self,
        output: &mut StagedSnapshotWriter<D>,
        executor: &Executor,
    ) -> Result<u64, Report<MaterializedSnapshotError>> {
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
