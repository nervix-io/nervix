//! Selects the state of each moving key from a paused cut's immutable archive sections.
//!
//! Layer: control plane.
//! - **Owns.** Selecting between copies of archived state and keeping its companion sections.
//! - **Depends on.** The cut's committed placement, typed archive records and staging.
//! - **Must not know.** Live branch tables or the order in which owners captured their shares.

#![cfg_attr(
    nervix_lint,
    nervix::layer(control_plane, reason = "assembles the archive after the paused cut")
)]

mod lifecycles;
mod materialized;

use std::collections::BTreeMap;

use error_stack::{Report, ResultExt as _};
use meticulous::ResultExt as _;
use nervix_backup::{
    ArchiveRecord, DeduplicatorStateDescriptor, InferencerStateDescriptor, MAX_RECORD_BYTES,
    RecordKind, SectionContent, SectionDigest, SectionPath, StateField, WasmStateDescriptor,
    WindowStateDescriptor,
};
use nervix_execution::{ChargedBytes, CpuForm, CpuSemaphore, DataKind, Executor, Reservation};
use nervix_models::{
    BranchKeyFields, BranchKeyFingerprint, InheritedPartitionOrigin, ModelKind, ModelName, NodeRef,
    ParametrizerPartitionEpoch, PlacedNode, ScheduledDomain, Unit,
};

use super::{BackupError, MeasuredSection, SectionSource};
use crate::{
    application::{restore::partitions::holder_rank, session_service::SessionServiceImpl},
    runtime::{BranchKey, StagedAssemblyReader, StagedVolumeWriter},
};

type Result<T> = error_stack::Result<T, BackupError>;

/// Each edit names a section of the original inventory. An empty replacement drops that
/// section. Readers see the original inventory throughout selection, including when the only
/// copy of a key was captured from a former partition.
type SectionEdits = BTreeMap<SectionPath, Option<MeasuredSection>>;

pub(super) async fn keep_one_copy(
    service: &SessionServiceImpl,
    scheduled: &ScheduledDomain,
    volume: &mut StagedVolumeWriter,
    captured: Vec<MeasuredSection>,
) -> Result<Vec<MeasuredSection>> {
    if !scheduled
        .schedule
        .partition_epochs
        .values()
        .any(|epoch| epoch.transition.is_some())
    {
        return Ok(captured);
    }
    let mut sections = BTreeMap::new();
    for section in captured {
        nervix_primitives::task::consume_budget().await;
        if sections
            .insert(section.entry.path.clone(), section)
            .is_some()
        {
            return Err(Report::new(BackupError::Encoding));
        }
    }
    let mut selection = PartitionCopies {
        service,
        scheduled,
        volume,
        sections: &sections,
    };
    let mut edits = SectionEdits::new();
    selection.branch_states(&mut edits).await?;
    selection.lifecycles(&mut edits).await?;
    selection.materialized(&mut edits).await?;
    // Remove old names first. A shortened materialized generation can move an unchanged
    // group into a slot left empty by an earlier group.
    for path in edits.keys() {
        sections.remove(path);
    }
    for section in edits.into_values().flatten() {
        if sections
            .insert(section.entry.path.clone(), section)
            .is_some()
        {
            return Err(Report::new(BackupError::Encoding));
        }
    }
    Ok(sections.into_values().collect())
}

struct PartitionCopies<'a> {
    service: &'a SessionServiceImpl,
    scheduled: &'a ScheduledDomain,
    volume: &'a mut StagedVolumeWriter,
    sections: &'a BTreeMap<SectionPath, MeasuredSection>,
}

impl<'a> PartitionCopies<'a> {
    fn executor(&self) -> &Executor {
        self.service.inner.runtime.executor()
    }

    fn transitioning(&self, node: PlacedNode<'_>) -> Option<&'a ParametrizerPartitionEpoch> {
        let parametrizer = node.node.partition_parametrizer()?;
        let epoch = self.scheduled.schedule.partition_epochs.get(parametrizer)?;
        epoch.transition.as_ref()?;
        Some(epoch)
    }

    fn require(&self, path: &SectionPath) -> Result<&MeasuredSection> {
        self.sections
            .get(path)
            .ok_or_else(|| Report::new(BackupError::Encoding))
    }

    fn length(&self, path: &SectionPath) -> Result<u64> {
        Ok(self.require(path)?.entry.length)
    }

    async fn read(
        &mut self,
        path: &SectionPath,
        limit: u64,
        executor: &Executor,
    ) -> Result<ChargedBytes> {
        let section = self
            .sections
            .get(path)
            .ok_or_else(|| Report::new(BackupError::Encoding))?;
        let length = section.entry.length;
        if length > limit {
            return Err(Report::new(BackupError::Encoding));
        }
        let digest = section.entry.digest;
        let bytes = match &section.source {
            SectionSource::Captured(placed) => {
                let mut reader = StagedAssemblyReader::of_part(
                    placed.volume.clone(),
                    placed.part,
                    executor,
                    DataKind::Source,
                );
                let Some(bytes) = reader
                    .next_chunk(length)
                    .await
                    .change_context(BackupError::Staging)?
                else {
                    return Err(Report::new(BackupError::Staging));
                };
                if u64::try_from(bytes.len()).change_context(BackupError::Staging)? != length {
                    return Err(Report::new(BackupError::Staging));
                }
                bytes
            }
            SectionSource::Received(part) => self
                .volume
                .read_part(*part, executor)
                .await
                .change_context(BackupError::Staging)?,
            _ => return Err(Report::new(BackupError::Encoding)),
        };
        let (bytes, charge) = bytes
            .try_into_parts()
            .verified("a staged part read returns its newly owned bytes and charge");
        executor
            .run(
                CpuForm::BySize(CpuSemaphore::Control),
                charge,
                move |charge, cancellation| {
                    cancellation.check().change_context(BackupError::Staging)?;
                    // This data digest verifies the bytes already staged for this section.
                    let mut digester = nervix_backup::SectionDigester::new();
                    digester.update(&bytes);
                    if digester.finish() != digest {
                        return Err(Report::new(
                            crate::runtime::SnapshotStagingError::DigestMismatch,
                        )
                        .change_context(BackupError::Staging));
                    }
                    Ok(ChargedBytes::from_owned(bytes, charge))
                },
            )
            .await
            .change_context(BackupError::Staging)?
    }

    /// Keeps the charge of the decoded record until its consumer releases it. Work admitting
    /// more than one record takes its working set before reading the first one.
    async fn record<R: ArchiveRecord + Send + 'static>(
        &mut self,
        path: &SectionPath,
        limit: u64,
        executor: &Executor,
    ) -> Result<(R, Reservation)> {
        let length = self.length(path)?;
        if length > limit || self.require(path)?.entry.content != SectionContent::Record(R::KIND) {
            return Err(Report::new(BackupError::Encoding));
        }
        let kind = executor.working_data_kind(DataKind::Source);
        let decoded_bytes = length
            .checked_mul(4)
            .ok_or_else(|| Report::new(BackupError::Encoding))?;
        let charge = executor
            .reserve(kind, decoded_bytes)
            .await
            .change_context(BackupError::Staging)?;
        let bytes = self.read(path, limit, executor).await?;
        let path = path.clone();
        executor
            .run(
                CpuForm::BySize(CpuSemaphore::Control),
                charge,
                move |charge, cancellation| {
                    cancellation.check().change_context(BackupError::Staging)?;
                    R::decode(path.as_str(), &bytes)
                        .map(|record| (record, charge))
                        .change_context(BackupError::Encoding)
                },
            )
            .await
            .change_context(BackupError::Staging)?
    }

    async fn write_record<R: ArchiveRecord + Send + 'static>(
        &mut self,
        destination: SectionPath,
        record: R,
        charge: Reservation,
    ) -> Result<MeasuredSection> {
        let bytes = self
            .executor()
            .run(
                CpuForm::BySize(CpuSemaphore::Control),
                charge,
                move |charge, cancellation| {
                    cancellation.check().change_context(BackupError::Staging)?;
                    let bytes = record.encode().change_context(BackupError::Encoding)?;
                    Ok::<_, Report<BackupError>>(ChargedBytes::from_owned(bytes, charge))
                },
            )
            .await
            .change_context(BackupError::Staging)??;
        self.write(destination, SectionContent::Record(R::KIND), bytes)
            .await
    }

    async fn write(
        &mut self,
        path: SectionPath,
        content: SectionContent,
        bytes: ChargedBytes,
    ) -> Result<MeasuredSection> {
        let part = self
            .volume
            .append(bytes)
            .await
            .map_err(|error| self.service.staging_failure(error, BackupError::Staging))?;
        Ok(MeasuredSection {
            entry: nervix_backup::SectionEntry {
                path,
                content,
                length: part.length,
                digest: SectionDigest::from_bytes(part.digest),
            },
            domain: Some(self.scheduled.domain().clone()),
            source: SectionSource::Received(part),
        })
    }

    fn ambiguous(&self, entity: &ModelName) -> Report<BackupError> {
        Report::new(BackupError::AmbiguousPartitionCopy {
            domain: self.scheduled.domain().clone(),
            entity: entity.clone(),
        })
    }
}

/// Two layouts which both hash direct keys can share a captured key only between the old and
/// new units its seed reaches. Inherited keys can arrive with a different external coordinate.
fn may_share(epoch: &ParametrizerPartitionEpoch, left: Unit, right: Unit) -> bool {
    let Some(transition) = &epoch.transition else {
        return false;
    };
    let old = transition.previous;
    let new = epoch.partitions;
    left != right
        && (old.is_inherited()
            || new.is_inherited()
            || (old.schedules(left) && new.schedules(right) && old.may_move(left, new, right))
            || (old.schedules(right) && new.schedules(left) && old.may_move(right, new, left)))
}

fn key_of(fields: &BranchKeyFields<StateField>) -> Result<BranchKey> {
    let remote = fields.clone().map_fields(StateField::into_remote);
    BranchKey::from_remote_key(remote)
        .change_context(BackupError::Encoding)?
        .ok_or_else(|| Report::new(BackupError::Encoding))
}

/// A descriptor and the data that belongs to it. The archive identifies companions using the
/// typed descriptor, independently of how the inventory happens to be ordered.
#[derive(Clone, Copy)]
enum BranchPayload {
    Guest,
    Tensors,
    Deduplicator(u32),
    Window(u32),
}

struct BranchCopy {
    entity: ModelName,
    unit: Unit,
    key: BranchKeyFingerprint,
    origin: Option<InheritedPartitionOrigin>,
    payload: BranchPayload,
}

impl BranchPayload {
    fn kind(self) -> ModelKind {
        match self {
            Self::Guest => ModelKind::WasmProcessor,
            Self::Tensors => ModelKind::Inferencer,
            Self::Deduplicator(_) => ModelKind::Deduplicator,
            Self::Window(_) => ModelKind::WindowProcessor,
        }
    }
}

impl BranchCopy {
    fn descriptor(&self, domain: &nervix_models::DomainName, unit: Unit) -> SectionPath {
        let key = Some(&self.key);
        let entity = &self.entity;
        match self.payload {
            BranchPayload::Guest => SectionPath::wasm_state_descriptor(domain, entity, unit, key),
            BranchPayload::Tensors => SectionPath::inferencer_descriptor(domain, entity, unit, key),
            BranchPayload::Deduplicator(_) => {
                SectionPath::deduplicator_descriptor(domain, entity, unit, key)
            }
            BranchPayload::Window(_) => SectionPath::window_descriptor(domain, entity, unit, key),
        }
    }

    async fn discard(
        &self,
        domain: &nervix_models::DomainName,
        descriptor: &SectionPath,
        edits: &mut SectionEdits,
    ) {
        edits.insert(descriptor.clone(), None);
        let (entity, unit, key) = (&self.entity, self.unit, Some(&self.key));
        match self.payload {
            BranchPayload::Guest => {
                edits.insert(
                    SectionPath::wasm_guest_blob(domain, entity, unit, key),
                    None,
                );
            }
            BranchPayload::Tensors => {
                edits.insert(
                    SectionPath::inferencer_tensor_values(domain, entity, unit, key),
                    None,
                );
            }
            BranchPayload::Deduplicator(groups) => {
                for group in 0..groups {
                    nervix_primitives::task::consume_budget().await;
                    edits.insert(
                        SectionPath::deduplicator_keys(domain, entity, unit, key, group),
                        None,
                    );
                }
            }
            BranchPayload::Window(groups) => {
                for group in 0..groups {
                    nervix_primitives::task::consume_budget().await;
                    edits.insert(
                        SectionPath::window_input_rows(domain, entity, unit, key, group),
                        None,
                    );
                    edits.insert(
                        SectionPath::window_argument_columns(domain, entity, unit, key, group),
                        None,
                    );
                }
            }
        }
    }
}

impl PartitionCopies<'_> {
    async fn branch_copy(
        &mut self,
        path: &SectionPath,
        content: SectionContent,
        executor: &Executor,
    ) -> Result<Option<BranchCopy>> {
        macro_rules! descriptor {
            ($record:ty, $payload:expr) => {{
                let working_bytes = self
                    .length(path)?
                    .checked_mul(5)
                    .ok_or_else(|| Report::new(BackupError::Encoding))?;
                let working = executor
                    .reserve_allowance(DataKind::Source, working_bytes)
                    .await
                    .change_context(BackupError::Staging)?;
                let (record, _charge): ($record, _) =
                    self.record(path, MAX_RECORD_BYTES, &working).await?;
                let payload = ($payload)(&record);
                record.branch_fingerprint.map(|key| BranchCopy {
                    entity: record.entity,
                    unit: record.unit,
                    key,
                    origin: record.branch.inherited_origin(),
                    payload,
                })
            }};
        }
        let copy = match content {
            SectionContent::Record(RecordKind::WasmStateDescriptor) => {
                descriptor!(WasmStateDescriptor, |_| BranchPayload::Guest)
            }
            SectionContent::Record(RecordKind::InferencerStateDescriptor) => {
                descriptor!(InferencerStateDescriptor, |_| BranchPayload::Tensors)
            }
            SectionContent::Record(RecordKind::DeduplicatorStateDescriptor) => {
                descriptor!(
                    DeduplicatorStateDescriptor,
                    |record: &DeduplicatorStateDescriptor| BranchPayload::Deduplicator(
                        record.groups
                    )
                )
            }
            SectionContent::Record(RecordKind::WindowStateDescriptor) => {
                descriptor!(WindowStateDescriptor, |record: &WindowStateDescriptor| {
                    BranchPayload::Window(record.groups)
                })
            }
            _ => None,
        };
        Ok(copy)
    }

    async fn branch_states(&mut self, edits: &mut SectionEdits) -> Result<()> {
        let scheduled = self.scheduled;
        let executor = self.executor().clone();
        for (path, section) in self.sections {
            nervix_primitives::task::consume_budget().await;
            let content = section.entry.content;
            let Some(copy) = self.branch_copy(path, content, &executor).await? else {
                continue;
            };
            let Some(node) =
                scheduled.node(&NodeRef::new(copy.payload.kind(), copy.entity.clone()))
            else {
                continue;
            };
            let Some(epoch) = self.transitioning(node) else {
                continue;
            };
            let inherited = epoch.partitions.is_inherited();
            let rank = holder_rank(node, copy.unit, &copy.key, copy.origin);
            if !inherited {
                // A direct transition has one former unit and one destination for this seed.
                if let Some(owner) = node.unit_of_key(Some(&copy.key), copy.origin)
                    && copy.unit != owner
                    && self
                        .sections
                        .contains_key(&copy.descriptor(scheduled.domain(), owner))
                {
                    copy.discard(scheduled.domain(), path, edits).await;
                }
                continue;
            }
            for &unit in node.placement.units.keys() {
                nervix_primitives::task::consume_budget().await;
                if unit == copy.unit {
                    continue;
                }
                let other = copy.descriptor(scheduled.domain(), unit);
                if !self.sections.contains_key(&other) {
                    continue;
                }
                let other = self
                    .branch_copy(&other, content, &executor)
                    .await?
                    .ok_or_else(|| Report::new(BackupError::Encoding))?;
                let other_rank = holder_rank(node, unit, &copy.key, other.origin);
                if rank == other_rank {
                    return Err(self.ambiguous(&copy.entity));
                }
                if rank < other_rank {
                    copy.discard(scheduled.domain(), path, edits).await;
                    break;
                }
            }
        }
        Ok(())
    }
}
