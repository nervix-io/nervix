//! Bounded conversion from archive materialized sections to a native sealed checkpoint.
//!
//! Layer: control plane.
//! - **Owns.** Verifying exact-schema Arrow groups and translating archive scalar identities
//!   once, then assembling a quota-owned checkpoint file from bounded pieces.
//! - **Depends on.** Archive-owned records, the runtime snapshot codec and bounded executor.
//! - **Must not know.** Database keys, placement ownership or consensus activation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::collections::BTreeMap;

use ahash::HashSetExt as _;
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_backup::{
    ArchiveRecord, DescribedMaterializedGroup, DescribedRuntimeState, DescribedSection,
    MATERIALIZED_COLUMNS_BYTES, MATERIALIZED_IDENTITIES_BYTES, MaterializedIdentitiesRecord,
    MaterializedRelayDescriptor, SectionPath,
};
use nervix_execution::{ChargedBytes, CpuForm, CpuSemaphore, Executor};
use nervix_models::{
    BranchKeyFingerprint, ModelKind, NodeRef, PlacedNode, RemoteRuntimeRecordMetadata, Unit,
};
use nervix_primitives::sync::{Arc, StdArc};
use thiserror::Error;

use super::{
    partitions::RestoredPartitions,
    prepare::{ArchiveSectionReadError, RestoredParametrizations, VerifiedArchive},
    steps::remote_branch_key,
};
use crate::{
    runtime::{
        Runtime, StagedArtifact, materialized_columns_frame, materialized_container_header,
        materialized_identity_section,
    },
    runtime_schema::{ArrowBodyError, RuntimeRecordBatch},
};

/// The share every archived record takes of the branch table a conversion holds while it admits
/// each record identity's branch: one entry, whatever the record's values.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "restore admission charges every archived record one sixty-four-byte entry of \
                  the conversion's branch table"
    )
)]
const BRANCH_TABLE_ENTRY_BYTES: u64 = 64;

#[derive(Debug, Error)]
pub(super) enum MaterializedRestoreError {
    #[error("materialized restore conversion could not be admitted")]
    Admission,
    #[error("materialized restore conversion was cancelled")]
    Cancelled,
    #[error("materialized archive section length is invalid")]
    SectionLength,
    #[error("materialized archive identity record is invalid")]
    Identities,
    #[error(
        "the branch key of record identity {record} in archive section '{section}' does not \
         belong to the relay's parametrization"
    )]
    BranchKey { section: SectionPath, record: usize },
    #[error("materialized Arrow columns do not match the restored relay schema")]
    Columns,
    #[error("materialized Arrow row count does not match its identities")]
    RecordCount,
    #[error("materialized checkpoint framing could not be encoded")]
    Encoding,
    #[error("materialized checkpoint file could not be staged")]
    Storage,
    #[error("materialized branch identity metadata exceeds its 8 MiB limit")]
    MetadataTooLarge,
}

async fn read_section(
    executor: &Executor,
    archive: &VerifiedArchive,
    section: &DescribedSection,
    limit: u64,
) -> Result<ChargedBytes, Report<MaterializedRestoreError>> {
    {
        let mapping_input = archive.read_bounded_section(executor, section, limit).await;
        match mapping_input {
            Ok(mapped_value) => Ok(mapped_value),
            Err(error) => Err({
                let context = match error.current_context() {
                    ArchiveSectionReadError::TooLong { .. } => {
                        MaterializedRestoreError::SectionLength
                    }
                    ArchiveSectionReadError::Admission => MaterializedRestoreError::Admission,
                    ArchiveSectionReadError::Read => MaterializedRestoreError::Storage,
                };
                error.change_context(context)
            }),
        }
    }
}

async fn stage_piece(
    runtime: &Runtime,
    bytes: ChargedBytes,
) -> Result<StagedArtifact, Report<MaterializedRestoreError>> {
    let mut writer = runtime
        .try_stage_artifact(u64::try_from(bytes.len()).verified("bounded piece fits"))
        .await
        .change_context(MaterializedRestoreError::Storage)?;
    writer
        .write_chunk(bytes)
        .await
        .change_context(MaterializedRestoreError::Storage)?;
    writer
        .finish_artifact()
        .await
        .change_context(MaterializedRestoreError::Storage)
}

/// The native sealed checkpoint of one archived materialized relay. Every record identity's branch
/// key is admitted under `declarations`, the parametrization of the restored relay, before it is staged.
pub(super) async fn convert_materialized_checkpoint(
    runtime: &Runtime,
    archive: &VerifiedArchive,
    descriptor: &MaterializedRelayDescriptor,
    groups: &[DescribedMaterializedGroup],
    schema: StdArc<arrow_schema::Schema>,
    declarations: Arc<RestoredParametrizations>,
) -> Result<StagedArtifact, Report<MaterializedRestoreError>> {
    let executor = archive.conversions();
    let identity_bytes = groups
        .iter()
        .try_fold(0_u64, |total, group| {
            total.checked_add(group.identities.length)
        })
        .ok_or_else(|| Report::new(MaterializedRestoreError::MetadataTooLarge))?;
    let identity_bytes = identity_bytes
        .checked_mul(8)
        .ok_or_else(|| Report::new(MaterializedRestoreError::MetadataTooLarge))?;
    let table_bytes = descriptor
        .record_count
        .checked_mul(BRANCH_TABLE_ENTRY_BYTES)
        .ok_or_else(|| Report::new(MaterializedRestoreError::MetadataTooLarge))?;
    let identity_bytes = identity_bytes
        .checked_add(table_bytes)
        .ok_or_else(|| Report::new(MaterializedRestoreError::MetadataTooLarge))?;
    if identity_bytes > executor.limits().snapshot_section_bytes.as_u64() {
        return Err(Report::new(MaterializedRestoreError::MetadataTooLarge));
    }
    // The groups convert within one share of bulk memory, which the conversion waits for while it
    // holds nothing of the class, and each group releases its charges back into the share before
    // the next. A conversion that needs more gives everything back and runs again from its first
    // group within a larger share, so a full class holds the conversion back and never refuses it.
    let share = materialized_bulk_share(
        executor,
        groups
            .iter()
            .map(|group| (&group.identities, &group.columns)),
        identity_bytes.max(1),
    );
    let schema = &schema;
    let declarations = &declarations;
    executor
        .within_allowance(
            nervix_execution::DataKind::Source,
            share,
            |bulk| async move {
                let _identity_charge = bulk
                    .reserve(nervix_execution::DataKind::Source, identity_bytes.max(1))
                    .await
                    .change_context(MaterializedRestoreError::Admission)?;
                prepare_materialized_checkpoint(
                    runtime,
                    &bulk,
                    archive,
                    descriptor,
                    groups,
                    schema,
                    declarations,
                )
                .await
            },
        )
        .await
        .change_context(MaterializedRestoreError::Admission)?
}

/// One attempt to convert an archived materialized relay's groups into its native sealed
/// checkpoint, charging bulk memory through `executor`, which draws from the conversion's share.
/// Everything it holds ends with it.
async fn prepare_materialized_checkpoint(
    runtime: &Runtime,
    executor: &Executor,
    archive: &VerifiedArchive,
    descriptor: &MaterializedRelayDescriptor,
    groups: &[DescribedMaterializedGroup],
    schema: &StdArc<arrow_schema::Schema>,
    declarations: &Arc<RestoredParametrizations>,
) -> Result<StagedArtifact, Report<MaterializedRestoreError>> {
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
        )
    )]
    let mut branches = ahash::HashSet::new();
    // The archived fence describes its source process. The restored assignment establishes its
    // own authority; source fence numbers cannot authorize or block a different cluster.
    let header = materialized_container_header(
        descriptor.revision,
        0,
        descriptor.branch_generation,
        descriptor.record_count,
        descriptor.groups,
    )
    .change_context(MaterializedRestoreError::Encoding)?;
    let header = executor
        .charge_owned(nervix_execution::DataKind::Source, header)
        .await
        .change_context(MaterializedRestoreError::Admission)?;
    let mut pieces = vec![stage_piece(runtime, header).await?];
    for group in groups {
        nervix_primitives::task::consume_budget().await;
        let identities = read_section(
            executor,
            archive,
            &group.identities,
            MATERIALIZED_IDENTITIES_BYTES,
        )
        .await?;
        let section = group.identities.path.clone();
        let charge = executor
            .reserve(
                nervix_execution::DataKind::Source,
                4 * MATERIALIZED_IDENTITIES_BYTES,
            )
            .await
            .change_context(MaterializedRestoreError::Admission)?;
        let descriptor_count = descriptor.record_count;
        let declarations = declarations.clone();
        let decoded = executor
            .run(
                CpuForm::Behind(CpuSemaphore::Control),
                charge,
                move |charge, cancellation| {
                    cancellation
                        .check()
                        .change_context(MaterializedRestoreError::Cancelled)?;
                    let record =
                        MaterializedIdentitiesRecord::decode(section.as_str(), &identities)
                            .change_context(MaterializedRestoreError::Identities)?;
                    let mut native_identities = Vec::with_capacity(record.identities.len());
                    for (index, identity) in record.identities.into_iter().enumerate() {
                        cancellation
                            .check()
                            .change_context(MaterializedRestoreError::Cancelled)?;
                        if !branches.insert(identity.branch.clone())
                            || (!identity.branch.is_parametrized() && descriptor_count != 1)
                        {
                            return Err(Report::new(MaterializedRestoreError::Identities));
                        }
                        let record_number = index.checked_add(1).assured(
                            "an identity's index is below the length of the list that holds it",
                        );
                        declarations
                            .admit(&identity.branch)
                            .change_context_lazy(|| MaterializedRestoreError::BranchKey {
                                section: section.clone(),
                                record: record_number,
                            })?;
                        native_identities.push((
                            identity
                                .branch
                                .map_fields(nervix_backup::StateField::into_remote),
                            identity.watermarks,
                        ));
                    }
                    let bytes = materialized_identity_section(native_identities)
                        .change_context(MaterializedRestoreError::Encoding)?;
                    Ok::<_, Report<MaterializedRestoreError>>((
                        ChargedBytes::from_owned(bytes, charge),
                        branches,
                    ))
                },
            )
            .await
            .change_context(MaterializedRestoreError::Admission)??;
        branches = decoded.1;
        pieces.push(stage_piece(runtime, decoded.0).await?);
        let columns = read_section(
            executor,
            archive,
            &group.columns,
            MATERIALIZED_COLUMNS_BYTES,
        )
        .await?;
        let batch = {
            let mapping_input = RuntimeRecordBatch::decode_arrow_snapshot_section(
                executor,
                schema.clone(),
                columns.clone(),
            )
            .await;
            match mapping_input {
                Ok(mapped_value) => Ok(mapped_value),
                Err(error) => Err({
                    let context = match error.current_context() {
                        ArrowBodyError::Admission | ArrowBodyError::Execution => {
                            MaterializedRestoreError::Admission
                        }
                        ArrowBodyError::Cancelled => MaterializedRestoreError::Cancelled,
                        _ => MaterializedRestoreError::Columns,
                    };
                    error.change_context(context)
                }),
            }
        }?;
        if u64::try_from(batch.batch().num_rows()).ok() != Some(group.record_count) {
            return Err(Report::new(MaterializedRestoreError::RecordCount));
        }
        drop(batch);
        let frame = materialized_columns_frame(columns.len())
            .change_context(MaterializedRestoreError::Encoding)?;
        let frame = executor
            .charge_owned(nervix_execution::DataKind::Source, frame)
            .await
            .change_context(MaterializedRestoreError::Admission)?;
        pieces.push(stage_piece(runtime, frame).await?);
        pieces.push(stage_piece(runtime, columns).await?);
    }
    assemble_checkpoint(runtime, executor, pieces).await
}

/// The bulk share a materialized relay conversion starts from: its largest group's identities
/// with their decoded record, or its columns with their decoded and regrouped copies, with the
/// chunk the checkpoint is assembled through, and `held` more for what the conversion keeps
/// across its groups, up to the whole class. A conversion that needs more runs again within a
/// larger share.
fn materialized_bulk_share<'a>(
    executor: &Executor,
    groups: impl IntoIterator<Item = (&'a DescribedSection, &'a DescribedSection)>,
    held: u64,
) -> u64 {
    let identity_working = MATERIALIZED_IDENTITIES_BYTES
        .checked_mul(4)
        .verified("the fixed identity working size fits 64 bits");
    let mut largest = 0_u64;
    for (identities, columns) in groups {
        let identities = nervix_primitives::expect_lint!(
            nervix::clamped_arithmetic,
            "a first share beyond u64 bytes is capped at the class below",
            identities.length.saturating_add(identity_working)
        );
        let columns = nervix_primitives::expect_lint!(
            nervix::clamped_arithmetic,
            "a first share beyond u64 bytes is capped at the class below",
            columns.length.saturating_mul(3)
        );
        largest = largest.max(identities).max(columns);
    }
    let chunk = u64::try_from(crate::runtime::RESTORE_STATE_CHUNK_BYTES)
        .verified("one bounded chunk fits 64 bits");
    let share = nervix_primitives::expect_lint!(
        nervix::clamped_arithmetic,
        "a first share beyond u64 bytes is capped at the class below",
        largest.saturating_add(chunk)
    );
    nervix_primitives::expect_lint!(
        nervix::clamped_arithmetic,
        "a first share beyond u64 bytes is capped at the class below",
        share.saturating_add(held)
    )
    .min(executor.budget_capacity(nervix_execution::DataKind::Source))
}

/// Writes `pieces`, a checkpoint's header and sections in order, into one staged checkpoint file,
/// reading them back through `executor`.
async fn assemble_checkpoint(
    runtime: &Runtime,
    executor: &Executor,
    pieces: Vec<StagedArtifact>,
) -> Result<StagedArtifact, Report<MaterializedRestoreError>> {
    let total = pieces
        .iter()
        .try_fold(0_u64, |total, piece| total.checked_add(piece.length()))
        .ok_or_else(|| Report::new(MaterializedRestoreError::Encoding))?;
    let mut writer = runtime
        .try_stage_artifact(total)
        .await
        .change_context(MaterializedRestoreError::Storage)?;
    for piece in pieces {
        nervix_primitives::task::consume_budget().await;
        let mut reader = piece
            .open_reader_with(executor)
            .await
            .change_context(MaterializedRestoreError::Storage)?;
        while let Some(chunk) = reader
            .next_chunk(
                u64::try_from(crate::runtime::RESTORE_STATE_CHUNK_BYTES)
                    .verified("chunk size fits"),
            )
            .await
            .change_context(MaterializedRestoreError::Storage)?
        {
            nervix_primitives::task::consume_budget().await;
            writer
                .write_chunk(chunk)
                .await
                .change_context(MaterializedRestoreError::Storage)?;
        }
    }
    writer
        .finish_artifact()
        .await
        .change_context(MaterializedRestoreError::Storage)
}

/// One archived unit of a materialized relay.
pub(super) struct ArchivedMaterializedUnit<'a> {
    pub(super) descriptor: &'a MaterializedRelayDescriptor,
    pub(super) groups: &'a [DescribedMaterializedGroup],
}

impl<'a> ArchivedMaterializedUnit<'a> {
    /// The archived units of every materialized relay a parametrizer's partitions divide under
    /// `partitions`, by relay. A unit archived under a schema the restored relay no longer has is
    /// left out, as installation leaves out any such state.
    pub(super) fn of_divided_relays(
        states: &'a [DescribedRuntimeState],
        partitions: &RestoredPartitions<'_>,
    ) -> BTreeMap<NodeRef, Vec<Self>> {
        let mut relays = BTreeMap::<NodeRef, Vec<Self>>::new();
        for archived in states {
            let DescribedRuntimeState::Materialized {
                descriptor, groups, ..
            } = archived
            else {
                continue;
            };
            let reference = NodeRef::new(ModelKind::Relay, descriptor.entity.clone());
            let Some(node) = partitions.divided(&reference) else {
                continue;
            };
            if descriptor.schema != node.node.schema_fingerprint {
                continue;
            }
            relays
                .entry(reference)
                .or_default()
                .push(Self { descriptor, groups });
        }
        relays
    }
}

/// The rows of one archived group a regrouped checkpoint keeps, with the identity of each.
struct SelectedRows {
    /// The kept rows' places in the group's Arrow order.
    rows: Vec<usize>,
    identities: Vec<(nervix_models::RemoteBranchKey, RemoteRuntimeRecordMetadata)>,
}

/// What a group's identity scan hands back: its kept rows, and the keys kept and seen so far.
struct ScannedIdentities {
    selected: SelectedRows,
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
        )
    )]
    kept: ahash::HashSet<BranchKeyFingerprint>,
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
        )
    )]
    seen: ahash::HashSet<BranchKeyFingerprint>,
}

/// The restored placement against which one archived group's concrete keys are selected.
struct RestoredRowSelection<'a> {
    declarations: &'a RestoredParametrizations,
    node: PlacedNode<'a>,
    unit: Unit,
    archived_unit: Unit,
    owners: Option<&'a RestoredRowOwners>,
}

struct RestoredRowOwners {
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
        )
    )]
    holders: BTreeMap<BranchKeyFingerprint, super::partitions::RestoredKeyHolder>,
    _reservations: Vec<nervix_execution::Reservation>,
}

/// An inherited coordinate cannot be reconstructed from fields. Census the bounded identity
/// sections before selecting rows so a released copy cannot hide a later admitted origin.
async fn inherited_row_owners(
    executor: &Executor,
    archive: &VerifiedArchive,
    archived: &[ArchivedMaterializedUnit<'_>],
    node: PlacedNode<'_>,
    declarations: &Arc<RestoredParametrizations>,
) -> Result<Option<Arc<RestoredRowOwners>>, Report<MaterializedRestoreError>> {
    if !node
        .node
        .resolved_parametrization
        .as_ref()
        .and_then(|parametrization| parametrization.partitions())
        .is_some_and(|partitions| partitions.is_inherited())
    {
        return Ok(None);
    }
    let mut owners = RestoredRowOwners {
        holders: BTreeMap::new(),
        _reservations: Vec::new(),
    };
    for source in archived {
        for group in source.groups {
            let bytes = read_section(
                executor,
                archive,
                &group.identities,
                MATERIALIZED_IDENTITIES_BYTES,
            )
            .await?;
            // The census keeps every group's owners while it reads the next, so each charge is
            // drawn from the regrouping's share rather than waited for while earlier ones are held.
            let reservation = executor
                .reserve(
                    nervix_execution::DataKind::Source,
                    u64::try_from(bytes.len())
                        .verified("bounded identity bytes fit")
                        .checked_mul(4)
                        .ok_or_else(|| Report::new(MaterializedRestoreError::Admission))?,
                )
                .await
                .change_context(MaterializedRestoreError::Admission)?;
            let node = node.cloned();
            let declarations = declarations.clone();
            let path = group.identities.path.clone();
            let unit = source.descriptor.unit;
            owners = executor
                .run(
                    CpuForm::Behind(CpuSemaphore::Control),
                    reservation,
                    move |charge, cancellation| {
                        let record = MaterializedIdentitiesRecord::decode(path.as_str(), &bytes)
                            .change_context(MaterializedRestoreError::Identities)?;
                        for (index, identity) in record.identities.into_iter().enumerate() {
                            cancellation
                                .check()
                                .change_context(MaterializedRestoreError::Cancelled)?;
                            let key = declarations
                                .admit(&identity.branch)
                                .change_context_lazy(|| MaterializedRestoreError::BranchKey {
                                    section: path.clone(),
                                    record: index.checked_add(1).verified(
                                        "a bounded identity record index leaves room for its \
                                         one-based number",
                                    ),
                                })?
                                .ok_or_else(|| Report::new(MaterializedRestoreError::Identities))?;
                            let fingerprint = key.fingerprint();
                            let origin = key.inherited_origin();
                            let rank = super::partitions::holder_rank(
                                node.placed(),
                                unit,
                                &fingerprint,
                                origin,
                            );
                            match owners.holders.get_mut(&fingerprint) {
                                Some(present) if present.rank > rank => {}
                                Some(present) if present.rank == rank => {
                                    present.ambiguous |= present.unit != unit;
                                }
                                _ => {
                                    owners.holders.insert(
                                        fingerprint,
                                        super::partitions::RestoredKeyHolder {
                                            unit,
                                            origin,
                                            rank,
                                            ambiguous: false,
                                        },
                                    );
                                }
                            }
                        }
                        owners._reservations.push(charge);
                        Ok::<_, Report<MaterializedRestoreError>>(owners)
                    },
                )
                .await
                .change_context(MaterializedRestoreError::Admission)??;
        }
    }
    if owners.holders.values().any(|holder| holder.ambiguous) {
        return Err(Report::new(MaterializedRestoreError::Identities));
    }
    Ok(Some(Arc::new(owners)))
}

/// The native sealed checkpoint of `unit` of the materialized relay `node`, a node a
/// parametrizer's partitions divide: every row archived in any of `archived` whose key the restored
/// count places in `unit`. `archived` lists the archived unit that is `unit` first, so a key
/// archived in two units keeps the row of its own unit, where its claim installed it. None when no
/// archived row lands in `unit`. Every kept row's key is admitted under `declarations` before it is
/// staged.
pub(super) async fn regroup_materialized_checkpoint(
    runtime: &Runtime,
    archive: &VerifiedArchive,
    archived: &[ArchivedMaterializedUnit<'_>],
    unit: Unit,
    node: PlacedNode<'_>,
    schema: StdArc<arrow_schema::Schema>,
    declarations: Arc<RestoredParametrizations>,
) -> Result<Option<StagedArtifact>, Report<MaterializedRestoreError>> {
    let executor = archive.conversions();
    // The census of inherited owners keeps every identity group it read, about four times its
    // bytes, while the regrouping reads each group again: both are one attempt within one share of
    // bulk memory, which the conversion waits for while it holds nothing of the class. A
    // conversion that needs more gives everything back and runs again within a larger share.
    let mut census = 0_u64;
    for source in archived {
        for group in source.groups {
            let group_census = nervix_primitives::expect_lint!(
                nervix::clamped_arithmetic,
                "a census beyond u64 bytes asks for the largest share, which no budget grants",
                group.identities.length.saturating_mul(4)
            );
            census = nervix_primitives::expect_lint!(
                nervix::clamped_arithmetic,
                "a census beyond u64 bytes asks for the largest share, which no budget grants",
                census.saturating_add(group_census)
            );
        }
    }
    let share = materialized_bulk_share(
        executor,
        archived.iter().flat_map(|source| {
            source
                .groups
                .iter()
                .map(|group| (&group.identities, &group.columns))
        }),
        census,
    );
    let target = RegroupTarget { unit, node };
    let schema = &schema;
    let declarations = &declarations;
    executor
        .within_allowance(
            nervix_execution::DataKind::Source,
            share,
            |bulk| async move {
                prepare_regrouped_materialized_checkpoint(
                    runtime,
                    &bulk,
                    archive,
                    archived,
                    target,
                    schema,
                    declarations,
                )
                .await
            },
        )
        .await
        .change_context(MaterializedRestoreError::Admission)?
}

/// The restored unit a regrouping selects rows for, and the node it belongs to.
#[derive(Clone, Copy)]
struct RegroupTarget<'a> {
    unit: Unit,
    node: PlacedNode<'a>,
}

/// One attempt to regroup archived materialized units into the native sealed checkpoint of one
/// restored unit, charging bulk memory through `executor`, which draws from the conversion's
/// share. Everything it holds ends with it.
async fn prepare_regrouped_materialized_checkpoint(
    runtime: &Runtime,
    executor: &Executor,
    archive: &VerifiedArchive,
    archived: &[ArchivedMaterializedUnit<'_>],
    target: RegroupTarget<'_>,
    schema: &StdArc<arrow_schema::Schema>,
    declarations: &Arc<RestoredParametrizations>,
) -> Result<Option<StagedArtifact>, Report<MaterializedRestoreError>> {
    let RegroupTarget { unit, node } = target;
    let owners = inherited_row_owners(executor, archive, archived, node, declarations).await?;
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
        )
    )]
    let mut kept = ahash::HashSet::new();
    let mut pieces = Vec::new();
    let mut records = 0_u64;
    let mut groups = 0_u32;
    let mut revision = 0_u64;
    let mut branch_generation = 0_u64;
    for source in archived {
        revision = revision.max(source.descriptor.revision);
        branch_generation = branch_generation.max(source.descriptor.branch_generation);
        // One archived unit holds each key once; a second row of one key in it is a damaged
        // archive.
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
            )
        )]
        let mut seen = ahash::HashSet::new();
        for group in source.groups {
            nervix_primitives::task::consume_budget().await;
            let identities = read_section(
                executor,
                archive,
                &group.identities,
                MATERIALIZED_IDENTITIES_BYTES,
            )
            .await?;
            let section = group.identities.path.clone();
            let charge = executor
                .reserve(
                    nervix_execution::DataKind::Source,
                    4 * MATERIALIZED_IDENTITIES_BYTES,
                )
                .await
                .change_context(MaterializedRestoreError::Admission)?;
            let declarations = Arc::clone(declarations);
            let node = node.cloned();
            let owners = owners.clone();
            let archived_unit = source.descriptor.unit;
            let scan = ScannedIdentities {
                selected: SelectedRows {
                    rows: Vec::new(),
                    identities: Vec::new(),
                },
                kept,
                seen,
            };
            let scanned = executor
                .run(
                    CpuForm::Behind(CpuSemaphore::Control),
                    charge,
                    move |_charge, cancellation| {
                        scan.select(
                            &identities,
                            &section,
                            RestoredRowSelection {
                                declarations: &declarations,
                                node: node.placed(),
                                unit,
                                archived_unit,
                                owners: owners.as_deref(),
                            },
                            cancellation,
                        )
                    },
                )
                .await
                .change_context(MaterializedRestoreError::Admission)??;
            kept = scanned.kept;
            seen = scanned.seen;
            let selected = scanned.selected;
            if selected.rows.is_empty() {
                continue;
            }
            let columns = read_section(
                executor,
                archive,
                &group.columns,
                MATERIALIZED_COLUMNS_BYTES,
            )
            .await?;
            let decoded = RuntimeRecordBatch::decode_arrow_snapshot_section(
                executor,
                schema.clone(),
                columns,
            )
            .await
            .map_err(MaterializedRestoreError::columns)?;
            if u64::try_from(decoded.batch().num_rows()).ok() != Some(group.record_count) {
                return Err(Report::new(MaterializedRestoreError::RecordCount));
            }
            let regrouped = decoded
                .take(&selected.rows)
                .change_context(MaterializedRestoreError::Columns)?;
            drop(decoded);
            let encoded = regrouped
                .encode_arrow_snapshot_section(executor)
                .await
                .map_err(MaterializedRestoreError::columns)?;
            let identity_section = materialized_identity_section(selected.identities)
                .change_context(MaterializedRestoreError::Encoding)?;
            let identity_section = executor
                .charge_owned(nervix_execution::DataKind::Source, identity_section)
                .await
                .change_context(MaterializedRestoreError::Admission)?;
            pieces.push(stage_piece(runtime, identity_section).await?);
            let frame = materialized_columns_frame(encoded.len())
                .change_context(MaterializedRestoreError::Encoding)?;
            let frame = executor
                .charge_owned(nervix_execution::DataKind::Source, frame)
                .await
                .change_context(MaterializedRestoreError::Admission)?;
            pieces.push(stage_piece(runtime, frame).await?);
            pieces.push(stage_piece(runtime, encoded).await?);
            let rows = u64::try_from(selected.rows.len())
                .verified("a group holds no more rows than its record count, a u64");
            records = records
                .checked_add(rows)
                .ok_or_else(|| Report::new(MaterializedRestoreError::MetadataTooLarge))?;
            groups = groups
                .checked_add(1)
                .ok_or_else(|| Report::new(MaterializedRestoreError::MetadataTooLarge))?;
        }
    }
    if records == 0 {
        return Ok(None);
    }
    // The archived fences describe their source process; the restored assignment establishes its
    // own authority.
    let header = materialized_container_header(revision, 0, branch_generation, records, groups)
        .change_context(MaterializedRestoreError::Encoding)?;
    let header = executor
        .charge_owned(nervix_execution::DataKind::Source, header)
        .await
        .change_context(MaterializedRestoreError::Admission)?;
    pieces.insert(0, stage_piece(runtime, header).await?);
    assemble_checkpoint(runtime, executor, pieces)
        .await
        .map(Some)
}

impl ScannedIdentities {
    /// Decodes one archived group's identities and keeps every row whose key the restored count
    /// places in `unit` and no earlier archived unit kept.
    fn select(
        mut self,
        identities: &ChargedBytes,
        section: &SectionPath,
        selection: RestoredRowSelection<'_>,
        cancellation: &nervix_execution::Cancellation,
    ) -> Result<Self, Report<MaterializedRestoreError>> {
        let RestoredRowSelection {
            declarations,
            node,
            unit,
            archived_unit,
            owners,
        } = selection;
        cancellation
            .check()
            .change_context(MaterializedRestoreError::Cancelled)?;
        let record = MaterializedIdentitiesRecord::decode(section.as_str(), identities)
            .change_context(MaterializedRestoreError::Identities)?;
        for (index, identity) in record.identities.into_iter().enumerate() {
            cancellation
                .check()
                .change_context(MaterializedRestoreError::Cancelled)?;
            let record_number = index
                .checked_add(1)
                .assured("an identity's index is below the length of the list that holds it");
            let key = declarations
                .admit(&identity.branch)
                .change_context_lazy(|| MaterializedRestoreError::BranchKey {
                    section: section.clone(),
                    record: record_number,
                })?;
            // A parametrizer's partitions divide only concrete keys.
            let Some(key) = key else {
                return Err(Report::new(MaterializedRestoreError::Identities));
            };
            let fingerprint = key.fingerprint();
            if !self.seen.insert(fingerprint) {
                return Err(Report::new(MaterializedRestoreError::Identities));
            }
            if owners.is_some_and(|owners| {
                owners.holders.get(&fingerprint).is_none_or(|holder| {
                    holder.unit != archived_unit || holder.origin != key.inherited_origin()
                })
            }) {
                continue;
            }
            let selected_unit = node
                .unit_of_key(Some(&fingerprint), key.inherited_origin())
                .or_else(|| {
                    (key.inherited_origin().is_none()
                        && node.placement.unit(archived_unit).is_some())
                    .then_some(archived_unit)
                });
            if selected_unit != Some(unit) {
                continue;
            }
            if !self.kept.insert(fingerprint) {
                continue;
            }
            self.selected.rows.push(index);
            self.selected
                .identities
                .push((remote_branch_key(&identity.branch), identity.watermarks));
        }
        Ok(self)
    }
}

impl MaterializedRestoreError {
    /// The failure an Arrow section of an archived group met, as what it means for the restore.
    fn columns(error: Report<ArrowBodyError>) -> Report<Self> {
        let context = match error.current_context() {
            ArrowBodyError::Admission | ArrowBodyError::Execution => Self::Admission,
            ArrowBodyError::Cancelled => Self::Cancelled,
            _ => Self::Columns,
        };
        error.change_context(context)
    }
}
