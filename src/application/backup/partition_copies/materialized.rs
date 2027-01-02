//! Selects materialized rows before the archive is framed, keeping their Arrow columns aligned.

#![cfg_attr(
    nervix_lint,
    nervix::layer(control_plane, reason = "projects captured archive sections")
)]

use std::cmp::Ordering;

use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_backup::{
    MATERIALIZED_COLUMNS_BYTES, MATERIALIZED_IDENTITIES_BYTES, MaterializedIdentitiesRecord,
    MaterializedRelayDescriptor, SectionContent, SectionPath,
};
use nervix_execution::{CpuForm, CpuSemaphore, DataKind, Executor};
use nervix_models::{CreateSchema, Model, PlacedNode};
use nervix_primitives::sync::StdArc;

use super::{PartitionCopies, Result, SectionEdits, holder_rank, key_of, may_share};
use crate::{
    application::backup::{BackupError, MeasuredSection, SectionSource},
    runtime_schema::{RuntimeRecordBatch, compile_schema},
};

struct MaterializedGroup<'a> {
    relay: &'a MaterializedRelayDescriptor,
    ordinal: u32,
}

impl PartitionCopies<'_> {
    pub(super) async fn materialized(&mut self, edits: &mut SectionEdits) -> Result<()> {
        let scheduled = self.scheduled;
        for node in scheduled.nodes() {
            nervix_primitives::task::consume_budget().await;
            let Model::Relay(relay) = node.node.config.as_ref() else {
                continue;
            };
            if relay.materialized_state.is_none() {
                continue;
            }
            let Some(epoch) = self.transitioning(node) else {
                continue;
            };
            let executor = self.executor().clone();
            let mut sources = Vec::new();
            for &unit in node.placement.units.keys() {
                nervix_primitives::task::consume_budget().await;
                let path = SectionPath::materialized_descriptor(
                    scheduled.domain(),
                    &node.node.identifier,
                    unit,
                );
                if !self.sections.contains_key(&path) {
                    continue;
                }
                let working_bytes = self
                    .length(&path)?
                    .checked_mul(5)
                    .ok_or_else(|| Report::new(BackupError::Encoding))?;
                let working = executor
                    .reserve_allowance(DataKind::Source, working_bytes)
                    .await
                    .change_context(BackupError::Staging)?;
                let (descriptor, _charge): (MaterializedRelayDescriptor, _) = self
                    .record(&path, MATERIALIZED_IDENTITIES_BYTES, &working)
                    .await?;
                if descriptor.groups > 0 {
                    sources.push((path, descriptor));
                }
            }
            if sources.len() < 2 {
                continue;
            }
            let schema = scheduled
                .schedule
                .configured::<CreateSchema>(&relay.schema)
                .ok_or_else(|| Report::new(BackupError::Encoding))?;
            let schema = compile_schema(schema).arrow_schema();
            for (path, source) in &sources {
                nervix_primitives::task::consume_budget().await;
                let peers = sources
                    .iter()
                    .map(|(_, peer)| peer)
                    .filter(|peer| may_share(epoch, source.unit, peer.unit))
                    .collect::<Vec<_>>();
                if peers.is_empty() {
                    continue;
                }
                let mut groups = 0;
                let mut record_count = 0_u64;
                for group in 0..source.groups {
                    nervix_primitives::task::consume_budget().await;
                    let source_group = MaterializedGroup {
                        relay: source,
                        ordinal: group,
                    };
                    let kept = self
                        .materialized_group(node, source_group, groups, &peers, &schema, edits)
                        .await?;
                    if kept > 0 {
                        groups += 1;
                        record_count = record_count
                            .checked_add(kept)
                            .ok_or_else(|| Report::new(BackupError::Encoding))?;
                    }
                }
                if record_count != source.record_count {
                    let descriptor_bytes = self
                        .length(path)?
                        .checked_mul(4)
                        .ok_or_else(|| Report::new(BackupError::Encoding))?;
                    let working = executor
                        .reserve(DataKind::Source, descriptor_bytes)
                        .await
                        .change_context(BackupError::Staging)?;
                    let mut descriptor = source.clone();
                    descriptor.groups = groups;
                    descriptor.record_count = record_count;
                    edits.insert(
                        path.clone(),
                        Some(self.write_record(path.clone(), descriptor, working).await?),
                    );
                }
            }
        }
        Ok(())
    }

    /// The working set for the source groups, peer identities, and Arrow projection.
    fn materialized_group_working_bytes(
        &self,
        identity_path: &SectionPath,
        columns_path: &SectionPath,
        schema: &arrow_schema::Schema,
    ) -> Result<u64> {
        // Two bounded identity groups may overlap. A projected Arrow group also needs room for
        // its input, the decoded batch, the selected rows and their IPC encoding.
        let invalid_size = || Report::new(BackupError::Encoding);
        let identity_bytes = self
            .length(identity_path)?
            .checked_add(MATERIALIZED_IDENTITIES_BYTES)
            .ok_or_else(invalid_size)?;
        let identity_working = identity_bytes.checked_mul(5).ok_or_else(invalid_size)?;
        let column_buffers = self
            .length(columns_path)?
            .checked_mul(5)
            .ok_or_else(invalid_size)?;
        let decoding =
            RuntimeRecordBatch::snapshot_section_decoding(schema, 0).ok_or_else(invalid_size)?;
        let decoding_bytes = decoding.total().ok_or_else(invalid_size)?;
        let columns_working = column_buffers
            .checked_add(decoding_bytes)
            .ok_or_else(invalid_size)?;
        identity_working
            .checked_add(columns_working)
            .ok_or_else(invalid_size)
    }

    async fn materialized_group(
        &mut self,
        node: PlacedNode<'_>,
        source: MaterializedGroup<'_>,
        destination: u32,
        peers: &[&MaterializedRelayDescriptor],
        schema: &StdArc<arrow_schema::Schema>,
        edits: &mut SectionEdits,
    ) -> Result<u64> {
        let MaterializedGroup {
            relay: source,
            ordinal: group,
        } = source;
        let identity_path = identities(source, group);
        let columns_path = columns(source, group);
        let executor = self.executor().clone();
        let working_bytes =
            self.materialized_group_working_bytes(&identity_path, &columns_path, schema)?;
        let working = executor
            .reserve_allowance(DataKind::Source, working_bytes)
            .await
            .change_context(BackupError::Staging)?;
        let (mut record, record_charge): (MaterializedIdentitiesRecord, _) = self
            .record(&identity_path, MATERIALIZED_IDENTITIES_BYTES, &working)
            .await?;
        let original_rows = record.identities.len();
        let mut retained = vec![true; original_rows];
        for peer in peers {
            self.remove_materialized_copies(node, &record, peer, &working, &mut retained)
                .await?;
        }
        let rows = retained
            .iter()
            .enumerate()
            .filter_map(|(row, &keep)| keep.then_some(row))
            .collect::<Vec<_>>();
        let count = u64::try_from(rows.len()).change_context(BackupError::Encoding)?;
        if rows.is_empty() {
            edits.insert(identity_path, None);
            edits.insert(columns_path, None);
        } else if rows.len() != original_rows || group != destination {
            record.group = destination;
            let mut retained = retained.into_iter();
            record.identities.retain(|_| {
                retained
                    .next()
                    .assured("every identity has a retention decision")
            });
            let rewritten = self
                .write_record(identities(source, destination), record, record_charge)
                .await?;
            edits.insert(identity_path, Some(rewritten));
            let destination = columns(source, destination);
            let section = if rows.len() == original_rows {
                moved_columns(self.require(&columns_path)?, destination)?
            } else {
                let bytes = self
                    .read(&columns_path, MATERIALIZED_COLUMNS_BYTES, &working)
                    .await?;
                let decoded = RuntimeRecordBatch::decode_arrow_snapshot_section(
                    &working,
                    schema.clone(),
                    bytes,
                )
                .await
                .change_context(BackupError::Encoding)?;
                if decoded.batch().num_rows() != original_rows {
                    return Err(Report::new(BackupError::Encoding));
                }
                let projection = working
                    .reserve(DataKind::Source, self.length(&columns_path)?)
                    .await
                    .change_context(BackupError::Staging)?;
                let (selected, projection) = working
                    .run(
                        CpuForm::BySize(CpuSemaphore::Control),
                        projection,
                        move |projection, cancellation| {
                            cancellation.check().change_context(BackupError::Staging)?;
                            let selected =
                                decoded.take(&rows).change_context(BackupError::Encoding)?;
                            Ok::<_, Report<BackupError>>((selected, projection))
                        },
                    )
                    .await
                    .change_context(BackupError::Staging)??;
                let encoded = selected
                    .encode_arrow_snapshot_section(&working)
                    .await
                    .change_context(BackupError::Encoding)?;
                drop(selected);
                drop(projection);
                if u64::try_from(encoded.len()).change_context(BackupError::Encoding)?
                    > MATERIALIZED_COLUMNS_BYTES
                {
                    return Err(Report::new(BackupError::Encoding));
                }
                self.write(destination, SectionContent::MaterializedColumns, encoded)
                    .await?
            };
            edits.insert(columns_path, Some(section));
        }
        Ok(count)
    }

    /// Materialized generations from running relays are captured in canonical branch-key
    /// order. Use the last key of each peer group to find where the groups begin to overlap,
    /// then walk just that range, keeping one peer group in memory at a time.
    async fn remove_materialized_copies(
        &mut self,
        node: PlacedNode<'_>,
        record: &MaterializedIdentitiesRecord,
        peer: &MaterializedRelayDescriptor,
        working: &Executor,
        retained: &mut [bool],
    ) -> Result<()> {
        let first = key_of(
            &record
                .identities
                .first()
                .assured("a decoded group has rows")
                .branch,
        )?;
        let last = key_of(
            &record
                .identities
                .last()
                .assured("a decoded group has rows")
                .branch,
        )?;
        let (mut low, mut high) = (0, peer.groups);
        while low < high {
            let mid = low.midpoint(high);
            let (group, _charge): (MaterializedIdentitiesRecord, _) = self
                .record(
                    &identities(peer, mid),
                    MATERIALIZED_IDENTITIES_BYTES,
                    working,
                )
                .await?;
            let end = key_of(
                &group
                    .identities
                    .last()
                    .assured("a decoded group has rows")
                    .branch,
            )?;
            if end.as_str() < first.as_str() {
                low = mid + 1;
            } else {
                high = mid;
            }
        }
        let mut row = 0;
        for index in low..peer.groups {
            let (group, _charge): (MaterializedIdentitiesRecord, _) = self
                .record(
                    &identities(peer, index),
                    MATERIALIZED_IDENTITIES_BYTES,
                    working,
                )
                .await?;
            let start = key_of(
                &group
                    .identities
                    .first()
                    .assured("a decoded group has rows")
                    .branch,
            )?;
            if start.as_str() > last.as_str() {
                break;
            }
            let mut earlier = group.identities.iter();
            let mut other = earlier
                .next()
                .map(|identity| key_of(&identity.branch))
                .transpose()?;
            while let (Some(ours), Some(theirs)) = (record.identities.get(row), &other) {
                nervix_primitives::task::consume_budget().await;
                let key = key_of(&ours.branch)?;
                match key.as_str().cmp(theirs.as_str()) {
                    Ordering::Less => row += 1,
                    Ordering::Greater => {
                        other = earlier
                            .next()
                            .map(|identity| key_of(&identity.branch))
                            .transpose()?;
                    }
                    Ordering::Equal => {
                        let fingerprint = key.fingerprint();
                        let rank =
                            holder_rank(node, record.unit, &fingerprint, key.inherited_origin());
                        let peer_rank =
                            holder_rank(node, peer.unit, &fingerprint, theirs.inherited_origin());
                        if rank == peer_rank {
                            return Err(self.ambiguous(&record.entity));
                        }
                        retained[row] &= rank > peer_rank;
                        row += 1;
                        other = earlier
                            .next()
                            .map(|identity| key_of(&identity.branch))
                            .transpose()?;
                    }
                }
            }
            if row == record.identities.len() {
                break;
            }
        }
        Ok(())
    }
}

fn identities(source: &MaterializedRelayDescriptor, group: u32) -> SectionPath {
    SectionPath::materialized_identities(&source.domain, &source.entity, source.unit, group)
}

fn columns(source: &MaterializedRelayDescriptor, group: u32) -> SectionPath {
    SectionPath::materialized_columns(&source.domain, &source.entity, source.unit, group)
}

fn moved_columns(section: &MeasuredSection, path: SectionPath) -> Result<MeasuredSection> {
    let source = match &section.source {
        SectionSource::Captured(placed) => SectionSource::Captured(placed.clone()),
        SectionSource::Received(part) => SectionSource::Received(*part),
        _ => return Err(Report::new(BackupError::Encoding)),
    };
    let mut entry = section.entry.clone();
    entry.path = path;
    Ok(MeasuredSection {
        entry,
        domain: section.domain.clone(),
        source,
    })
}
