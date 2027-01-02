//! Projects the retained branch rows of each captured lifecycle, in their original order.

#![cfg_attr(
    nervix_lint,
    nervix::layer(control_plane, reason = "selects rows of staged archive records")
)]

use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_backup::{BranchLifecycleEntry, BranchLifecycleRecord, MAX_RECORD_BYTES, SectionPath};
use nervix_execution::{Cancellation, CpuForm, CpuSemaphore, DataKind};
use nervix_models::{ModelKind, PlacedNode};

use super::{PartitionCopies, Result, SectionEdits, holder_rank, key_of, may_share};
use crate::application::backup::BackupError;

impl PartitionCopies<'_> {
    pub(super) async fn lifecycles(&mut self, edits: &mut SectionEdits) -> Result<()> {
        let scheduled = self.scheduled;
        for node in scheduled.nodes() {
            nervix_primitives::task::consume_budget().await;
            let Some(epoch) = self.transitioning(node) else {
                continue;
            };
            if !(node.node.kind().keeps_branch_lifecycle()
                || node.node.kind() == ModelKind::Parametrizer)
            {
                continue;
            }
            let path_of = |unit| {
                SectionPath::branch_lifecycle(
                    scheduled.domain(),
                    node.node.kind(),
                    &node.node.identifier,
                    unit,
                )
            };
            for &unit in node.placement.units.keys() {
                nervix_primitives::task::consume_budget().await;
                let path = path_of(unit);
                let Some(section) = self.sections.get(&path) else {
                    continue;
                };
                let peers = node
                    .placement
                    .units
                    .keys()
                    .copied()
                    .filter(|&other| may_share(epoch, unit, other))
                    .map(path_of)
                    .filter(|other| self.sections.contains_key(other))
                    .collect::<Vec<_>>();
                let Some(largest_peer) = peers
                    .iter()
                    .filter_map(|path| self.sections.get(path).map(|section| section.entry.length))
                    .max()
                else {
                    continue;
                };
                let bytes = section
                    .entry
                    .length
                    .checked_add(largest_peer)
                    .ok_or_else(|| Report::new(BackupError::Encoding))?;
                let working_bytes = bytes
                    .checked_mul(5)
                    .ok_or_else(|| Report::new(BackupError::Encoding))?;
                let working = self
                    .executor()
                    .reserve_allowance(DataKind::Source, working_bytes)
                    .await
                    .change_context(BackupError::Staging)?;
                let (mut record, mut charge): (BranchLifecycleRecord, _) =
                    self.record(&path, MAX_RECORD_BYTES, &working).await?;
                let mut removed = false;
                for peer in peers {
                    nervix_primitives::task::consume_budget().await;
                    if record.branches.is_empty() {
                        break;
                    }
                    let (other, other_charge) =
                        self.record(&peer, MAX_RECORD_BYTES, &working).await?;
                    let node = node.cloned();
                    let previous_count = record.branches.len();
                    (record, charge) = working
                        .run(
                            CpuForm::BySize(CpuSemaphore::Control),
                            charge,
                            move |charge, cancellation| {
                                let _other_charge = other_charge;
                                remove_superseded(
                                    &mut record,
                                    &other,
                                    node.placed(),
                                    cancellation,
                                )?;
                                Ok::<_, Report<BackupError>>((record, charge))
                            },
                        )
                        .await
                        .change_context(BackupError::Staging)??;
                    removed |= record.branches.len() != previous_count;
                }
                if removed {
                    let replacement = self.write_record(path.clone(), record, charge).await?;
                    edits.insert(path, Some(replacement));
                }
            }
        }
        Ok(())
    }
}

fn remove_superseded(
    record: &mut BranchLifecycleRecord,
    other: &BranchLifecycleRecord,
    node: PlacedNode<'_>,
    cancellation: &Cancellation,
) -> Result<()> {
    let hash = ahash::RandomState::new();
    let digest = |entry: &BranchLifecycleEntry| hash.hash_one(entry.key.fields());
    // These are positions within one archived record. A digest orders the positions for lookup;
    // the typed fields always decide equality. The original payload supplies the keys.
    let mut rows = (0..other.branches.len()).collect::<Vec<_>>();
    rows.sort_unstable_by_key(|&row| digest(&other.branches[row]));
    let mut remove = Vec::new();
    for (row, entry) in record.branches.iter().enumerate() {
        cancellation.check().change_context(BackupError::Staging)?;
        let fingerprint = digest(entry);
        let first = rows.partition_point(|&row| digest(&other.branches[row]) < fingerprint);
        let duplicate = rows[first..]
            .iter()
            .map(|&row| &other.branches[row])
            .take_while(|entry| digest(entry) == fingerprint)
            .find(|other| entry.key.fields() == other.key.fields());
        if let Some(duplicate) = duplicate {
            let key = key_of(&entry.key)?.fingerprint();
            let own_rank = holder_rank(node, record.unit, &key, entry.key.inherited_origin());
            let other_rank = holder_rank(node, other.unit, &key, duplicate.key.inherited_origin());
            if (own_rank, entry.last_ingestion, record.unit)
                < (other_rank, duplicate.last_ingestion, other.unit)
            {
                remove.push(row);
            }
        }
    }
    let mut remove = remove.into_iter().peekable();
    let mut rows = 0..record.branches.len();
    record.branches.retain(|_| {
        let row = rows
            .next()
            .assured("each entry has one original row number");
        remove.next_if_eq(&row).is_none()
    });
    Ok(())
}
