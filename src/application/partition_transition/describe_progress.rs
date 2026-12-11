//! Streams a parametrizer's description and its repartition counts.
//!
//! Layer: control plane.
//! - **Owns.** The static description, consecutive records of each ready owner's reports, and
//!   the complete totals after all owners have answered.
//! - **Depends on.** The command's record writer and the typed session progress records.
//! - **Must not know.** How the units are placed or where a node obtains its counts.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "streams observations of a partition transition"
    )
)]

use std::num::NonZeroUsize;

use meticulous::ResultExt as _;
use nervix_client_wire::{DescribeRecord, ParametrizerUnitReport};
use nervix_models::{DomainNodeRef, PartitionTransitionTotals, StateInspectionRejection};

use super::{UnitTransitionMoves, totals_lines};
use crate::application::command_result::{CommandRecordOutput, DescribeRecordWriter};

pub(super) struct ParametrizerProgress<'output, 'command> {
    writer: DescribeRecordWriter<'output, 'command>,
    entity: DomainNodeRef,
    header: Vec<String>,
    max_entries: NonZeroUsize,
}

impl<'output, 'command> ParametrizerProgress<'output, 'command> {
    pub(super) fn new(
        entity: DomainNodeRef,
        header: Vec<String>,
        max_entries: NonZeroUsize,
        output: &'output mut CommandRecordOutput<'command>,
    ) -> Self {
        Self {
            writer: DescribeRecordWriter::new(output),
            entity,
            header,
            max_entries,
        }
    }

    pub(super) async fn start(&mut self, unit_count: usize) {
        let unit_count = u64::try_from(unit_count).assured("the scheduled unit count fits u64");
        self.writer
            .start_bounded(
                self.entity.clone(),
                unit_count,
                std::mem::take(&mut self.header),
                self.max_entries,
            )
            .await;
    }

    pub(super) async fn owner(&mut self, units: &[UnitTransitionMoves]) {
        let Some(first) = units.first() else {
            return;
        };
        let owner = &first.owner;
        self.writer
            .write_chunks(units, self.max_entries, |chunk| {
                let mut units = Vec::with_capacity(chunk.len());
                let mut lines = Vec::with_capacity(chunk.len());
                for report in chunk {
                    units.push(ParametrizerUnitReport {
                        unit: report.unit.clone(),
                        result: report.counts,
                    });
                    lines.push(report.describe_line());
                }
                DescribeRecord::ParametrizerOwner {
                    owner: owner.clone(),
                    units,
                    lines,
                }
            })
            .await;
    }

    pub(super) async fn totals(
        &mut self,
        totals: Result<PartitionTransitionTotals, StateInspectionRejection>,
    ) {
        self.writer
            .write(DescribeRecord::ParametrizerTotals {
                result: totals,
                lines: totals_lines(totals),
            })
            .await;
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::{future::ready, num::NonZeroU64};

    use meticulous::OptionExt as _;
    use nervix_client_wire::{Reply, ReplyBody, RequestId, SessionLimitSettings, SessionLimits};
    use nervix_models::{
        ClusterNodeName, DomainName, MAX_NAME_LEN, ModelKind, ModelName, NodeRef, NodeUnitRef,
        Unit, UnitPartitionCounts,
    };

    use super::*;
    use crate::application::command_result::CommandRecord;

    #[nervix_primitives::test]
    async fn session_limits_split_description_and_owner_records_without_losing_lines() {
        let frame_bytes = NonZeroUsize::new(SessionLimits::OPENING.frame_bytes())
            .assured("the minimum frame size is positive");
        let max_entries = NonZeroUsize::new(2).assured("the fixture holds two entries");
        let limits = SessionLimits::try_from(SessionLimitSettings {
            frame_bytes,
            transfer_bytes: frame_bytes,
            nesting_depth: NonZeroUsize::new(SessionLimits::OPENING.nesting_depth())
                .assured("the minimum depth is positive"),
            collection_entries: max_entries,
            string_bytes: frame_bytes,
        })
        .assured("a session can use the minimum frame and a small collection");
        let domain = DomainName::parse("payments").assured("the fixture domain is valid");
        let entity = DomainNodeRef::node_in(
            domain,
            ModelKind::Parametrizer,
            ModelName::parse("by_tenant").assured("the fixture name is valid"),
        );
        let owner = ClusterNodeName::parse(&"n".repeat(MAX_NAME_LEN))
            .assured("this is the longest node name the vocabulary permits");
        let node = NodeRef::new(
            ModelKind::Deduplicator,
            ModelName::parse(&"d".repeat(MAX_NAME_LEN))
                .assured("this is the longest model name the vocabulary permits"),
        );
        let counts = UnitPartitionCounts {
            held: u64::MAX,
            claiming: u64::MAX,
            waiting: u64::MAX,
            claimed: u64::MAX,
        };
        // Long names and counts make two units too large in bytes. Each unit on its own fits.
        let units = [65_533, 65_534, 65_535].map(|partition| UnitTransitionMoves {
            unit: NodeUnitRef::new(node.clone(), Unit::partition(partition)),
            owner: Some(owner.clone()),
            counts: Ok(counts),
        });
        let mut received = Vec::new();
        let mut output = |record, _| -> futures_util::future::BoxFuture<'_, _> {
            let CommandRecord::Describe(record) = record else {
                panic!("parametrizer progress only sends DESCRIBE records");
            };
            let reply = Reply {
                request_id: RequestId::new(NonZeroU64::MIN),
                body: ReplyBody::DescribeRecord(Box::new(record.clone())),
            };
            let result = match reply.encode(&limits) {
                Ok(_) => {
                    received.push(record);
                    Ok(())
                }
                Err(_) => Err(StateInspectionRejection::ReplyTooLarge),
            };
            Box::pin(ready(result))
        };

        let header = vec![
            "parametrizer: by_tenant".to_owned(),
            "partition epoch: 2".to_owned(),
            "previous partitions: 4".to_owned(),
        ];
        let mut progress =
            ParametrizerProgress::new(entity, header.clone(), max_entries, &mut output);
        progress.start(units.len()).await;
        progress.owner(&units).await;
        let totals = Err(StateInspectionRejection::NotReady);
        progress.totals(totals).await;

        let [start, details, tail, first, second, third, total] = received.as_slice() else {
            panic!("unexpected records: {received:?}");
        };
        assert!(
            matches!(start, DescribeRecord::Started { unit_count: 3, lines, .. } if lines.is_empty())
        );
        assert_eq!(details.lines(), &header[..2]);
        assert_eq!(tail.lines(), &header[2..]);
        for (record, expected) in [first, second, third].into_iter().zip(&units) {
            assert_eq!(record.lines(), &[expected.describe_line()]);
            let DescribeRecord::ParametrizerOwner {
                owner: Some(reported),
                units,
                ..
            } = record
            else {
                panic!("expected the owner's answer");
            };
            assert_eq!(reported, &owner);
            assert_eq!(
                units,
                &[ParametrizerUnitReport {
                    unit: expected.unit.clone(),
                    result: Ok(counts)
                }]
            );
        }
        assert_eq!(
            total,
            &DescribeRecord::ParametrizerTotals {
                result: totals,
                lines: totals_lines(totals),
            }
        );
    }
}
