//! The drop report's question and answers, as the drain exchange carries them, through the bounded
//! production wire codec.
//!
//! Layer: test harness.
//! - **Owns.** Bounded current report questions, every report answer with discarded work of every
//!   kind for entities of several kinds, every refusal, and their full-value oracles.
//! - **Depends on.** The drop report wire contract, the drain exchange's frames, typed identities
//!   and the bounded executor.
//! - **Must not know.** How a node destroys an entity or what the coordinator answers.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::Executor;
use nervix_models::{ClusterNodeName, DiscardedWorkKind, ModelKind, ModelName};

use super::*;
use crate::{
    DrainExchange, DrainProgress, DrainQuestion, DrainStatus, DrainUpdate, DrainWatch,
    InterconnectDuplexRequest, RelayMessagePosition, RemoteOperationFailure,
    RemoteOperationSubject,
    backup::capture_properties::{assert_round_trip, property_runtime},
};

const DISCARDED_KINDS: [DiscardedWorkKind; 6] = [
    DiscardedWorkKind::UndeliveredRecords,
    DiscardedWorkKind::HeldRows,
    DiscardedWorkKind::WaitingRecords,
    DiscardedWorkKind::WaitingMessages,
    DiscardedWorkKind::RetainedPayloads,
    DiscardedWorkKind::UnprocessedMessages,
];

const ENTITY_KINDS: [ModelKind; 6] = [
    ModelKind::Emitter,
    ModelKind::Reorderer,
    ModelKind::WindowProcessor,
    ModelKind::Correlator,
    ModelKind::Relay,
    ModelKind::Ingestor,
];

#[derive(Debug, bolero::TypeGenerator)]
struct DropReportWireCase {
    node: u16,
    epoch: u64,
    fence: u64,
    revision: u64,
    items: [u64; 8],
    entity: u8,
}

impl DropReportWireCase {
    fn coordination(&self) -> CoordinationIdentity {
        let node = ClusterNodeName::parse(&format!("node-{}", self.node))
            .assured("a generated decimal suffix makes a valid node name");
        CoordinationIdentity::new(node, self.epoch.max(1), self.fence)
    }

    fn domain(&self) -> DomainName {
        DomainName::parse(&format!("dropping_{}", self.node))
            .assured("a generated decimal suffix makes a valid domain name")
    }

    /// Scalar counts and a relay range whose first and last positions survive the wire.
    fn discarded(&self) -> NodeDropReport {
        let mut discarded = Vec::new();
        for (index, kind) in DISCARDED_KINDS.into_iter().enumerate() {
            let position = usize::from(self.entity)
                .checked_add(index)
                .assured("a byte and an index below eight fit usize");
            let entity_kind = ENTITY_KINDS[position % ENTITY_KINDS.len()];
            let entity = ModelName::parse(&format!("entity_{}_{index}", self.entity))
                .assured("a generated decimal suffix makes a valid model name");
            discarded.push(DiscardedWork {
                entity_kind,
                entity,
                kind,
                items: self.items[index],
            });
        }
        let rows = self.items[7] % 1024;
        let index = self.fence.min(
            u64::MAX
                .checked_sub(rows)
                .assured("a bounded span fits u64"),
        );
        let span = RelayMessagePosition::new([self.entity; 16], index)
            .span(rows)
            .assured("the property leaves room for the range");
        NodeDropReport {
            counts: discarded,
            relay_messages: vec![DroppedRelayMessages {
                relay: ModelName::parse("held_relay").assured("a literal relay name"),
                spans: vec![span],
            }],
        }
    }

    fn failures(&self) -> [RemoteOperationFailure; 4] {
        let subject = RemoteOperationSubject::domain(&self.domain());
        [
            RemoteOperationFailure::rejected(subject.clone()),
            RemoteOperationFailure::unavailable(subject.clone()),
            RemoteOperationFailure::not_ready(subject.clone()),
            RemoteOperationFailure::failed(
                subject,
                "the drop report was asked by a node that is not the leader".to_string(),
            ),
        ]
    }
}

#[test]
fn bolero_entity_drop_report_round_trip() {
    let runtime = property_runtime();
    bolero::check!()
        .with_iterations(128)
        .with_max_len(1024)
        .with_type::<DropReportWireCase>()
        .for_each(|case| {
            runtime.block_on(async {
                let executor = Executor::default();
                let class = <DrainExchange as InterconnectDuplexRequest>::CLASS;
                for revision in [0, u64::MAX, case.revision] {
                    for through_revision in [None, Some(revision), Some(u64::MAX)] {
                        nervix_primitives::task::consume_budget().await;
                        let request = DropReportRequest {
                            coordination: case.coordination(),
                            domain: case.domain(),
                            revision,
                            through_revision,
                        };
                        let question = DrainQuestion::Watch(DrainWatch::DropReport(request));
                        assert_round_trip(&executor, class, question).await;
                    }
                }
                let mut full_width = case.discarded();
                for discarded in &mut full_width.counts {
                    discarded.items = u64::MAX;
                }
                for answer in [
                    DropReportAnswer::Unknown,
                    DropReportAnswer::Reported(NodeDropReport::default()),
                    DropReportAnswer::Reported(case.discarded()),
                    DropReportAnswer::Reported(full_width.clone()),
                ] {
                    nervix_primitives::task::consume_budget().await;
                    let progress = DrainProgress {
                        coordination: case.coordination(),
                        update: DrainUpdate::Answered(Ok(DrainStatus::DropReport(answer))),
                    };
                    assert_round_trip(&executor, class, progress).await;
                }
                for failure in case.failures() {
                    nervix_primitives::task::consume_budget().await;
                    let progress = DrainProgress {
                        coordination: case.coordination(),
                        update: DrainUpdate::Answered(Err(failure)),
                    };
                    assert_round_trip(&executor, class, progress).await;
                }
            });
        });
}
