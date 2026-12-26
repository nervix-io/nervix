//! A domain stop's drain and report questions, views and answers, as the drain exchange carries
//! them, through the bounded production wire codec.
//!
//! Layer: test harness.
//! - **Owns.** Bounded current drain questions of every step, node views with entries of every
//!   kind announced and answered, report questions and every report answer, every refusal, and
//!   their full-value oracles.
//! - **Depends on.** The stop wire contracts, the drain exchange's frames, typed identities and
//!   the bounded executor.
//! - **Must not know.** How a node classifies its work or how the stop's owner decides.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::Executor;
use nervix_models::{ClusterNodeName, ModelKind, ModelName, NodeRef, StopCutKind};

use super::*;
use crate::{
    DrainExchange, DrainProgress, DrainQuestion, DrainStatus, DrainUpdate, DrainWatch,
    InterconnectDuplexRequest, RemoteOperationFailure, RemoteOperationSubject,
    backup::capture_properties::{assert_round_trip, property_runtime},
};

const WAIT_KINDS: [StopWaitKind; 13] = [
    StopWaitKind::AdmittingIngestor,
    StopWaitKind::ActiveGenerator,
    StopWaitKind::NodeWork,
    StopWaitKind::RelayBatches,
    StopWaitKind::AdmittingRelay,
    StopWaitKind::EmitterBuffer,
    StopWaitKind::PublishOnTheWire,
    StopWaitKind::AcknowledgementOnTheWay,
    StopWaitKind::RequiredWait,
    StopWaitKind::EmitterRetry,
    StopWaitKind::RelayBatchesHeld,
    StopWaitKind::NodeWorkHeld,
    StopWaitKind::ProcessorHeld,
];

const CUT_KINDS: [StopCutKind; 13] = [
    StopCutKind::NodeWorkInMotion,
    StopCutKind::RelayBatchesInMotion,
    StopCutKind::RelayAdmitting,
    StopCutKind::EmitterRecordsInMotion,
    StopCutKind::PublishOnTheWire,
    StopCutKind::ReordererRows,
    StopCutKind::CorrelatorRecords,
    StopCutKind::RequiredWaitMessages,
    StopCutKind::EmitterUndelivered,
    StopCutKind::BranchLimitEntry,
    StopCutKind::RelayBatches,
    StopCutKind::NodeBatches,
    StopCutKind::IngestorPauseBuffer,
];

const ENTITY_KINDS: [ModelKind; 4] = [
    ModelKind::Emitter,
    ModelKind::Reorderer,
    ModelKind::Relay,
    ModelKind::Ingestor,
];

#[derive(Debug, bolero::TypeGenerator)]
struct StopWireCase {
    node: u16,
    epoch: u64,
    fence: u64,
    began_at_revision: u64,
    start_version: u64,
    counters: [u64; 3],
    items: [u64; WAIT_KINDS.len()],
    cut_items: [u64; CUT_KINDS.len()],
    entity: u8,
}

impl StopWireCase {
    fn coordination(&self) -> CoordinationIdentity {
        let node = ClusterNodeName::parse(&format!("node-{}", self.node))
            .assured("a generated decimal suffix makes a valid node name");
        CoordinationIdentity::new(node, self.epoch.max(1), self.fence)
    }

    fn domain(&self) -> DomainName {
        DomainName::parse(&format!("stopping_{}", self.node))
            .assured("a generated decimal suffix makes a valid domain name")
    }

    fn entity(&self, index: usize) -> NodeRef {
        let position = usize::from(self.entity)
            .checked_add(index)
            .assured("a byte and the index of a kind fit usize");
        let kind = ENTITY_KINDS[position % ENTITY_KINDS.len()];
        let name = ModelName::parse(&format!("entity_{}_{index}", self.entity))
            .assured("a generated decimal suffix makes a valid model name");
        NodeRef::new(kind, name)
    }

    /// A view with one entry of every kind, each for an entity or, for the first, the whole
    /// domain, with the case's counts.
    fn view(&self, items: [u64; WAIT_KINDS.len()], counters: [u64; 3]) -> StopDrainStatus {
        let mut entries = Vec::new();
        for (index, kind) in WAIT_KINDS.into_iter().enumerate() {
            entries.push(StopWaitEntry {
                entity: (index != 0).then(|| self.entity(index)),
                kind,
                items: items[index],
            });
        }
        StopDrainStatus {
            entries,
            flush_obligations: counters[0],
            motion: counters[1],
        }
    }

    /// A cut of every kind with the case's counts, two kinds of each entity.
    fn cuts(&self) -> StopCuts {
        let mut cuts = StopCuts::default();
        for (index, kind) in CUT_KINDS.into_iter().enumerate() {
            cuts.add(self.entity(index / 2), kind, self.cut_items[index]);
        }
        cuts
    }

    fn failures(&self) -> [RemoteOperationFailure; 4] {
        let subject = RemoteOperationSubject::domain(&self.domain());
        [
            RemoteOperationFailure::rejected(subject.clone()),
            RemoteOperationFailure::unavailable(subject.clone()),
            RemoteOperationFailure::not_ready(subject.clone()),
            RemoteOperationFailure::failed(
                subject,
                "this node stopped observing the cluster leadership".to_string(),
            ),
        ]
    }
}

#[test]
fn bolero_domain_stop_messages_round_trip() {
    let runtime = property_runtime();
    bolero::check!()
        .with_iterations(128)
        .with_max_len(1024)
        .with_type::<StopWireCase>()
        .for_each(|case| {
            runtime.block_on(async {
                let executor = Executor::default();
                let class = <DrainExchange as InterconnectDuplexRequest>::CLASS;
                for step in [
                    StopDrainStep::Release,
                    StopDrainStep::Confirm,
                    StopDrainStep::Settle,
                ] {
                    for began_at_revision in [0, u64::MAX, case.began_at_revision] {
                        nervix_primitives::task::consume_budget().await;
                        let request = StopDrainRequest {
                            coordination: case.coordination(),
                            domain: case.domain(),
                            began_at_revision,
                            step,
                        };
                        let question = DrainQuestion::Watch(DrainWatch::StopDrain(request));
                        assert_round_trip(&executor, class, question).await;
                    }
                }
                let mut views = vec![StopDrainStatus::default()];
                for (items, counters) in [
                    ([0; WAIT_KINDS.len()], [0; 3]),
                    ([u64::MAX; WAIT_KINDS.len()], [u64::MAX; 3]),
                    (case.items, case.counters),
                ] {
                    views.push(case.view(items, counters));
                }
                for view in views {
                    nervix_primitives::task::consume_budget().await;
                    for update in [
                        DrainUpdate::Pending(DrainStatus::StopDrain(view.clone())),
                        DrainUpdate::Answered(Ok(DrainStatus::StopDrain(view))),
                    ] {
                        let progress = DrainProgress {
                            coordination: case.coordination(),
                            update,
                        };
                        assert_round_trip(&executor, class, progress).await;
                    }
                }
                for start_version in [0, u64::MAX, case.start_version] {
                    nervix_primitives::task::consume_budget().await;
                    let request = StopReportRequest {
                        coordination: case.coordination(),
                        domain: case.domain(),
                        start_version,
                    };
                    let question = DrainQuestion::Watch(DrainWatch::StopReport(request));
                    assert_round_trip(&executor, class, question).await;
                }
                for answer in [
                    StopReportAnswer::Unknown,
                    StopReportAnswer::Reported(StopCuts::default()),
                    StopReportAnswer::Reported(case.cuts()),
                ] {
                    nervix_primitives::task::consume_budget().await;
                    let progress = DrainProgress {
                        coordination: case.coordination(),
                        update: DrainUpdate::Answered(Ok(DrainStatus::StopReport(answer))),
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
