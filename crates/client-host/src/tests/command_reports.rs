//! Complete reports rebuilt from the views every binding reads them through.
//!
//! Layer: test harness.
//! - **Owns.** Rebuilding a drop report and a stop report from their views alone, and the property
//!   that holds the views of all three reports to the complete originals.
//! - **Depends on.** The production views and the vocabulary's test generators.
//! - **Must not know.** Any host language, or how a report travels.

mod sync_report;

use std::collections::BTreeMap;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_arbitrary::{Arbitrary, Domain};
use nervix_client_core::{CommandDisposition, CommandOutcome};
use nervix_models::{
    ClusterNodeName, DomainName, DomainStopReport, ModelKind, ModelName, NodeRef, NodeStopReport,
    StopCuts, StopRequestId,
};
use strum::IntoEnumIterator as _;
use sync_report::rebuilt_sync;

use crate::{
    DiscardedWorkKind, DropReport, Outcome, StopCut, StopCutKind, StopCutReason, StopEnding,
    StopReport,
};

pub(super) fn completed() -> CommandOutcome {
    CommandOutcome {
        execution_reference: None,
        origin: None,
        disposition: CommandDisposition::Completed {
            already_existed: false,
        },
        message: String::new(),
        diagnostics: Vec::new(),
        statements: Vec::new(),
        transaction: None,
        transaction_admission: None,
        inspection: None,
        state: None,
        entity_labels: None,
        node_inspection: None,
        user_inspection: None,
        resource: None,
        subscription: None,
        resource_upload: None,
        backup: None,
        restore: None,
        drop_report: None,
        stop_report: None,
        state_change: None,
        memory_warnings: None,
        domain_memory: None,
        cluster_status: None,
        sync_report: None,
    }
}

/// The kind a view names as `phrase`.
pub(super) fn model_kind(phrase: &str) -> ModelKind {
    ModelKind::iter()
        .find(|kind| kind.keyword_phrase() == phrase)
        .assured("a view names a kind by its keywords")
}

pub(super) fn model_name(name: &str) -> ModelName {
    ModelName::parse(name).assured("a view names an entity by its valid name")
}

fn discarded_work_kind(kind: DiscardedWorkKind) -> nervix_models::DiscardedWorkKind {
    match kind {
        DiscardedWorkKind::UndeliveredRecords => {
            nervix_models::DiscardedWorkKind::UndeliveredRecords
        }
        DiscardedWorkKind::HeldRows => nervix_models::DiscardedWorkKind::HeldRows,
        DiscardedWorkKind::WaitingRecords => nervix_models::DiscardedWorkKind::WaitingRecords,
        DiscardedWorkKind::WaitingMessages => nervix_models::DiscardedWorkKind::WaitingMessages,
        DiscardedWorkKind::RetainedPayloads => nervix_models::DiscardedWorkKind::RetainedPayloads,
        DiscardedWorkKind::RelayMessages => nervix_models::DiscardedWorkKind::RelayMessages,
        DiscardedWorkKind::UnprocessedMessages => {
            nervix_models::DiscardedWorkKind::UnprocessedMessages
        }
    }
}

fn stop_cut_kind(kind: StopCutKind) -> nervix_models::StopCutKind {
    match kind {
        StopCutKind::NodeWorkInMotion => nervix_models::StopCutKind::NodeWorkInMotion,
        StopCutKind::RelayBatchesInMotion => nervix_models::StopCutKind::RelayBatchesInMotion,
        StopCutKind::RelayAdmitting => nervix_models::StopCutKind::RelayAdmitting,
        StopCutKind::EmitterRecordsInMotion => nervix_models::StopCutKind::EmitterRecordsInMotion,
        StopCutKind::PublishOnTheWire => nervix_models::StopCutKind::PublishOnTheWire,
        StopCutKind::ReordererRows => nervix_models::StopCutKind::ReordererRows,
        StopCutKind::CorrelatorRecords => nervix_models::StopCutKind::CorrelatorRecords,
        StopCutKind::RequiredWaitMessages => nervix_models::StopCutKind::RequiredWaitMessages,
        StopCutKind::EmitterUndelivered => nervix_models::StopCutKind::EmitterUndelivered,
        StopCutKind::BranchLimitEntry => nervix_models::StopCutKind::BranchLimitEntry,
        StopCutKind::RelayBatches => nervix_models::StopCutKind::RelayBatches,
        StopCutKind::NodeBatches => nervix_models::StopCutKind::NodeBatches,
        StopCutKind::IngestorPauseBuffer => nervix_models::StopCutKind::IngestorPauseBuffer,
    }
}

fn stop_cut_reason(reason: StopCutReason) -> nervix_models::StopCutReason {
    match reason {
        StopCutReason::Enforcement => nervix_models::StopCutReason::Enforcement,
        StopCutReason::NotSavedYet => nervix_models::StopCutReason::NotSavedYet,
        StopCutReason::SessionEnded => nervix_models::StopCutReason::SessionEnded,
    }
}

/// The report a drop view shows, checking that the view lists it in the report's order.
fn rebuilt_drop(report: &DropReport) -> nervix_models::DropReport {
    let mut entities = BTreeMap::new();
    for entity in report.entities() {
        let node = NodeRef::new(model_kind(entity.kind()), model_name(entity.name()));
        let mut discarded = BTreeMap::new();
        for work in entity.discarded() {
            let kind = discarded_work_kind(work.kind);
            if let Some((latest, _)) = discarded.last_key_value() {
                assert!(*latest < kind, "a view lists each kind once, in order");
            }
            discarded.insert(kind, work.items);
        }
        if let Some((latest, _)) = entities.last_key_value() {
            assert!(*latest < node, "a view lists each entity once, in order");
        }
        entities.insert(node, discarded);
    }
    nervix_models::DropReport {
        entities,
        unreported: report.unreported().iter().cloned().collect(),
    }
}

fn rebuilt_cut(cut: &StopCut) -> nervix_models::StopCut {
    let kind = stop_cut_kind(cut.kind);
    assert_eq!(stop_cut_reason(cut.reason), kind.reason());
    nervix_models::StopCut {
        entity: NodeRef::new(model_kind(cut.entity_kind()), model_name(cut.entity())),
        kind,
        items: cut.items,
    }
}

/// The report a stop view shows, checking that the view lists its nodes in the report's order.
fn rebuilt_stop(report: &StopReport) -> nervix_models::StopReport {
    let request = report.enforcing_request().cloned();
    let ending = match report.ending() {
        StopEnding::Completed => {
            assert_eq!(request, None);
            nervix_models::StopEnding::Completed
        }
        StopEnding::EnforcedByOperator => nervix_models::StopEnding::Enforced {
            by: StopRequestId::Operator(request.assured("an operator's enforcement names it")),
        },
        StopEnding::EnforcedByLicensing => {
            assert_eq!(request, None);
            nervix_models::StopEnding::Enforced {
                by: StopRequestId::Licensing,
            }
        }
    };
    let mut nodes = BTreeMap::new();
    for node in report.nodes() {
        let name = ClusterNodeName::parse(node.node()).assured("a view names a node validly");
        let teardown = match node.cuts() {
            Some(cuts) => {
                let listed = cuts.iter().map(rebuilt_cut).collect::<Vec<_>>();
                let cuts = StopCuts::from(listed.clone());
                assert_eq!(
                    cuts.list(),
                    listed,
                    "a view lists each entity and kind once, in order"
                );
                NodeStopReport::Reported { cuts }
            }
            None => NodeStopReport::Unreported,
        };
        if let Some((latest, _)) = nodes.last_key_value() {
            assert!(*latest < name, "a view lists each node once, in order");
        }
        nodes.insert(name, teardown);
    }
    nervix_models::StopReport {
        domain: DomainName::parse(report.domain()).assured("a view names its domain validly"),
        ending,
        teardown: DomainStopReport { nodes },
    }
}

fn check(input: &[u8; 1024]) {
    let mut arbitrary = Arbitrary::new(input, Domain::Vocabulary);
    let drop_report = arbitrary.drop_report();
    let stop_report = arbitrary.stop_report();
    let sync_report = arbitrary.sync_report();
    let outcome = Outcome::new(CommandOutcome {
        drop_report: Some(Box::new(drop_report.clone())),
        stop_report: Some(Box::new(stop_report.clone())),
        sync_report: Some(Box::new(sync_report.clone())),
        ..completed()
    });
    let dropped = outcome
        .drop_report()
        .assured("the outcome carries its drop report");
    let stopped = outcome
        .stop_report()
        .assured("the outcome carries its stop report");
    let synced = outcome
        .sync_report()
        .assured("the outcome carries its sync report");
    // A view stays whole once its outcome is gone.
    drop(outcome);
    assert_eq!(rebuilt_drop(&dropped), drop_report);
    assert_eq!(rebuilt_stop(&stopped), stop_report);
    assert_eq!(rebuilt_sync(&synced), sync_report);
}

#[test]
fn an_outcome_without_a_report_shows_none() {
    let outcome = Outcome::new(completed());
    assert!(outcome.drop_report().is_none());
    assert!(outcome.stop_report().is_none());
    assert!(outcome.sync_report().is_none());
}

#[test]
fn bolero_command_report_views_preserve_complete_reports() {
    bolero::check!().with_type::<[u8; 1024]>().for_each(check);
}
