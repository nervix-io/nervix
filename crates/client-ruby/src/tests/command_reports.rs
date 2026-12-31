//! The Ruby projection of a drop report and a stop report of every kind.
//!
//! Outside the layer order: a test harness.
//! - **Owns.** Fixture reports, and the Ruby checks that read every fact of them. The module below
//!   this one owns those of a sync report.
//! - **Depends on.** The production report classes, the host views and the vocabulary's reports.
//! - **Must not know.** How a report was collected, or how it travels.

mod sync_report;

use std::collections::{BTreeMap, BTreeSet};

use magnus::{Error, Ruby, function, prelude::*};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_core::{CommandDisposition, CommandExecutionReference, CommandOutcome};
use nervix_client_host as host;
use nervix_models::{
    ClusterNodeName, DiscardedWorkKind, DomainName, DomainStopReport, DropReport, ModelKind,
    ModelName, NodeRef, NodeStopReport, StopCutKind, StopCuts, StopEnding, StopReport,
    StopRequestId, SyncReport,
};

fn node(name: &str) -> ClusterNodeName {
    ClusterNodeName::parse(name).assured("the fixture's cluster node name is valid")
}

fn entity(kind: ModelKind, name: &str) -> NodeRef {
    NodeRef::new(
        kind,
        ModelName::parse(name).assured("the fixture's entity name is valid"),
    )
}

/// A completed command that reported nothing.
pub(super) fn reported_nothing() -> CommandOutcome {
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
        user_inspection: None,
    }
}

fn outcome(
    drop_report: Option<DropReport>,
    stop_report: Option<StopReport>,
    sync_report: Option<SyncReport>,
) -> host::Outcome {
    let mut outcome = reported_nothing();
    outcome.drop_report = drop_report.map(Box::new);
    outcome.stop_report = stop_report.map(Box::new);
    outcome.sync_report = sync_report.map(Box::new);
    host::Outcome::new(outcome)
}

/// A drop of a relay that held nothing and of a reorderer that held work of every kind, which two
/// nodes did not report.
fn dropped() -> crate::command_reports::DropReport {
    let mut held = BTreeMap::new();
    for (items, kind) in [
        (1, DiscardedWorkKind::UndeliveredRecords),
        (2, DiscardedWorkKind::HeldRows),
        (3, DiscardedWorkKind::WaitingRecords),
        (4, DiscardedWorkKind::WaitingMessages),
        (5, DiscardedWorkKind::RetainedPayloads),
        (6, DiscardedWorkKind::RelayMessages),
        (u64::MAX, DiscardedWorkKind::UnprocessedMessages),
    ] {
        held.insert(kind, items);
    }
    let report = DropReport {
        entities: BTreeMap::from([
            (entity(ModelKind::Relay, "summaries"), BTreeMap::new()),
            (entity(ModelKind::Reorderer, "counted"), held),
        ]),
        unreported: BTreeSet::from([node("node-2"), node("node-3")]),
    };
    let report = outcome(Some(report), None, None)
        .drop_report()
        .assured("the fixture's outcome carries the report");
    crate::command_reports::DropReport::new(report)
}

/// A stop that ended as `ending` and cut work of every kind on one node, nothing on another, and an
/// unknown amount on a third.
fn stopped(ending: StopEnding) -> crate::command_reports::StopReport {
    let mut cuts = StopCuts::default();
    for (items, kind) in [
        (1, StopCutKind::NodeWorkInMotion),
        (2, StopCutKind::RelayBatchesInMotion),
        (3, StopCutKind::RelayAdmitting),
        (4, StopCutKind::EmitterRecordsInMotion),
        (5, StopCutKind::PublishOnTheWire),
        (6, StopCutKind::ReordererRows),
        (7, StopCutKind::CorrelatorRecords),
        (8, StopCutKind::RequiredWaitMessages),
        (9, StopCutKind::EmitterUndelivered),
        (10, StopCutKind::BranchLimitEntry),
        (11, StopCutKind::RelayBatches),
        (12, StopCutKind::NodeBatches),
        (u64::MAX, StopCutKind::IngestorPauseBuffer),
    ] {
        cuts.add(entity(ModelKind::Emitter, "published"), kind, items);
    }
    let report = StopReport {
        domain: DomainName::parse("tenant").assured("the fixture's domain name is valid"),
        ending,
        teardown: DomainStopReport {
            nodes: BTreeMap::from([
                (node("node-1"), NodeStopReport::Reported { cuts }),
                (
                    node("node-2"),
                    NodeStopReport::Reported {
                        cuts: StopCuts::default(),
                    },
                ),
                (node("node-3"), NodeStopReport::Unreported),
            ]),
        },
    };
    let report = outcome(None, Some(report), None)
        .stop_report()
        .assured("the fixture's outcome carries the report");
    crate::command_reports::StopReport::new(report)
}

fn completed() -> crate::command_reports::StopReport {
    stopped(StopEnding::Completed)
}

fn enforced() -> crate::command_reports::StopReport {
    let reference = CommandExecutionReference::parse("ruby-stop")
        .assured("the fixture's execution reference is valid");
    stopped(StopEnding::Enforced {
        by: StopRequestId::Operator(reference),
    })
}

fn licensing() -> crate::command_reports::StopReport {
    stopped(StopEnding::Enforced {
        by: StopRequestId::Licensing,
    })
}

pub(super) fn check(ruby: &Ruby) -> Result<(), Error> {
    let fixture = ruby.define_module("RubyCommandReportFixture")?;
    fixture.define_singleton_method("dropped", function!(dropped, 0))?;
    fixture.define_singleton_method("completed", function!(completed, 0))?;
    fixture.define_singleton_method("enforced", function!(enforced, 0))?;
    fixture.define_singleton_method("licensing", function!(licensing, 0))?;
    ruby.eval::<magnus::Value>(
        r#"
nx = Nervix::Client
dropped = RubyCommandReportFixture.dropped
raise 'unreported nodes' unless dropped.unreported == %w[node-2 node-3]
relay, reorderer = dropped.entities
raise 'every entity' unless dropped.entities.length == 2
raise 'an entity that held nothing' unless [relay.kind, relay.name, relay.discarded] == ['RELAY', 'summaries', {}]
raise 'entity identity' unless [reorderer.kind, reorderer.name] == ['REORDERER', 'counted']
kinds = nx::DiscardedWorkKind
expected = {
  kinds::UNDELIVERED_RECORDS => 1, kinds::HELD_ROWS => 2, kinds::WAITING_RECORDS => 3,
  kinds::WAITING_MESSAGES => 4, kinds::RETAINED_PAYLOADS => 5, kinds::RELAY_MESSAGES => 6,
  kinds::UNPROCESSED_MESSAGES => 2**64 - 1
}
raise 'every kind and count' unless reorderer.discarded == expected
endings = nx::StopEnding
{
  RubyCommandReportFixture.completed => [endings::COMPLETED, nil],
  RubyCommandReportFixture.enforced => [endings::ENFORCED_BY_OPERATOR, 'ruby-stop'],
  RubyCommandReportFixture.licensing => [endings::ENFORCED_BY_LICENSING, nil]
}.each do |stopped, (ending, request)|
  raise 'the stopped domain' unless stopped.domain == 'tenant'
  raise 'the ending and its request' unless [stopped.ending, stopped.enforcing_request] == [ending, request]
  raise 'every node' unless stopped.nodes.map(&:node) == %w[node-1 node-2 node-3]
  first, second, third = stopped.nodes
  raise 'a node that cut nothing' unless second.cuts == []
  raise 'a node that did not report' unless third.cuts.nil?
  cuts = nx::StopCutKind
  reasons = nx::StopCutReason
  expected = [
    [cuts::NODE_WORK_IN_MOTION, reasons::ENFORCEMENT, 1], [cuts::RELAY_BATCHES_IN_MOTION, reasons::ENFORCEMENT, 2],
    [cuts::RELAY_ADMITTING, reasons::ENFORCEMENT, 3], [cuts::EMITTER_RECORDS_IN_MOTION, reasons::ENFORCEMENT, 4],
    [cuts::PUBLISH_ON_THE_WIRE, reasons::ENFORCEMENT, 5], [cuts::REORDERER_ROWS, reasons::NOT_SAVED_YET, 6],
    [cuts::CORRELATOR_RECORDS, reasons::NOT_SAVED_YET, 7], [cuts::REQUIRED_WAIT_MESSAGES, reasons::NOT_SAVED_YET, 8],
    [cuts::EMITTER_UNDELIVERED, reasons::NOT_SAVED_YET, 9], [cuts::BRANCH_LIMIT_ENTRY, reasons::NOT_SAVED_YET, 10],
    [cuts::RELAY_BATCHES, reasons::NOT_SAVED_YET, 11], [cuts::NODE_BATCHES, reasons::NOT_SAVED_YET, 12],
    [cuts::INGESTOR_PAUSE_BUFFER, reasons::SESSION_ENDED, 2**64 - 1]
  ]
  raise 'every cut' unless first.cuts.map { |cut| [cut.kind, cut.reason, cut.items] } == expected
  raise 'every cut entity' unless first.cuts.all? { |cut| [cut.entity_kind, cut.entity] == %w[EMITTER published] }
end
GC.start
raise 'a view outlives its report' unless reorderer.discarded.length == 7
"#,
    )?;
    sync_report::check(ruby)
}
