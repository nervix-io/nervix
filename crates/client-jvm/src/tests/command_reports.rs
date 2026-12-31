//! Complete drop, stop and sync reports through JNI and the public Java records.
//!
//! Layer: test harness.
//! - **Owns.** The text of every fact of a drop report and a stop report, which Java writes from its
//!   records and Rust from the original, and the property that holds all three reports to it.
//! - **Depends on.** The actual binding exports, the Java fixtures and the vocabulary's generators.
//! - **Must not know.** Server execution, or how a report travels.

mod sync_report;

use std::fmt::Write as _;

use jni::{jni_sig, jni_str, objects::JValue};
use meticulous::ResultExt as _;
use nervix_arbitrary::{Arbitrary, Domain};
use nervix_client_core::{CommandDisposition, CommandOutcome};
use nervix_client_host as host;
use nervix_models::{
    DropReport, NodeStopReport, StopEnding, StopReport, StopRequestId, SyncReport,
};
use nervix_primitives::sync::Arc;
use sync_report::synced_text;

/// A completed command that reported nothing.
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
    let mut outcome = completed();
    outcome.drop_report = drop_report.map(Box::new);
    outcome.stop_report = stop_report.map(Box::new);
    outcome.sync_report = sync_report.map(Box::new);
    host::Outcome::new(outcome)
}

/// Every fact of a drop report as Java writes it, with the stable value of each kind.
fn dropped_text(report: &DropReport) -> String {
    let mut text = String::new();
    for (entity, discarded) in &report.entities {
        write!(
            text,
            "dropped {} {}",
            entity.kind.keyword_phrase(),
            entity.identifier
        )
        .assured("writing to a String cannot fail");
        for (kind, items) in discarded {
            let code = match kind {
                nervix_models::DiscardedWorkKind::UndeliveredRecords => 1,
                nervix_models::DiscardedWorkKind::HeldRows => 2,
                nervix_models::DiscardedWorkKind::WaitingRecords => 3,
                nervix_models::DiscardedWorkKind::WaitingMessages => 4,
                nervix_models::DiscardedWorkKind::RetainedPayloads => 5,
                nervix_models::DiscardedWorkKind::RelayMessages => 6,
                nervix_models::DiscardedWorkKind::UnprocessedMessages => 7,
            };
            write!(text, " {code}={items}").assured("writing to a String cannot fail");
        }
        text.push('\n');
    }
    for node in &report.unreported {
        writeln!(text, "unreported {node}").assured("writing to a String cannot fail");
    }
    text
}

/// Every fact of a stop report as Java writes it, with the stable value of each kind and reason.
fn stopped_text(report: &StopReport) -> String {
    let (ending, request) = match &report.ending {
        StopEnding::Completed => (1, "null"),
        StopEnding::Enforced {
            by: StopRequestId::Operator(reference),
        } => (2, reference.as_str()),
        StopEnding::Enforced {
            by: StopRequestId::Licensing,
        } => (3, "null"),
    };
    let mut text = format!("stopped {} {ending} {request}\n", report.domain);
    for (node, teardown) in &report.teardown.nodes {
        let cuts = match teardown {
            NodeStopReport::Reported { cuts } => cuts,
            NodeStopReport::Unreported => {
                writeln!(text, "node {node} unreported").assured("writing to a String cannot fail");
                continue;
            }
        };
        writeln!(text, "node {node}").assured("writing to a String cannot fail");
        for cut in cuts.list() {
            let kind = match cut.kind {
                nervix_models::StopCutKind::NodeWorkInMotion => 1,
                nervix_models::StopCutKind::RelayBatchesInMotion => 2,
                nervix_models::StopCutKind::RelayAdmitting => 3,
                nervix_models::StopCutKind::EmitterRecordsInMotion => 4,
                nervix_models::StopCutKind::PublishOnTheWire => 5,
                nervix_models::StopCutKind::ReordererRows => 6,
                nervix_models::StopCutKind::CorrelatorRecords => 7,
                nervix_models::StopCutKind::RequiredWaitMessages => 8,
                nervix_models::StopCutKind::EmitterUndelivered => 9,
                nervix_models::StopCutKind::BranchLimitEntry => 10,
                nervix_models::StopCutKind::RelayBatches => 11,
                nervix_models::StopCutKind::NodeBatches => 12,
                nervix_models::StopCutKind::IngestorPauseBuffer => 13,
            };
            let reason = match cut.kind.reason() {
                nervix_models::StopCutReason::Enforcement => 1,
                nervix_models::StopCutReason::NotSavedYet => 2,
                nervix_models::StopCutReason::SessionEnded => 3,
            };
            writeln!(
                text,
                "cut {} {} {kind} {reason} {}",
                cut.entity.kind.keyword_phrase(),
                cut.entity.identifier,
                cut.items
            )
            .assured("writing to a String cannot fail");
        }
    }
    text
}

fn check(input: &[u8]) {
    let mut arbitrary = Arbitrary::new(input, Domain::Vocabulary);
    let choice = input.first().copied().unwrap_or(0);
    let mut expected = String::new();
    let mut drop_report = None;
    if choice & 1 == 0 {
        let report = arbitrary.drop_report();
        expected.push_str(&dropped_text(&report));
        drop_report = Some(report);
    }
    let mut stop_report = None;
    if choice & 2 == 0 {
        let report = arbitrary.stop_report();
        expected.push_str(&stopped_text(&report));
        stop_report = Some(report);
    }
    let mut sync_report = None;
    if choice & 4 == 0 {
        let report = arbitrary.sync_report();
        expected.push_str(&synced_text(&report));
        sync_report = Some(report);
    }
    let outcome = outcome(drop_report, stop_report, sync_report);
    let value = crate::handles::Value::Outcome(Arc::new(outcome));
    super::vm()
        .attach_current_thread(|env| -> jni::errors::Result<()> {
            // The production Handle constructor owns this allocation, and Java closes it.
            let object = env.new_object(
                jni_str!("io/nervix/client/Nervix$Outcome"),
                jni_sig!("(J)V"),
                &[JValue::Long(value.into_handle())],
            )?;
            let result = env.call_static_method(
                jni_str!("io/nervix/client/Properties"),
                jni_str!("reports"),
                jni_sig!("(Lio/nervix/client/Nervix$Outcome;)Ljava/lang/String;"),
                &[JValue::Object(object.as_ref())],
            );
            if result.is_err() {
                env.exception_describe();
                env.exception_clear();
            }
            let text = result?.l()?;
            let text = jni::objects::JString::cast_local(env, text)?;
            assert_eq!(text.try_to_string(env)?, expected);
            Ok(())
        })
        .assured("every report reaches the Java records");
}

#[test]
fn bolero_command_reports_reach_java_complete() {
    bolero::check!()
        .with_iterations(128)
        .with_max_len(1024)
        .for_each(|input: &[u8]| check(input));
}
