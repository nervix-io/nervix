//! Complete state change reports through JNI and the public Java records.
//!
//! Layer: test harness.
//! - **Owns.** The text of every fact of a report, which Java writes from its records and Rust from
//!   the original.
//! - **Depends on.** The actual binding exports, the Java fixtures and the vocabulary's generators.
//! - **Must not know.** Server execution, or how a report travels.

use std::fmt::Write as _;

use jni::{jni_sig, jni_str, objects::JValue};
use meticulous::ResultExt as _;
use nervix_arbitrary::{Arbitrary, Domain};
use nervix_client_core::{CommandDisposition, CommandOutcome};
use nervix_client_host as host;
use nervix_models::{
    PartitionChangeOutcome, StateChangeCancellation, StateChangeFailure, StateChangeOperation,
    StateChangeReport, Unit,
};
use nervix_primitives::sync::Arc;

fn outcome(report: Option<StateChangeReport>) -> host::Outcome {
    host::Outcome::new(CommandOutcome {
        execution_reference: None,
        origin: None,
        disposition: CommandDisposition::Failed,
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
        state_change: report.map(Box::new),
        memory_warnings: None,
        domain_memory: None,
        cluster_status: None,
        sync_report: None,
        user_inspection: None,
    })
}

/// A partition's number as Java writes it.
fn partition(unit: Unit) -> String {
    match unit.partition_index() {
        Some(partition) => partition.to_string(),
        None => "null".to_string(),
    }
}

/// The stable value of a failure.
fn failure_code(failure: StateChangeFailure) -> i32 {
    match failure {
        StateChangeFailure::ConditionFailed => 1,
        StateChangeFailure::RowsTooLarge => 2,
        StateChangeFailure::Interrupted => 3,
        StateChangeFailure::Refused => 4,
        StateChangeFailure::AssignmentFailed => 5,
        StateChangeFailure::GuestRefused => 6,
        StateChangeFailure::GuestTrapped => 7,
        StateChangeFailure::GuestLimitExceeded => 8,
        StateChangeFailure::GuestInvalidReply => 9,
        StateChangeFailure::GuestFailed => 10,
    }
}

/// Every fact of a report as Java writes it, with the stable value of each outcome and reason.
fn changed_text(report: &StateChangeReport) -> String {
    let operation = match report.operation {
        StateChangeOperation::Delete => 1,
        StateChangeOperation::Update => 2,
    };
    let mut text = format!(
        "changed {} {} {} {operation}\n",
        report.target.kind.keyword_phrase(),
        report.target.identifier,
        report.table.name()
    );
    for change in &report.partitions {
        let ending = match change.outcome {
            PartitionChangeOutcome::Applied => "1 null null".to_string(),
            PartitionChangeOutcome::Cancelled(cause) => {
                let cause = match cause {
                    StateChangeCancellation::Requested => 1,
                    StateChangeCancellation::LimitPassed => 2,
                    StateChangeCancellation::TargetChanged => 3,
                };
                format!("2 {cause} null")
            }
            PartitionChangeOutcome::Failed(failure) => {
                format!("3 null {}", failure_code(failure))
            }
        };
        writeln!(
            text,
            "partition {} {} {} {} {} {ending}",
            partition(change.unit),
            change.counts.branches_examined,
            change.counts.branches_changed,
            change.counts.rows_changed,
            change.counts.rows_in_flight
        )
        .assured("writing to a String cannot fail");
    }
    for failed in report.failed_branches.shown() {
        let branch = match failed.branch {
            Some(branch) => branch.to_string(),
            None => "null".to_string(),
        };
        writeln!(
            text,
            "failed {} {branch} {}",
            partition(failed.unit),
            failure_code(failed.failure)
        )
        .assured("writing to a String cannot fail");
    }
    writeln!(text, "not shown {}", report.failed_branches.not_shown())
        .assured("writing to a String cannot fail");
    text
}

fn check(input: &[u8]) {
    let mut expected = "unchanged\n".to_string();
    let mut report = None;
    // An outcome of another command carries no report.
    if input.first().is_none_or(|choice| !choice.is_multiple_of(8)) {
        let generated = Arbitrary::new(input, Domain::Vocabulary).state_change_report();
        expected = changed_text(&generated);
        report = Some(generated);
    }
    let value = crate::handles::Value::Outcome(Arc::new(outcome(report)));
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
                jni_str!("stateChange"),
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
        .assured("the report reaches the Java records");
}

#[test]
fn bolero_state_change_reports_reach_java_complete() {
    bolero::check!()
        .with_iterations(128)
        .with_max_len(512)
        .for_each(|input: &[u8]| check(input));
}
