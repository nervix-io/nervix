//! Complete memory warnings through JNI and the public Java records.
//!
//! Layer: test harness.
//! - **Owns.** The text of every fact of the warnings, which Java writes from its records and Rust
//!   from the original.
//! - **Depends on.** The actual binding exports, the Java fixtures and the vocabulary's generators.
//! - **Must not know.** Server execution, or how the warnings travel.

use std::fmt::Write as _;

use jni::{jni_sig, jni_str, objects::JValue};
use meticulous::ResultExt as _;
use nervix_arbitrary::{Arbitrary, Domain};
use nervix_client_core::{CommandDisposition, CommandOutcome};
use nervix_client_host as host;
use nervix_models::{MemoryRoomBound, MemoryWarnings, PlanBasis, PlannedMemory};
use nervix_primitives::sync::Arc;

fn outcome(warnings: Option<MemoryWarnings>) -> host::Outcome {
    host::Outcome::new(CommandOutcome {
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
        memory_warnings: warnings.map(Box::new),
        domain_memory: None,
        cluster_status: None,
        sync_report: None,
        user_inspection: None,
    })
}

/// A planned figure as Java writes it.
fn planned(planned: PlannedMemory) -> String {
    format!("{} {}", planned.known_bytes(), planned.is_partial())
}

/// The stable value of a figure's basis.
fn basis_code(basis: PlanBasis) -> i32 {
    match basis {
        PlanBasis::Request => 1,
        PlanBasis::Maximum => 2,
    }
}

/// Every fact of the warnings as Java writes it, with the stable value of each enumeration.
fn warned_text(warnings: &MemoryWarnings) -> String {
    let mut text = "warned\n".to_string();
    for shortfall in &warnings.shortfalls {
        let (bound, group) = match &shortfall.room.bound {
            MemoryRoomBound::Data => (1, "null"),
            MemoryRoomBound::AvailableRam => (2, "null"),
            MemoryRoomBound::ControlGroup(group) => (3, group.path.as_str()),
        };
        writeln!(
            text,
            "server {} {} {}",
            shortfall.server,
            planned(shortfall.planned()),
            planned(shortfall.short_by().unwrap_or(PlannedMemory::NOTHING)),
        )
        .assured("writing to a String cannot fail");
        writeln!(
            text,
            "room {} {bound} {} {group}",
            shortfall.room.bytes,
            shortfall.room.is_complete()
        )
        .assured("writing to a String cannot fail");
        for node in &shortfall.nodes {
            let elsewhere = match &node.elsewhere {
                Some(server) => server.as_str(),
                None => "null",
            };
            writeln!(
                text,
                "node {} {} {} {} {} {elsewhere}",
                node.node.kind.keyword_phrase(),
                node.node.identifier,
                node.units,
                planned(node.planned),
                basis_code(node.basis)
            )
            .assured("writing to a String cannot fail");
        }
    }
    for awaiting in &warnings.awaiting {
        writeln!(
            text,
            "awaiting {} {} {} {}",
            awaiting.node.kind.keyword_phrase(),
            awaiting.node.identifier,
            planned(awaiting.planned),
            basis_code(awaiting.basis)
        )
        .assured("writing to a String cannot fail");
    }
    for crowded in &warnings.crowded {
        writeln!(
            text,
            "crowded {} {} {}",
            crowded.parametrizer, crowded.partitions, crowded.max_branches
        )
        .assured("writing to a String cannot fail");
    }
    text
}

fn check(input: &[u8]) {
    let mut expected = "no warning\n".to_string();
    let mut warnings = None;
    // An outcome of another command carries no warnings.
    if input.first().is_none_or(|choice| !choice.is_multiple_of(8)) {
        let generated = Arbitrary::new(input, Domain::Vocabulary).memory_warnings();
        expected = warned_text(&generated);
        warnings = Some(generated);
    }
    let value = crate::handles::Value::Outcome(Arc::new(outcome(warnings)));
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
                jni_str!("memoryWarnings"),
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
        .assured("the warnings reach the Java records");
}

#[test]
fn bolero_memory_warnings_reach_java_complete() {
    bolero::check!()
        .with_iterations(128)
        .with_max_len(1024)
        .for_each(|input: &[u8]| check(input));
}
