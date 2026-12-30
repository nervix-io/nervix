//! Complete domain memory reports through JNI and the public Java records.
//!
//! Layer: test harness.
//! - **Owns.** Outcomes with generated reports, and the comparison of what Java writes from its
//!   records with the report's own facts.
//! - **Depends on.** The actual binding exports, the Java fixtures and the vocabulary's generators.
//! - **Must not know.** Server execution, or how the report travels.

use jni::{jni_sig, jni_str, objects::JValue};
use meticulous::ResultExt as _;
use nervix_arbitrary::{Arbitrary, Domain, domain_memory_facts};
use nervix_client_host as host;
use nervix_primitives::sync::Arc;

fn check(input: &[u8]) {
    let mut outcome = super::command_reports::completed();
    let mut expected = "no report\n".to_string();
    // An outcome of another command carries no report.
    if input.first().is_none_or(|choice| !choice.is_multiple_of(8)) {
        let memory = Arbitrary::new(input, Domain::Vocabulary).domain_memory();
        expected = domain_memory_facts(&memory);
        outcome.domain_memory = Some(Box::new(memory));
    }
    let value = crate::handles::Value::Outcome(Arc::new(host::Outcome::new(outcome)));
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
                jni_str!("domainMemory"),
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
fn bolero_domain_memory_reaches_java_complete() {
    bolero::check!()
        .with_iterations(128)
        .with_max_len(1024)
        .for_each(|input: &[u8]| check(input));
}
