//! The embedded-JVM boundary checks and current-value representation properties.
//!
//! Layer: test harness.
//! - **Owns.** One embedded JVM, JNI method registration and complete Java round-trip oracles.
//! - **Depends on.** The actual binding exports, Java 21 fixtures and Bolero.
//! - **Must not know.** Server execution or alternate representations of the client protocol.

use jni::{Env, InitArgsBuilder, JNIVersion, JavaVM, jni_sig, jni_str, objects::JValue};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_host::{Failure, FailureKind};
use nervix_primitives::sync::blocking::OnceLock;

static VM: OnceLock<JavaVM> = OnceLock::new();

#[path = "../../../tests/common/native_inspection.rs"]
mod inspection_fixture;

mod cluster_status;
mod command_reports;
mod domain_memory;
mod memory_warnings;
mod state_change;

fn inspection_object<'local>(
    env: &mut Env<'local>,
    inspection: nervix_client_host::Inspection,
) -> jni::errors::Result<jni::objects::JObject<'local>> {
    let handle = crate::handles::Value::Inspection(nervix_primitives::sync::Arc::new(inspection))
        .into_handle();
    // The production Handle constructor owns this allocation and its construction-failure cleanup.
    env.new_object(
        jni_str!("io/nervix/client/Nervix$Inspection"),
        jni_sig!("(J)V"),
        &[JValue::Long(handle)],
    )
}

#[test]
fn a_wire_row_result_reaches_the_jvm_as_a_typed_submission() {
    use nervix_client_core::{
        ProducerOutcome,
        wire::{
            Reply, ReplyBody, ServerMessage, SessionLimits, SubmissionRowsAssembly, VerifiedFrame,
        },
    };
    use nervix_client_host::SubmissionOutcome;
    use nervix_primitives::sync::Arc;

    let frame = VerifiedFrame::verify(
        bytes::Bytes::from_static(include_bytes!(
            "../../client-wire/conformance/server_submission_rows.nxsm"
        )),
        &SessionLimits::DEFAULT,
    )
    .assured("the current corpus contains a verified producer reply");
    let ServerMessage::Reply(Reply {
        body: ReplyBody::SubmissionRowsPart(part),
        ..
    }) = ServerMessage::decode(&frame).assured("the producer reply decodes")
    else {
        panic!("the fixture contains a typed row result part");
    };
    let row_count = part.row_count;
    let mut malformed = (*part).clone();
    malformed.incomplete[1].row = malformed.incomplete[0].row;
    assert!(SubmissionRowsAssembly::start(malformed, row_count).is_err());
    let rows = SubmissionRowsAssembly::start(*part, row_count)
        .assured("the ordered part is valid")
        .finish()
        .assured("the fixture supplies every entry");
    let outcome = SubmissionOutcome::new(ProducerOutcome::Rows(Box::new(rows)));

    vm().attach_current_thread(|env| -> jni::errors::Result<()> {
        let handle = crate::handles::Value::Submission(Arc::new(outcome)).into_handle();
        let object = env.new_object(
            jni_str!("io/nervix/client/Nervix$Submission"),
            jni_sig!("(J)V"),
            &[JValue::Long(handle)],
        )?;
        let checked = env.call_static_method(
            jni_str!("io/nervix/client/Properties"),
            jni_str!("submissionRows"),
            jni_sig!("(Lio/nervix/client/Nervix$Submission;)V"),
            &[JValue::Object(object.as_ref())],
        );
        if checked.is_err() {
            env.exception_describe();
            env.exception_clear();
        }
        checked?;
        Ok(())
    })
    .assured("the JVM reads the complete typed row results");
}

#[test]
fn inspection_metadata_and_frames_outlive_their_java_parents() {
    use nervix_client_core::wire::{StateInspectionResult, StateInspectionStage};
    use nervix_client_host::Inspection;
    use nervix_models::Unit;

    vm().attach_current_thread(|env| -> jni::errors::Result<()> {
        let state = inspection_fixture::page(
            Unit::try_instance(Unit::MAX_INSTANCE_INDEX)
                .assured("the largest instance index is valid"),
            StateInspectionStage::Stored,
            u64::MAX,
        );
        let json = env.new_string(state.to_json())?;
        let StateInspectionResult::Page(page) = &state.result else {
            panic!("the fixture is a page");
        };
        let frame = env.byte_array_from_slice(page.units[0].sections[0].frames[0].bytes())?;
        let object = inspection_object(env, Inspection::new(state))?;
        let result = env.call_static_method(
            jni_str!("io/nervix/client/Properties"),
            jni_str!("inspectionPage"),
            jni_sig!("(Lio/nervix/client/Nervix$Inspection;Ljava/lang/String;[BJ)V"),
            &[
                JValue::Object(object.as_ref()),
                JValue::Object(json.as_ref()),
                JValue::Object(frame.as_ref()),
                JValue::Long(Unit::MAX_INSTANCE_INDEX.cast_signed()),
            ],
        );
        if result.is_err() {
            env.exception_describe();
            env.exception_clear();
        }
        result?;
        for (index, reason) in inspection_fixture::REJECTIONS.into_iter().enumerate() {
            let state = inspection_fixture::refused_with_detail(reason, "offered tables: record");
            let json = env.new_string(state.to_json())?;
            let object = inspection_object(env, Inspection::new(state))?;
            let result = env.call_static_method(
                jni_str!("io/nervix/client/Properties"),
                jni_str!("inspectionRefused"),
                jni_sig!("(Lio/nervix/client/Nervix$Inspection;Ljava/lang/String;I)V"),
                &[
                    JValue::Object(object.as_ref()),
                    JValue::Object(json.as_ref()),
                    JValue::Int(i32::try_from(index + 1).assured("twelve refusal codes fit i32")),
                ],
            );
            if result.is_err() {
                env.exception_describe();
                env.exception_clear();
            }
            result?;
        }
        let table_state = inspection_fixture::table(true, 99);
        let table_json = env.new_string(table_state.to_json())?;
        let StateInspectionResult::Table(table_page) = &table_state.result else {
            panic!("the fixture is a state table");
        };
        let table_frame = env.byte_array_from_slice(table_page.frames[0].bytes())?;
        let table_object = inspection_object(env, Inspection::new(table_state))?;
        let table_result = env.call_static_method(
            jni_str!("io/nervix/client/Properties"),
            jni_str!("inspectionTable"),
            jni_sig!("(Lio/nervix/client/Nervix$Inspection;Ljava/lang/String;[B)V"),
            &[
                JValue::Object(table_object.as_ref()),
                JValue::Object(table_json.as_ref()),
                JValue::Object(table_frame.as_ref()),
            ],
        );
        if table_result.is_err() {
            env.exception_describe();
            env.exception_clear();
        }
        table_result?;
        Ok(())
    })
    .assured(
        "inspection metadata, exact bytes and retained Java views preserve the shared envelope",
    );
}

unsafe extern "C" {
    fn atexit(callback: extern "C" fn()) -> std::ffi::c_int;
}

extern "C" fn stop_vm() {
    if let Some(vm) = VM.get() {
        // SAFETY: libtest has joined every test thread before process exit. All JNI scopes and
        // local references have ended; no Rust thread calls Java in the background. Registering
        // after JVM creation runs this callback before HotSpot's C++ static destructors. The VM
        // and its static method caches are never accessed again after this callback.
        if unsafe { vm.destroy() }.is_err() {
            std::process::abort();
        }
    }
}

fn vm() -> &'static JavaVM {
    VM.get_or_init(|| {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let artifacts = match std::env::var_os("NERVIX_CLIENT_JVM_TEST_ARTIFACTS") {
            Some(path) => root.join(path),
            None => root.join("target/client-conformance/java"),
        };
        let jar = artifacts.join("nervix-client.jar");
        assert!(
            jar.is_file(),
            "run just build-client-jvm-tests before embedding the JVM (missing {})",
            jar.display()
        );
        let classpath = format!(
            "-Djava.class.path={}:{}",
            jar.display(),
            artifacts.join("tests").display()
        );
        let args = InitArgsBuilder::new()
            .version(JNIVersion::V21)
            .option("-Xcheck:jni")
            .option("-Xms16m")
            .option("-Xmx64m")
            .option("-XX:+UseSerialGC")
            .option(classpath)
            .build()
            .assured("the test's JVM options are valid");
        let vm = JavaVM::new(args).assured("a Java 21 JVM is installed");
        vm.attach_current_thread(|env| -> jni::errors::Result<()> {
            let class = env.find_class(jni_str!("io/nervix/client/Native"))?;
            for methods in [
                crate::METHODS,
                crate::batches::METHODS,
                crate::clocks::METHODS,
                crate::cluster_status::METHODS,
                crate::command_reports::METHODS,
                crate::completion::METHODS,
                crate::endpoints::METHODS,
                crate::events::METHODS,
                crate::inspection::METHODS,
                crate::entity_labels::METHODS,
                crate::user_inspection::METHODS,
                crate::inspection::UNIT_METHODS,
                crate::inspection::SECTION_METHODS,
                crate::inspection::TABLE_METHODS,
                crate::sessions::METHODS,
                crate::state_change::METHODS,
                crate::memory_warnings::METHODS,
                crate::domain_memory::METHODS,
            ] {
                // SAFETY: Every descriptor comes from native_method!'s checked static export,
                // with JClass as its second argument. Registering this harness's implementations
                // makes ordinary and sanitizer properties execute the same authored JNI code;
                // the jar still supplies the production Java classes and library loader.
                unsafe { env.register_native_methods(&class, methods)? };
            }
            Ok(())
        })
        .assured("the Java declarations match every checked JNI export");
        // SAFETY: stop_vm has the C callback ABI, captures no stack state and does not unwind.
        // This owns only the embedded test JVM; a Java application owns its normal VM lifecycle.
        assert_eq!(unsafe { atexit(stop_vm) }, 0);
        vm
    })
}

fn property(method: &jni::strings::JNIStr, input: &[u8]) {
    vm().attach_current_thread(|env| -> jni::errors::Result<()> {
        let input = env.byte_array_from_slice(input)?;
        let result = env.call_static_method(
            jni_str!("io/nervix/client/Properties"),
            method,
            jni_sig!("([B)V"),
            &[JValue::Object(input.as_ref())],
        );
        if result.is_err() {
            env.exception_describe();
            env.exception_clear();
        }
        result?;
        Ok(())
    })
    .assured("the complete Java representation round trip holds");
}

#[test]
fn bolero_columns_round_trip_through_jni() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(1024)
        .for_each(|input: &[u8]| property(jni_str!("columnsRoundTrip"), input));
}

#[test]
fn bolero_field_descriptions_round_trip_through_jni() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(256)
        .for_each(|input: &[u8]| property(jni_str!("fieldsRoundTrip"), input));
}

fn check_failure(env: &mut Env<'_>, kind: FailureKind, index: usize) -> jni::errors::Result<()> {
    let message = "a typed cause: its complete diagnostic chain";
    let failure = Failure::new(kind, message);
    let raised = crate::error::Error::from(failure).raise(env);
    assert!(matches!(raised, jni::errors::Error::JavaException));
    let exception = env
        .exception_occurred()
        .assured("raising a host failure installs an exception");
    env.exception_clear();
    let value = env
        .call_method(
            &exception,
            jni_str!("kind"),
            jni_sig!("()Lio/nervix/client/Nervix$FailureKind;"),
            &[],
        )?
        .l()?;
    let code = env
        .call_method(&value, jni_str!("code"), jni_sig!("()I"), &[])?
        .i()?;
    assert_eq!(
        code,
        i32::try_from(index + 1).assured("fourteen failure kinds fit i32")
    );
    let text = exception.get_message(env)?;
    assert_eq!(text.to_string(), message);
    Ok(())
}

#[test]
fn every_failure_kind_keeps_its_classification_and_message() {
    let kinds = [
        FailureKind::InvalidArgument,
        FailureKind::Connect,
        FailureKind::Transport,
        FailureKind::Uncertain,
        FailureKind::Rejected,
        FailureKind::Deadline,
        FailureKind::Cancelled,
        FailureKind::Overflow,
        FailureKind::Protocol,
        FailureKind::Type,
        FailureKind::Closed,
        FailureKind::Interrupted,
        FailureKind::ReopenRequired,
        FailureKind::Fatal,
    ];
    vm().attach_current_thread(|env| -> jni::errors::Result<()> {
        for (index, kind) in kinds.into_iter().enumerate() {
            check_failure(env, kind, index)?;
        }
        Ok(())
    })
    .assured("every host failure projects to its Java class");
}

#[test]
fn a_panic_in_a_native_call_becomes_the_fatal_failure() {
    let guarded = crate::error::guarded(None, || -> Result<(), crate::error::Error> {
        panic!("injected panic in a native call")
    });
    let Err(crate::error::Error::Host(failure)) = guarded else {
        panic!("a panic in a native call ends it with a host failure");
    };
    assert_eq!(failure.kind(), FailureKind::Fatal);
    assert_eq!(
        failure.message(),
        "a defect in the Nervix client ended this session in a call of the Java binding; the \
         session cannot be used again, and the process should stop"
    );
}

/// A test-owned allocation is an independent native lease for the duration of its JNI call.
struct TestHandle(jni::sys::jlong);

impl Drop for TestHandle {
    fn drop(&mut self) {
        // SAFETY: The test uniquely owns this allocation, releases it once, and keeps it alive
        // until the synchronous JNI call and every borrowed read of the host value have returned.
        unsafe { crate::handles::Value::release(self.0) }
            .assured("the test owns a live allocation");
    }
}

fn restoration(
    env: &mut Env<'_>,
    value: crate::handles::Value,
    method: &jni::strings::JNIStr,
    cause: i32,
) -> jni::errors::Result<()> {
    let handle = TestHandle(value.into_handle());
    let restored = env
        .call_static_method(
            jni_str!("io/nervix/client/Native"),
            method,
            jni_sig!("(J)Ljava/lang/Object;"),
            &[JValue::Long(handle.0)],
        )?
        .l()?;
    let message = env
        .call_method(
            &restored,
            jni_str!("message"),
            jni_sig!("()Ljava/lang/String;"),
            &[],
        )?
        .l()?;
    let message = jni::objects::JString::cast_local(env, message)?;
    assert_eq!(
        message.try_to_string(env)?,
        "restore refused: precise cause"
    );
    let wait = env
        .call_method(
            &restored,
            jni_str!("restorationWait"),
            jni_sig!("()Lio/nervix/client/Nervix$RestorationWait;"),
            &[],
        )?
        .l()?;
    assert_eq!(
        JavaConstant::read(env, &wait)?,
        JavaConstant::expected(4, "RETRY")
    );
    let retry_after = env
        .call_method(
            &restored,
            jni_str!("retryAfterNanos"),
            jni_sig!("()Ljava/lang/Long;"),
            &[],
        )?
        .l()?;
    let retry_after = env
        .call_method(&retry_after, jni_str!("longValue"), jni_sig!("()J"), &[])?
        .j()?;
    assert_eq!(retry_after, 7_000_000_009);
    let restored_cause = env
        .call_method(
            &restored,
            jni_str!("cause"),
            jni_sig!("()Lio/nervix/client/Nervix$RestorationCause;"),
            &[],
        )?
        .l()?;
    let code = env
        .call_method(&restored_cause, jni_str!("code"), jni_sig!("()I"), &[])?
        .i()?;
    assert_eq!(
        code, cause,
        "the record decodes the cause the binding marshalled"
    );
    Ok(())
}

#[test]
fn restoration_events_keep_the_complete_message_and_physical_wait() {
    use nervix_client_core::{
        DomainClockEvent, DomainClockRestorationFailure, SubscriptionEvent,
        SubscriptionRestorationFailure,
    };
    use nervix_primitives::sync::Arc;
    vm().attach_current_thread(|env| -> jni::errors::Result<()> {
        let clock = DomainClockEvent::RestorationFailed(DomainClockRestorationFailure {
            domain: "example".try_into().assured("the domain name is valid"),
            cause: nervix_client_core::DomainClockRestorationCause::InTransaction,
            message: "restore refused: precise cause".into(),
            wait: nervix_client_core::RestorationWait::Retry {
                after: std::time::Duration::from_nanos(7_000_000_009),
            },
        });
        restoration(
            env,
            crate::handles::Value::ClockEvent(Arc::new(nervix_client_host::ClockEvent::new(clock))),
            jni_str!("clockEventRestoration"),
            1,
        )?;
        let event = SubscriptionEvent::RestorationFailed(SubscriptionRestorationFailure {
            subscription: nervix_client_core::wire::SubscriptionHandle {
                name: "events"
                    .try_into()
                    .assured("the subscription name is valid"),
                generation: std::num::NonZeroU64::new(u64::MAX)
                    .assured("the generation is nonzero"),
            },
            cause: nervix_client_core::SubscriptionRestorationCause::Unavailable,
            message: "restore refused: precise cause".into(),
            wait: nervix_client_core::RestorationWait::Retry {
                after: std::time::Duration::from_nanos(7_000_000_009),
            },
        });
        let event =
            nervix_client_host::Event::new(event).assured("the restoration event needs no rows");
        restoration(
            env,
            crate::handles::Value::Event(Arc::new(event)),
            jni_str!("eventRestoration"),
            5,
        )?;
        Ok(())
    })
    .assured("both restoration event kinds retain their cause, message and wait through JNI");
}

/// The stable code and Java name of the enum constant a notice accessor returned.
#[derive(Debug, PartialEq, Eq)]
struct JavaConstant {
    code: i32,
    name: String,
}

impl JavaConstant {
    fn expected(code: i32, name: &str) -> Self {
        Self {
            code,
            name: name.to_string(),
        }
    }

    fn read(env: &mut Env<'_>, constant: &jni::objects::JObject<'_>) -> jni::errors::Result<Self> {
        let code = env
            .call_method(constant, jni_str!("code"), jni_sig!("()I"), &[])?
            .i()?;
        let name = env
            .call_method(
                constant,
                jni_str!("name"),
                jni_sig!("()Ljava/lang/String;"),
                &[],
            )?
            .l()?;
        let name = jni::objects::JString::cast_local(env, name)?;
        Ok(Self {
            code,
            name: name.try_to_string(env)?,
        })
    }
}

/// A Java notice as its public accessors read it.
#[derive(Debug, PartialEq, Eq)]
struct JavaNotice {
    level: JavaConstant,
    kind: JavaConstant,
    message: Option<String>,
    error_class: Option<String>,
    error_node_kind: Option<String>,
    error_node: Option<String>,
}

impl JavaNotice {
    /// Projects `notice` through the binding and reads the Java value back.
    fn project(
        env: &mut Env<'_>,
        notice: &nervix_client_host::Notice,
    ) -> jni::errors::Result<Self> {
        let object = match crate::notices::notice(env, notice) {
            Ok(object) => object,
            Err(error) => return Err(error.raise(env)),
        };
        let level = env
            .call_method(
                &object,
                jni_str!("level"),
                jni_sig!("()Lio/nervix/client/Nervix$NoticeLevel;"),
                &[],
            )?
            .l()?;
        let kind = env
            .call_method(
                &object,
                jni_str!("kind"),
                jni_sig!("()Lio/nervix/client/Nervix$NoticeKind;"),
                &[],
            )?
            .l()?;
        Ok(Self {
            level: JavaConstant::read(env, &level)?,
            kind: JavaConstant::read(env, &kind)?,
            message: Self::text(env, &object, jni_str!("message"))?,
            error_class: Self::text(env, &object, jni_str!("errorClass"))?,
            error_node_kind: Self::text(env, &object, jni_str!("errorNodeKind"))?,
            error_node: Self::text(env, &object, jni_str!("errorNode"))?,
        })
    }

    fn text(
        env: &mut Env<'_>,
        notice: &jni::objects::JObject<'_>,
        accessor: &jni::strings::JNIStr,
    ) -> jni::errors::Result<Option<String>> {
        let value = env
            .call_method(notice, accessor, jni_sig!("()Ljava/lang/String;"), &[])?
            .l()?;
        if value.is_null() {
            return Ok(None);
        }
        let value = jni::objects::JString::cast_local(env, value)?;
        Ok(Some(value.try_to_string(env)?))
    }
}

fn host_notice(
    level: nervix_client_core::wire::NoticeLevel,
    kind: nervix_client_core::wire::NoticeKind,
    message: &str,
    error: Option<nervix_models::ReportedError>,
) -> nervix_client_host::Notice {
    let notice = nervix_client_core::wire::ServerNotice {
        level,
        kind,
        message: message.to_string(),
        error,
    };
    nervix_client_host::Notice::new(nervix_client_core::ServerEvent::from(notice))
}

#[test]
fn a_runtime_notice_crosses_jni_with_the_class_and_producing_node_of_its_error() {
    use nervix_client_core::wire::{NoticeKind, NoticeLevel};
    use nervix_models::{MessageErrorClass, ModelKind, ModelName, NodeRef, ReportedError};
    let text = "window_processor 'hourly' message error in domain 'shop': the row is too wide";
    let error = ReportedError {
        class: MessageErrorClass::LIMIT,
        node: NodeRef::new(
            ModelKind::WindowProcessor,
            ModelName::parse("hourly").assured("the node name is valid"),
        ),
    };
    let notice = host_notice(NoticeLevel::Error, NoticeKind::Runtime, text, Some(error));
    vm().attach_current_thread(|env| -> jni::errors::Result<()> {
        assert_eq!(
            JavaNotice::project(env, &notice)?,
            JavaNotice {
                level: JavaConstant::expected(3, "ERROR"),
                kind: JavaConstant::expected(4, "RUNTIME"),
                message: Some(text.to_string()),
                error_class: Some("limit".to_string()),
                error_node_kind: Some("window_processor".to_string()),
                error_node: Some("hourly".to_string()),
            }
        );
        Ok(())
    })
    .assured("a runtime notice keeps its level, kind, text and reported error through JNI");
}

#[test]
fn every_notice_level_and_kind_crosses_jni_as_its_java_constant_without_an_error() {
    use nervix_client_core::wire::{NoticeKind, NoticeLevel};
    let levels = [
        (NoticeLevel::Info, JavaConstant::expected(1, "INFO")),
        (NoticeLevel::Warning, JavaConstant::expected(2, "WARNING")),
        (NoticeLevel::Error, JavaConstant::expected(3, "ERROR")),
    ];
    let kinds = [
        (
            NoticeKind::Membership,
            JavaConstant::expected(1, "MEMBERSHIP"),
        ),
        (
            NoticeKind::Leadership,
            JavaConstant::expected(2, "LEADERSHIP"),
        ),
        (
            NoticeKind::ClusterParameters,
            JavaConstant::expected(3, "CLUSTER_PARAMETERS"),
        ),
        (NoticeKind::Runtime, JavaConstant::expected(4, "RUNTIME")),
        (
            NoticeKind::ControlPlane,
            JavaConstant::expected(5, "CONTROL_PLANE"),
        ),
        (
            NoticeKind::Licensing,
            JavaConstant::expected(6, "LICENSING"),
        ),
    ];
    let text = "node-2 joined the cluster: Δ incarnation";
    vm().attach_current_thread(|env| -> jni::errors::Result<()> {
        for (level, java_level) in &levels {
            for (kind, java_kind) in &kinds {
                let notice = host_notice(*level, *kind, text, None);
                assert_eq!(
                    JavaNotice::project(env, &notice)?,
                    JavaNotice {
                        level: JavaConstant::expected(java_level.code, &java_level.name),
                        kind: JavaConstant::expected(java_kind.code, &java_kind.name),
                        message: Some(text.to_string()),
                        error_class: None,
                        error_node_kind: None,
                        error_node: None,
                    }
                );
            }
        }
        Ok(())
    })
    .assured("every level and kind reads as its Java constant, with no error on the notice");
}

#[test]
fn an_ended_subscription_reads_its_end_reason_and_another_kind_refuses_it() {
    use nervix_client_core::{
        SubscriptionEvent, SubscriptionInterruption,
        wire::{SubscriptionEndReason, SubscriptionEnded, SubscriptionHandle},
    };
    use nervix_primitives::sync::Arc;
    fn handle() -> SubscriptionHandle {
        SubscriptionHandle {
            name: "events".try_into().assured("the name is valid"),
            generation: std::num::NonZeroU64::new(1).assured("the generation is nonzero"),
        }
    }
    vm().attach_current_thread(|env| -> jni::errors::Result<()> {
        for (reason, code) in [
            (SubscriptionEndReason::RelayRemoved, 1),
            (SubscriptionEndReason::RelayChanged, 2),
        ] {
            let ended = SubscriptionEvent::Ended(SubscriptionEnded {
                subscription: handle(),
                reason,
                message: "the relay is gone".to_string(),
            });
            let event = nervix_client_host::Event::new(ended).assured("an end needs no rows");
            let event = TestHandle(crate::handles::Value::Event(Arc::new(event)).into_handle());
            let read = env
                .call_static_method(
                    jni_str!("io/nervix/client/Native"),
                    jni_str!("eventEnd"),
                    jni_sig!("(J)I"),
                    &[JValue::Long(event.0)],
                )?
                .i()?;
            assert_eq!(read, code);
        }
        let interrupted = SubscriptionEvent::Interrupted(SubscriptionInterruption {
            subscription: handle(),
        });
        let event = nervix_client_host::Event::new(interrupted).assured("a gap needs no rows");
        let event = TestHandle(crate::handles::Value::Event(Arc::new(event)).into_handle());
        let read = env.call_static_method(
            jni_str!("io/nervix/client/Native"),
            jni_str!("eventEnd"),
            jni_sig!("(J)I"),
            &[JValue::Long(event.0)],
        );
        assert!(read.is_err());
        let exception = env
            .exception_occurred()
            .assured("the wrong event kind raises its typed exception");
        env.exception_clear();
        assert!(
            env.is_instance_of(
                exception,
                jni_str!("io/nervix/client/Nervix$TypeMismatchException")
            )?,
            "only an ended subscription carries an end reason"
        );
        Ok(())
    })
    .assured("an end reason crosses JNI as its Java code");
}

#[test]
fn a_loss_event_refuses_column_reads_before_interpreting_its_loss_count() {
    use nervix_client_core::{
        SubscriptionEvent,
        wire::{SubscriptionDeliveryLost, SubscriptionHandle},
    };
    use nervix_primitives::sync::Arc;
    vm().attach_current_thread(|env| -> jni::errors::Result<()> {
        let lost = SubscriptionEvent::DeliveryLost(SubscriptionDeliveryLost {
            subscription: SubscriptionHandle {
                name: "events".try_into().assured("the name is valid"),
                generation: std::num::NonZeroU64::new(1).assured("the generation is nonzero"),
            },
            dropped_rows: std::num::NonZeroU64::new(u64::MAX).assured("the loss count is nonzero"),
        });
        let event = nervix_client_host::Event::new(lost).assured("a loss event needs no row frame");
        let handle = TestHandle(crate::handles::Value::Event(Arc::new(event)).into_handle());
        let read = env.call_static_method(
            jni_str!("io/nervix/client/Native"),
            jni_str!("eventStates"),
            jni_sig!("(JII)[B"),
            &[JValue::Long(handle.0), JValue::Int(1), JValue::Int(0)],
        );
        assert!(read.is_err());
        let exception = env
            .exception_occurred()
            .assured("the wrong event kind raises its typed exception");
        env.exception_clear();
        assert!(
            env.is_instance_of(
                exception,
                jni_str!("io/nervix/client/Nervix$TypeMismatchException")
            )?,
            "a loss count is no column size: reject its event kind before allocating or narrowing \
             it"
        );
        Ok(())
    })
    .assured("the JNI read returns the host's event-kind failure");
}
