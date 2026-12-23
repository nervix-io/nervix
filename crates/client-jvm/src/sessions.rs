//! Sessions, connection options, prepared executions and command outcomes.
//!
//! Layer: edges.
//! - **Owns.** The JNI projection of the host's options, commands, cancellation and completion.
//! - **Depends on.** The shared client host and JNI strings and arrays.
//! - **Must not know.** Routing, reconnect policy, execution recovery or the C ABI.

use std::time::Duration;

use jni::{
    jni_sig, jni_str,
    objects::{JLongArray, JObject, JObjectArray, JString, JValue},
    refs::Auto,
    sys::{jdouble, jint, jlong},
};
use nervix_client_core::{DomainName, TlsRequirement};
use nervix_client_host as host;
use nervix_primitives::sync::Arc;
use url::Url;

use crate::{error::Error, handles::Value, marshal};

fn seconds(value: f64, name: &'static str) -> Result<Duration, Error> {
    Duration::try_from_secs_f64(value).map_err(|error| {
        Error::argument(
            name,
            &format!("must be a finite nonnegative number of seconds: {error}"),
        )
    })
}

native!(options_new() -> long);

fn options_new<'local>(
    _env: &mut jni::Env<'local>,
    _class: jni::objects::JClass<'local>,
) -> Result<jlong, crate::error::Error> {
    crate::error::guarded(None, || Ok(Value::Options(Box::default()).into_handle()))
}

native!(options_auth(handle: long, username: JString, password: JString) -> ());

fn options_auth<'local>(
    env: &mut jni::Env<'local>,
    _class: jni::objects::JClass<'local>,
    handle: jlong,
    username: jni::objects::JString<'local>,
    password: jni::objects::JString<'local>,
) -> Result<(), crate::error::Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(handle) },
        || {
            let username = marshal::optional_string(env, &username)?;
            let password = marshal::optional_string(env, &password)?;
            if username.is_some() != password.is_some() {
                return Err(Error::argument(
                    "username",
                    "and password must both be present or both be absent",
                ));
            }
            let options = mutable!(handle).options_mut()?;
            options.username = username;
            options.password = password;
            Ok(())
        },
    )
}

native!(options_tls(handle: long, requirement: int) -> ());

fn options_tls<'local>(
    _env: &mut jni::Env<'local>,
    _class: jni::objects::JClass<'local>,
    handle: jlong,
    requirement: jint,
) -> Result<(), crate::error::Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(handle) },
        || {
            let requirement = match requirement {
                1 => TlsRequirement::Preferred,
                2 => TlsRequirement::Required,
                _ => return Err(Error::argument("tls", "does not name a TLS requirement")),
            };
            mutable!(handle).options_mut()?.tls_requirement = Some(requirement);
            Ok(())
        },
    )
}

native!(options_ca(handle: long, pem: [byte]) -> ());

fn options_ca<'local>(
    env: &mut jni::Env<'local>,
    _class: jni::objects::JClass<'local>,
    handle: jlong,
    pem: jni::objects::JByteArray<'local>,
) -> Result<(), crate::error::Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(handle) },
        || {
            let pem = env.convert_byte_array(pem)?;
            mutable!(handle).options_mut()?.ca_certificate_pem = Some(pem);
            Ok(())
        },
    )
}

native!(options_seeds(handle: long, seeds: [JObject]) -> ());

fn options_seeds<'local>(
    env: &mut jni::Env<'local>,
    _class: jni::objects::JClass<'local>,
    handle: jlong,
    seeds: jni::objects::JObjectArray<'local>,
) -> Result<(), crate::error::Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(handle) },
        || {
            let count = seeds.len(env)?;
            let mut parsed = Vec::with_capacity(count);
            for index in 0..count {
                let value = seeds.get_element(env, index)?;
                let value = Auto::new(JString::cast_local(env, value)?);
                let value = value.try_to_string(env)?;
                let url = Url::parse(&value)
                    .map_err(|error| Error::argument("seeds", &error.to_string()))?;
                parsed.push(url);
            }
            mutable!(handle).options_mut()?.seed_servers = parsed;
            Ok(())
        },
    )
}

native!(options_timeout(handle: long, kind: int, value: double) -> ());

fn options_timeout<'local>(
    _env: &mut jni::Env<'local>,
    _class: jni::objects::JClass<'local>,
    handle: jlong,
    kind: jint,
    value: jdouble,
) -> Result<(), crate::error::Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(handle) },
        || {
            let duration = seconds(value, "timeout")?;
            let options = mutable!(handle).options_mut()?;
            match kind {
                1 => options.connect_timeout = duration,
                2 => options.request_timeout = duration,
                3 => options.retry_timeout = duration,
                4 => options.backup_wait_timeout = duration,
                5 => options.keepalive_interval = duration,
                6 => options.keepalive_timeout = duration,
                7 => options.reset_stream_duration = duration,
                8 => options.connection_attempt_delay = duration,
                _ => {
                    return Err(Error::argument(
                        "timeout",
                        "does not name a connection timeout",
                    ));
                }
            }
            Ok(())
        },
    )
}

native!(options_window(handle: long, kind: int, bytes: long) -> ());

/// Sets the stream (`1`) or connection (`2`) receive window. A window no `u32` holds, zero and
/// negatives included, is refused here; one outside its HTTP/2 bounds is refused at connect.
fn options_window<'local>(
    _env: &mut jni::Env<'local>,
    _class: jni::objects::JClass<'local>,
    handle: jlong,
    kind: jint,
    bytes: jlong,
) -> Result<(), crate::error::Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(handle) },
        || {
            let window = host::Session::byte_bound("bytes", bytes)?;
            let options = mutable!(handle).options_mut()?;
            match kind {
                1 => options.stream_window_bytes = window,
                2 => options.connection_window_bytes = window,
                _ => {
                    return Err(Error::argument("window", "does not name a receive window"));
                }
            }
            Ok(())
        },
    )
}

native!(options_limit(handle: long, kind: int, value: long) -> ());

/// Sets the call queue capacity (`1`), the header list bytes (`2`), the send buffer bytes (`3`),
/// the error-reset streams (`4`), the remembered reset streams (`5`), the data frame budget in
/// thousandths of the connection window (`6`) or the empty DATA frames (`7`). Zero and negatives,
/// and a byte bound, count or share no `u32` holds, are refused here; a call queue beyond the
/// native channel limit is refused at connect.
fn options_limit<'local>(
    _env: &mut jni::Env<'local>,
    _class: jni::objects::JClass<'local>,
    handle: jlong,
    kind: jint,
    value: jlong,
) -> Result<(), crate::error::Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(handle) },
        || {
            let options = mutable!(handle).options_mut()?;
            match kind {
                1 => options.call_queue_capacity = host::Session::queue_capacity("value", value)?,
                2 => options.header_list_bytes = host::Session::byte_bound("value", value)?,
                3 => options.send_buffer_bytes = host::Session::byte_bound("value", value)?,
                4 => options.max_error_reset_streams = host::Session::stream_count("value", value)?,
                5 => {
                    options.remembered_reset_streams = host::Session::stream_count("value", value)?
                }
                6 => options.data_frame_budget_permille = host::Session::permille("value", value)?,
                7 => options.max_empty_data_frames = host::Session::frame_count("value", value)?,
                _ => {
                    return Err(Error::argument("limit", "does not name a connection limit"));
                }
            }
            Ok(())
        },
    )
}

native!(cancel_new() -> long);

fn cancel_new<'local>(
    _env: &mut jni::Env<'local>,
    _class: jni::objects::JClass<'local>,
) -> Result<jlong, crate::error::Error> {
    crate::error::guarded(None, || {
        Ok(Value::Cancel(Arc::new(host::Cancel::default())).into_handle())
    })
}
native!(cancel_deadline(value: double) -> long);

fn cancel_deadline<'local>(
    _env: &mut jni::Env<'local>,
    _class: jni::objects::JClass<'local>,
    value: jdouble,
) -> Result<jlong, crate::error::Error> {
    crate::error::guarded(None, || {
        let token = host::Cancel::with_deadline(seconds(value, "deadline")?)?;
        Ok(Value::Cancel(Arc::new(token)).into_handle())
    })
}
native!(cancel_trigger(handle: long) -> ());

fn cancel_trigger<'local>(
    _env: &mut jni::Env<'local>,
    _class: jni::objects::JClass<'local>,
    handle: jlong,
) -> Result<(), crate::error::Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(handle) },
        || {
            value!(handle).cancel()?.trigger();
            Ok(())
        },
    )
}

native!(connect(server: JString, domain: JString, options: long, token: long) -> long);

fn connect<'local>(
    env: &mut jni::Env<'local>,
    _class: jni::objects::JClass<'local>,
    server: jni::objects::JString<'local>,
    domain: jni::objects::JString<'local>,
    options: jlong,
    token: jlong,
) -> Result<jlong, crate::error::Error> {
    crate::error::guarded(None, || {
        let server = server.try_to_string(env)?;
        let domain = marshal::optional_string(env, &domain)?;
        let options = value!(options).options()?.clone().into_native();
        let session = host::Session::connect(&server, domain.as_deref(), options, cancel!(token))?;
        Ok(Value::Session(session).into_handle())
    })
}

native!(prepare(session: long, query: JString, token: long) -> long);

fn prepare<'local>(
    env: &mut jni::Env<'local>,
    _class: jni::objects::JClass<'local>,
    session: jlong,
    query: jni::objects::JString<'local>,
    token: jlong,
) -> Result<jlong, crate::error::Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(session) },
        || {
            let query = query.try_to_string(env)?;
            let execution = value!(session).session()?.prepare(&query, cancel!(token))?;
            Ok(Value::Execution(Arc::new(execution)).into_handle())
        },
    )
}

native!(execute(session: long, execution: long, token: long) -> long);

fn execute<'local>(
    _env: &mut jni::Env<'local>,
    _class: jni::objects::JClass<'local>,
    session: jlong,
    execution: jlong,
    token: jlong,
) -> Result<jlong, crate::error::Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(session) },
        || {
            let outcome = value!(session)
                .session()?
                .execute(value!(execution).execution()?, cancel!(token))?;
            Ok(Value::Outcome(Arc::new(outcome)).into_handle())
        },
    )
}

native!(next_event(session: long, token: long) -> long);

fn next_event<'local>(
    _env: &mut jni::Env<'local>,
    _class: jni::objects::JClass<'local>,
    session: jlong,
    token: jlong,
) -> Result<jlong, crate::error::Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(session) },
        || {
            let event = value!(session).session()?.next_event(cancel!(token))?;
            Ok(Value::Event(Arc::new(event)).into_handle())
        },
    )
}

native!(next_clock_event(session: long, token: long) -> long);

fn next_clock_event<'local>(
    _env: &mut jni::Env<'local>,
    _class: jni::objects::JClass<'local>,
    session: jlong,
    token: jlong,
) -> Result<jlong, crate::error::Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(session) },
        || {
            let event = value!(session)
                .session()?
                .next_clock_event(cancel!(token))?;
            Ok(Value::ClockEvent(Arc::new(event)).into_handle())
        },
    )
}

native!(next_notice(session: long, token: long) -> JObject);

fn next_notice<'local>(
    env: &mut jni::Env<'local>,
    _class: jni::objects::JClass<'local>,
    session: jlong,
    token: jlong,
) -> Result<jni::objects::JObject<'local>, crate::error::Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(session) },
        || {
            let notice = value!(session).session()?.next_notice(cancel!(token))?;
            crate::notices::notice(env, &notice)
        },
    )
}

native!(domain_clock(session: long, domain: JString) -> long);

fn domain_clock<'local>(
    env: &mut jni::Env<'local>,
    _class: jni::objects::JClass<'local>,
    session: jlong,
    domain: jni::objects::JString<'local>,
) -> Result<jlong, crate::error::Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(session) },
        || {
            let domain = domain.try_to_string(env)?;
            let domain = DomainName::try_from(domain.as_str())
                .map_err(|error| Error::argument("domain", &error.to_string()))?;
            match value!(session).session()?.domain_clock(&domain) {
                Some(clock) => Ok(Value::Clock(Arc::new(clock)).into_handle()),
                None => Ok(0),
            }
        },
    )
}

native!(outcome_disposition(handle: long) -> int);

fn outcome_disposition<'local>(
    _env: &mut jni::Env<'local>,
    _class: jni::objects::JClass<'local>,
    handle: jlong,
) -> Result<jint, crate::error::Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(handle) },
        || {
            Ok(marshal::disposition(
                value!(handle).outcome()?.disposition(),
            ))
        },
    )
}
native!(outcome_upload_failure(handle: long) -> int);

fn outcome_upload_failure<'local>(
    _env: &mut jni::Env<'local>,
    _class: jni::objects::JClass<'local>,
    handle: jlong,
) -> Result<jint, crate::error::Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(handle) },
        || match value!(handle).outcome()?.upload_failure() {
            Some(failure) => Ok(marshal::upload_failure(failure)),
            None => Ok(0),
        },
    )
}

native!(outcome_message(handle: long) -> JString);

fn outcome_message<'local>(
    env: &mut jni::Env<'local>,
    _class: jni::objects::JClass<'local>,
    handle: jlong,
) -> Result<jni::objects::JString<'local>, crate::error::Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(handle) },
        || Ok(env.new_string(&value!(handle).outcome()?.command().message)?),
    )
}
native!(outcome_reference(handle: long) -> JString);

fn outcome_reference<'local>(
    env: &mut jni::Env<'local>,
    _class: jni::objects::JClass<'local>,
    handle: jlong,
) -> Result<jni::objects::JString<'local>, crate::error::Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(handle) },
        || {
            let reference = value!(handle)
                .outcome()?
                .command()
                .execution_reference
                .as_ref()
                .map(|reference| reference.as_str());
            marshal::string(env, reference)
        },
    )
}
native!(outcome_schema(handle: long) -> long);

fn outcome_schema<'local>(
    _env: &mut jni::Env<'local>,
    _class: jni::objects::JClass<'local>,
    handle: jlong,
) -> Result<jlong, crate::error::Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(handle) },
        || match value!(handle).outcome()?.opened_schema() {
            Some(schema) => Ok(Value::Schema(schema.clone()).into_handle()),
            None => Ok(0),
        },
    )
}
native!(outcome_subscription(handle: long) -> JObject);

fn outcome_subscription<'local>(
    env: &mut jni::Env<'local>,
    _class: jni::objects::JClass<'local>,
    handle: jlong,
) -> Result<jni::objects::JObject<'local>, crate::error::Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(handle) },
        || match &value!(handle).outcome()?.command().subscription {
            Some(opened) => crate::events::subscription(env, &opened.subscription),
            None => Ok(JObject::null()),
        },
    )
}

native!(outcome_diagnostics(handle: long) -> [JObject]);

fn outcome_diagnostics<'local>(
    env: &mut jni::Env<'local>,
    _class: jni::objects::JClass<'local>,
    handle: jlong,
) -> Result<jni::objects::JObjectArray<'local>, crate::error::Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(handle) },
        || {
            let diagnostics = &value!(handle).outcome()?.command().diagnostics;
            marshal::count(diagnostics.len())?;
            let array = JObjectArray::<JObject>::new(env, diagnostics.len(), JObject::null())?;
            for (index, diagnostic) in diagnostics.iter().enumerate() {
                let message = Auto::new(env.new_string(&diagnostic.message)?);
                let span = match diagnostic.span {
                    Some(span) => {
                        marshal::longs(env, &[i64::from(span.start()), i64::from(span.end())])?
                    }
                    None => JLongArray::null(),
                };
                let span = Auto::new(span);
                let object = Auto::new(env.new_object(
                    jni_str!("io/nervix/client/Nervix$Diagnostic"),
                    jni_sig!("(Ljava/lang/String;[J)V"),
                    &[
                        JValue::Object(message.as_ref()),
                        JValue::Object(span.as_ref()),
                    ],
                )?);
                array.set_element(env, index, object.as_ref())?;
            }
            Ok(array)
        },
    )
}

native!(outcome_backup(handle: long) -> JObject);

fn outcome_backup<'local>(
    env: &mut jni::Env<'local>,
    _class: jni::objects::JClass<'local>,
    handle: jlong,
) -> Result<jni::objects::JObject<'local>, crate::error::Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(handle) },
        || match &value!(handle).outcome()?.command().backup {
            None => Ok(JObject::null()),
            Some(backup) => {
                let digest = env.byte_array_from_slice(backup.digest.as_bytes())?;
                Ok(env.new_object(
                    jni_str!("io/nervix/client/Nervix$Backup"),
                    jni_sig!("(J[B)V"),
                    &[
                        JValue::Long(backup.total_bytes.get().cast_signed()),
                        JValue::Object(digest.as_ref()),
                    ],
                )?)
            }
        },
    )
}

native!(outcome_restore(handle: long) -> JObject);

fn outcome_restore<'local>(
    env: &mut jni::Env<'local>,
    _class: jni::objects::JClass<'local>,
    handle: jlong,
) -> Result<jni::objects::JObject<'local>, crate::error::Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(handle) },
        || match value!(handle).outcome()?.restore_summary() {
            None => Ok(JObject::null()),
            Some(summary) => Ok(env.new_object(
                jni_str!("io/nervix/client/Nervix$Restore"),
                jni_sig!("(ZJJJZ)V"),
                &[
                    JValue::Bool(summary.dry_run),
                    JValue::Long(summary.domains.cast_signed()),
                    JValue::Long(summary.resource_versions.cast_signed()),
                    JValue::Long(summary.models.cast_signed()),
                    JValue::Bool(summary.failed),
                ],
            )?),
        },
    )
}

#[cfg(all(test, feature = "jvm-tests"))]
pub(crate) const METHODS: &[jni::NativeMethod] = &[
    options_new::METHOD,
    options_auth::METHOD,
    options_tls::METHOD,
    options_ca::METHOD,
    options_seeds::METHOD,
    options_timeout::METHOD,
    options_window::METHOD,
    options_limit::METHOD,
    cancel_new::METHOD,
    cancel_deadline::METHOD,
    cancel_trigger::METHOD,
    connect::METHOD,
    prepare::METHOD,
    execute::METHOD,
    next_event::METHOD,
    next_clock_event::METHOD,
    next_notice::METHOD,
    domain_clock::METHOD,
    outcome_disposition::METHOD,
    outcome_upload_failure::METHOD,
    outcome_message::METHOD,
    outcome_reference::METHOD,
    outcome_schema::METHOD,
    outcome_subscription::METHOD,
    outcome_diagnostics::METHOD,
    outcome_backup::METHOD,
    outcome_restore::METHOD,
];
