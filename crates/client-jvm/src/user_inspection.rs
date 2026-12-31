//! JNI access to an independently retained cluster user inspection.
//!
//! Layer: edges.
//! - **Owns.** Exact Java user-inspection projections and independent native snapshot handles.
//! - **Depends on.** The shared host user inspection, existing handle leases and JNI.
//! - **Must not know.** Display parsing, password credentials or storage internals.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "projects cluster user inspections to the JVM")
)]

use jni::{
    Env,
    objects::{JClass, JObject, JObjectArray, JString},
    refs::Auto,
    sys::{jint, jlong},
};
use meticulous::OptionExt as _;
use nervix_client_host::{
    Failure, FailureKind, UserAccessStatus, UserInspectionKind, UserInspectionRefusal,
};
use nervix_primitives::sync::Arc;

use crate::{error::Error, handles::Value, marshal};

native!(outcome_user_inspection(handle: long) -> long);
fn outcome_user_inspection<'local>(
    _env: &mut Env<'local>,
    _class: JClass<'local>,
    handle: jlong,
) -> Result<jlong, Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(handle) },
        || {
            Ok(match value!(handle).outcome()?.user_inspection() {
                Some(inspection) => Value::UserInspection(Arc::new(inspection)).into_handle(),
                None => 0,
            })
        },
    )
}

native!(user_inspection_kind(handle: long) -> int);
fn user_inspection_kind<'local>(
    _env: &mut Env<'local>,
    _class: JClass<'local>,
    handle: jlong,
) -> Result<jint, Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(handle) },
        || {
            Ok(match value!(handle).user_inspection()?.kind() {
                UserInspectionKind::Directory => 1,
                UserInspectionKind::CurrentUser => 2,
                UserInspectionKind::Description => 3,
                UserInspectionKind::CreateDeclaration => 4,
                UserInspectionKind::Refused => 5,
            })
        },
    )
}

native!(user_inspection_json(handle: long) -> JString);
fn user_inspection_json<'local>(
    env: &mut Env<'local>,
    _class: JClass<'local>,
    handle: jlong,
) -> Result<JString<'local>, Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(handle) },
        || Ok(env.new_string(value!(handle).user_inspection()?.json())?),
    )
}

macro_rules! optional_string {
    ($name:ident, $getter:ident) => {
        native!($name(handle: long) -> JString);
        fn $name<'local>(
            env: &mut Env<'local>,
            _class: JClass<'local>,
            handle: jlong,
        ) -> Result<JString<'local>, Error> {
            crate::error::guarded(
                // SAFETY: the native call's contract keeps the handle's allocation alive, and
                // the lookup's borrow ends before the call borrows it.
                unsafe { crate::handles::Value::boundary_of(handle) },
                || marshal::string(env, value!(handle).user_inspection()?.$getter()),
            )
        }
    };
}

optional_string!(user_inspection_current_user, current_user);
optional_string!(user_inspection_name, name);
optional_string!(user_inspection_declaration, declaration);
optional_string!(user_inspection_next_after, next_after);
optional_string!(user_inspection_refusal_detail, refusal_detail);

native!(user_inspection_revision(handle: long) -> JObject);
fn user_inspection_revision<'local>(
    env: &mut Env<'local>,
    _class: JClass<'local>,
    handle: jlong,
) -> Result<JObject<'local>, Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(handle) },
        || crate::inspection::optional_unsigned(env, value!(handle).user_inspection()?.revision()),
    )
}

native!(user_inspection_status(handle: long) -> int);
fn user_inspection_status<'local>(
    _env: &mut Env<'local>,
    _class: JClass<'local>,
    handle: jlong,
) -> Result<jint, Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(handle) },
        || {
            Ok(match value!(handle).user_inspection()?.status() {
                Some(UserAccessStatus::Enabled) => 1,
                Some(UserAccessStatus::Disabled) => 2,
                None => 0,
            })
        },
    )
}

native!(user_inspection_refusal(handle: long) -> int);
fn user_inspection_refusal<'local>(
    _env: &mut Env<'local>,
    _class: JClass<'local>,
    handle: jlong,
) -> Result<jint, Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(handle) },
        || {
            Ok(match value!(handle).user_inspection()?.refusal() {
                Some(UserInspectionRefusal::InvalidLimit) => 1,
                Some(UserInspectionRefusal::UserNotFound) => 2,
                Some(UserInspectionRefusal::ReplyTooLarge) => 3,
                None => 0,
            })
        },
    )
}

native!(user_inspection_policy_revision(handle: long) -> JObject);
fn user_inspection_policy_revision<'local>(
    env: &mut Env<'local>,
    _class: JClass<'local>,
    handle: jlong,
) -> Result<JObject<'local>, Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(handle) },
        || {
            crate::inspection::optional_unsigned(
                env,
                value!(handle).user_inspection()?.policy_revision(),
            )
        },
    )
}

native!(user_inspection_users(handle: long) -> [JObject]);
fn user_inspection_users<'local>(
    env: &mut Env<'local>,
    _class: JClass<'local>,
    handle: jlong,
) -> Result<JObjectArray<'local>, Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(handle) },
        || {
            let value = value!(handle);
            let users = value.user_inspection()?.users();
            let length = users.len().checked_mul(2).ok_or_else(|| {
                Failure::new(
                    FailureKind::InvalidArgument,
                    "the user directory array exceeds this host's size",
                )
            })?;
            marshal::count(length)?;
            let entries = JObjectArray::<JObject>::new(env, length, JObject::null())?;
            for (index, entry) in users.iter().enumerate() {
                let offset = index
                    .checked_mul(2)
                    .assured("the complete double-width array length fits this host");
                let name = Auto::new(env.new_string(entry.name.as_str())?);
                let status = Auto::new(env.new_string(entry.status.as_str())?);
                let name_obj: &JObject<'_> = name.as_ref();
                let status_obj: &JObject<'_> = status.as_ref();
                entries.set_element(env, offset, name_obj)?;
                entries.set_element(env, offset + 1, status_obj)?;
            }
            Ok(entries)
        },
    )
}

native!(user_inspection_labels(handle: long) -> [JObject]);
fn user_inspection_labels<'local>(
    env: &mut Env<'local>,
    _class: JClass<'local>,
    handle: jlong,
) -> Result<JObjectArray<'local>, Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(handle) },
        || {
            let value = value!(handle);
            let Some(labels) = value.user_inspection()?.labels() else {
                return Ok(JObjectArray::<JObject>::null());
            };
            let length = labels.len().checked_mul(2).ok_or_else(|| {
                Failure::new(
                    FailureKind::InvalidArgument,
                    "the label entry array exceeds this host's size",
                )
            })?;
            marshal::count(length)?;
            let entries = JObjectArray::<JObject>::new(env, length, JObject::null())?;
            for (index, (key, val)) in labels.iter().enumerate() {
                let offset = index
                    .checked_mul(2)
                    .assured("the complete double-width array length fits this host");
                let key = Auto::new(env.new_string(key.as_str())?);
                let val = Auto::new(env.new_string(val)?);
                let key_obj: &JObject<'_> = key.as_ref();
                let val_obj: &JObject<'_> = val.as_ref();
                entries.set_element(env, offset, key_obj)?;
                entries.set_element(env, offset + 1, val_obj)?;
            }
            Ok(entries)
        },
    )
}

#[cfg(all(test, feature = "jvm-tests"))]
pub(crate) const METHODS: &[jni::NativeMethod] = &[
    outcome_user_inspection::METHOD,
    user_inspection_kind::METHOD,
    user_inspection_json::METHOD,
    user_inspection_current_user::METHOD,
    user_inspection_name::METHOD,
    user_inspection_declaration::METHOD,
    user_inspection_next_after::METHOD,
    user_inspection_refusal_detail::METHOD,
    user_inspection_revision::METHOD,
    user_inspection_status::METHOD,
    user_inspection_refusal::METHOD,
    user_inspection_policy_revision::METHOD,
    user_inspection_users::METHOD,
    user_inspection_labels::METHOD,
];
