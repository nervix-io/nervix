//! JNI flat state-table views and independently retained verified Row frame handles.
//!
//! Layer: edges.
//! - **Owns.** Checked state-table metadata, columns, schema and frame access over JNI.
//! - **Depends on.** The shared host inspection owner and JNI leases.
//! - **Must not know.** State storage, cursor encoding, paging policy or row encoding.

use jni::{
    Env,
    objects::{JClass, JString},
    sys::{jboolean, jint, jlong},
};
use nervix_client_host::{Failure, FailureKind};
use nervix_primitives::sync::Arc;

use crate::{error::Error, handles::Value, marshal};

fn require_table(
    inspection: &nervix_client_host::Inspection,
) -> Result<&nervix_client_core::wire::StateTablePage, Error> {
    inspection.table().ok_or_else(|| {
        Error::from(Failure::new(
            FailureKind::InvalidArgument,
            "the inspection is not a flat state table",
        ))
    })
}

fn require_column(
    inspection: &nervix_client_host::Inspection,
    index: jint,
) -> Result<&nervix_client_core::wire::StateTableColumn, Error> {
    let index = marshal::size(index, "column")?;
    require_table(inspection)?
        .columns
        .get(index)
        .ok_or_else(|| {
            Error::from(Failure::new(
                FailureKind::InvalidArgument,
                "the state table has no column at that index",
            ))
        })
}

native!(inspection_has_table(handle: long) -> boolean);
fn inspection_has_table<'local>(
    _env: &mut Env<'local>,
    _class: JClass<'local>,
    handle: jlong,
) -> Result<jboolean, Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(handle) },
        || Ok(value!(handle).inspection()?.table().is_some()),
    )
}

native!(inspection_table_name(handle: long) -> JString);
fn inspection_table_name<'local>(
    env: &mut Env<'local>,
    _class: JClass<'local>,
    handle: jlong,
) -> Result<JString<'local>, Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(handle) },
        || {
            let inspection = value!(handle).inspection()?;
            Ok(env.new_string(require_table(inspection)?.table.as_str())?)
        },
    )
}

native!(inspection_table_rows(handle: long) -> long);
fn inspection_table_rows<'local>(
    _env: &mut Env<'local>,
    _class: JClass<'local>,
    handle: jlong,
) -> Result<jlong, Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(handle) },
        || {
            let inspection = value!(handle).inspection()?;
            Ok(require_table(inspection)?.rows.cast_signed())
        },
    )
}

native!(inspection_table_columns_len(handle: long) -> int);
fn inspection_table_columns_len<'local>(
    _env: &mut Env<'local>,
    _class: JClass<'local>,
    handle: jlong,
) -> Result<jint, Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(handle) },
        || {
            let inspection = value!(handle).inspection()?;
            marshal::count(require_table(inspection)?.columns.len())
        },
    )
}

native!(inspection_table_column_scope(handle: long, column: int) -> int);
fn inspection_table_column_scope<'local>(
    _env: &mut Env<'local>,
    _class: JClass<'local>,
    handle: jlong,
    column: jint,
) -> Result<jint, Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(handle) },
        || {
            let inspection = value!(handle).inspection()?;
            Ok(marshal::inspection_column_scope(
                require_column(inspection, column)?.scope,
            ))
        },
    )
}

native!(inspection_table_column_name(handle: long, column: int) -> JString);
fn inspection_table_column_name<'local>(
    env: &mut Env<'local>,
    _class: JClass<'local>,
    handle: jlong,
    column: jint,
) -> Result<JString<'local>, Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(handle) },
        || {
            let inspection = value!(handle).inspection()?;
            Ok(env.new_string(require_column(inspection, column)?.field.name.as_str())?)
        },
    )
}

native!(inspection_table_column_display_name(handle: long, column: int) -> JString);
fn inspection_table_column_display_name<'local>(
    env: &mut Env<'local>,
    _class: JClass<'local>,
    handle: jlong,
    column: jint,
) -> Result<JString<'local>, Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(handle) },
        || {
            let inspection = value!(handle).inspection()?;
            Ok(env.new_string(require_column(inspection, column)?.display_name())?)
        },
    )
}

native!(inspection_table_schema(handle: long) -> long);
fn inspection_table_schema<'local>(
    _env: &mut Env<'local>,
    _class: JClass<'local>,
    handle: jlong,
) -> Result<jlong, Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(handle) },
        || {
            let schema = value!(handle).inspection()?.table_schema()?;
            Ok(Value::Schema(schema).into_handle())
        },
    )
}

native!(inspection_table_frames_len(handle: long) -> int);
fn inspection_table_frames_len<'local>(
    _env: &mut Env<'local>,
    _class: JClass<'local>,
    handle: jlong,
) -> Result<jint, Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(handle) },
        || {
            let inspection = value!(handle).inspection()?;
            marshal::count(require_table(inspection)?.frames.len())
        },
    )
}

native!(inspection_table_frame(handle: long, frame: int) -> long);
fn inspection_table_frame<'local>(
    _env: &mut Env<'local>,
    _class: JClass<'local>,
    handle: jlong,
    frame: jint,
) -> Result<jlong, Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(handle) },
        || {
            let frame = value!(handle)
                .inspection()?
                .table_row_frame(marshal::size(frame, "frame")?)?;
            Ok(Value::InspectionFrame(Arc::new(frame)).into_handle())
        },
    )
}

#[cfg(all(test, feature = "jvm-tests"))]
pub(super) const METHODS: &[jni::NativeMethod] = &[
    inspection_has_table::METHOD,
    inspection_table_name::METHOD,
    inspection_table_rows::METHOD,
    inspection_table_columns_len::METHOD,
    inspection_table_column_scope::METHOD,
    inspection_table_column_name::METHOD,
    inspection_table_column_display_name::METHOD,
    inspection_table_schema::METHOD,
    inspection_table_frames_len::METHOD,
    inspection_table_frame::METHOD,
];
