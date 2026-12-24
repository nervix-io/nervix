//! JNI access to the report of a statement that changed a state table, copied into Java records.
//!
//! Layer: edges.
//! - **Owns.** The array encoding of what the statement changed in each partition and of the
//!   branches on which it went wrong, which the Java records are built from.
//! - **Depends on.** The shared host report and JNI.
//! - **Must not know.** Command text, or how a change runs.
//!
//! An array encodes a record's fields in their declared order. An absent value is a null reference,
//! and an absent code among numbers is zero, which no enumeration uses.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "projects state change reports to the JVM")
)]

use jni::{
    Env,
    objects::{JClass, JObject, JObjectArray},
    refs::Auto,
    sys::jlong,
};
use nervix_client_host::{FailedBranchChange, PartitionStateChange};

use crate::{
    command_reports::{objects, put},
    error::Error,
    inspection::optional_unsigned,
    marshal,
};

native!(outcome_state_change(handle: long) -> [JObject]);
fn outcome_state_change<'local>(
    env: &mut Env<'local>,
    _class: JClass<'local>,
    handle: jlong,
) -> Result<JObjectArray<'local>, Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(handle) },
        || {
            let Some(report) = value!(handle).outcome()?.state_change() else {
                return Ok(JObjectArray::<JObject>::null());
            };
            let entity_kind = Auto::new(env.new_string(report.entity_kind())?);
            let entity = Auto::new(env.new_string(report.entity())?);
            let table = Auto::new(env.new_string(report.table())?);
            let numbers = Auto::new(marshal::longs(
                env,
                &[
                    marshal::state_change_operation(report.operation()).into(),
                    report.failed_branches_not_shown().cast_signed(),
                ],
            )?);
            let partitions = report.partitions();
            let encoded_partitions = objects(env, partitions.len())?;
            for (index, change) in partitions.iter().enumerate() {
                let encoded = Auto::new(partition_change(env, change)?);
                put(env, &encoded_partitions, index, encoded.as_ref())?;
            }
            let encoded_partitions = Auto::new(encoded_partitions);
            let failed = report.failed_branches();
            let encoded_failed = objects(env, failed.len())?;
            for (index, branch) in failed.iter().enumerate() {
                let encoded = Auto::new(failed_branch(env, branch)?);
                put(env, &encoded_failed, index, encoded.as_ref())?;
            }
            let encoded_failed = Auto::new(encoded_failed);
            let fields = objects(env, 6)?;
            put(env, &fields, 0, entity_kind.as_ref())?;
            put(env, &fields, 1, entity.as_ref())?;
            put(env, &fields, 2, table.as_ref())?;
            put(env, &fields, 3, numbers.as_ref())?;
            put(env, &fields, 4, encoded_partitions.as_ref())?;
            put(env, &fields, 5, encoded_failed.as_ref())?;
            Ok(fields)
        },
    )
}

/// One partition as its number and its counts followed by the codes of its outcome, its
/// cancellation and its failure.
fn partition_change<'local>(
    env: &mut Env<'local>,
    change: &PartitionStateChange,
) -> Result<JObjectArray<'local>, Error> {
    let partition = Auto::new(optional_unsigned(env, change.partition().map(u64::from))?);
    let cancellation = change
        .cancellation()
        .map(marshal::state_change_cancellation);
    let failure = change.failure().map(marshal::state_change_failure);
    let numbers = Auto::new(marshal::longs(
        env,
        &[
            change.branches_examined().cast_signed(),
            change.branches_changed().cast_signed(),
            change.rows_changed().cast_signed(),
            change.rows_in_flight().cast_signed(),
            marshal::partition_change_outcome(change.outcome()).into(),
            cancellation.unwrap_or(0).into(),
            failure.unwrap_or(0).into(),
        ],
    )?);
    let fields = objects(env, 2)?;
    put(env, &fields, 0, partition.as_ref())?;
    put(env, &fields, 1, numbers.as_ref())?;
    Ok(fields)
}

/// One failed branch as its partition's number, its fingerprint and the code of its failure.
fn failed_branch<'local>(
    env: &mut Env<'local>,
    failed: &FailedBranchChange,
) -> Result<JObjectArray<'local>, Error> {
    let partition = Auto::new(optional_unsigned(env, failed.partition().map(u64::from))?);
    let failure = marshal::state_change_failure(failed.failure());
    let failure = Auto::new(marshal::longs(env, &[failure.into()])?);
    let fields = objects(env, 3)?;
    put(env, &fields, 0, partition.as_ref())?;
    if let Some(branch) = failed.branch() {
        let branch = Auto::new(env.byte_array_from_slice(branch)?);
        put(env, &fields, 1, branch.as_ref())?;
    }
    put(env, &fields, 2, failure.as_ref())?;
    Ok(fields)
}

#[cfg(all(test, feature = "jvm-tests"))]
pub(crate) const METHODS: &[jni::NativeMethod] = &[outcome_state_change::METHOD];
