//! JNI access to the report of a `SYNC`, copied into Java records.
//!
//! Layer: edges.
//! - **Owns.** The array encoding of how a `SYNC` ended, how far each partition came and which
//!   states have no saved form, which the Java records are built from.
//! - **Depends on.** The shared host report and JNI.
//! - **Must not know.** Command text, or how a partition is saved or copied.
//!
//! An array encodes a record's fields in their declared order, and an absent value is a null
//! reference. The enumerated fields and counts of a record travel together as numbers, a list of
//! states as their stable values.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "projects a sync report to the JVM")
)]

use jni::{
    Env,
    objects::{JClass, JLongArray, JObject, JObjectArray},
    refs::Auto,
    sys::{jint, jlong},
};
use nervix_client_host::{OwnershipStateComponent, PartitionSync, SyncWait, UnsavedStates};

use super::{objects, put};
use crate::{error::Error, inspection::optional_unsigned, marshal};

native!(outcome_sync_report(handle: long) -> [JObject]);
fn outcome_sync_report<'local>(
    env: &mut Env<'local>,
    _class: JClass<'local>,
    handle: jlong,
) -> Result<JObjectArray<'local>, Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(handle) },
        || {
            let Some(report) = value!(handle).outcome()?.sync_report() else {
                return Ok(JObjectArray::<JObject>::null());
            };
            let domain = Auto::new(env.new_string(report.domain())?);
            let level: jint = marshal::sync_level(report.level());
            let ending: jint = marshal::sync_ending(report.ending());
            let numbers = Auto::new(marshal::longs(env, &[level.into(), ending.into()])?);
            let replicas = Auto::new(optional_unsigned(
                env,
                report.level_replicas().map(u64::from),
            )?);
            let cancel_after = Auto::new(optional_unsigned(
                env,
                report.cancel_after().map(nervix_client_host::nanos),
            )?);
            let partitions = report.partitions();
            let encoded_partitions = objects(env, partitions.len())?;
            for (index, partition) in partitions.iter().enumerate() {
                let encoded = Auto::new(partition_sync(env, partition)?);
                put(env, &encoded_partitions, index, encoded.as_ref())?;
            }
            let encoded_partitions = Auto::new(encoded_partitions);
            let unsaved = report.unsaved();
            let encoded_unsaved = objects(env, unsaved.len())?;
            for (index, entity) in unsaved.iter().enumerate() {
                let encoded = Auto::new(unsaved_states(env, entity)?);
                put(env, &encoded_unsaved, index, encoded.as_ref())?;
            }
            let encoded_unsaved = Auto::new(encoded_unsaved);
            let fields = objects(env, 6)?;
            put(env, &fields, 0, domain.as_ref())?;
            put(env, &fields, 1, numbers.as_ref())?;
            put(env, &fields, 2, replicas.as_ref())?;
            put(env, &fields, 3, cancel_after.as_ref())?;
            put(env, &fields, 4, encoded_partitions.as_ref())?;
            put(env, &fields, 5, encoded_unsaved.as_ref())?;
            Ok(fields)
        },
    )
}

/// One partition as its entity's kind and name, its unit's kind, outcome and counts, its unit's
/// number, its owner, what it waited for and why it failed.
fn partition_sync<'local>(
    env: &mut Env<'local>,
    partition: &PartitionSync,
) -> Result<JObjectArray<'local>, Error> {
    let entity_kind = Auto::new(env.new_string(partition.entity_kind())?);
    let entity = Auto::new(env.new_string(partition.entity())?);
    let unit: jint = marshal::inspection_unit_kind(partition.unit_kind());
    let outcome: jint = marshal::partition_sync_outcome(partition.outcome());
    let numbers = Auto::new(marshal::longs(
        env,
        &[
            unit.into(),
            outcome.into(),
            partition.confirmed.into(),
            partition.asked.into(),
        ],
    )?);
    let unit_index = Auto::new(optional_unsigned(env, partition.unit_index())?);
    let owner = Auto::new(marshal::string(env, partition.owner())?);
    let failure = partition
        .failure()
        .map(|failure| u64::from(marshal::sync_failure(failure).cast_unsigned()));
    let failure = Auto::new(optional_unsigned(env, failure)?);
    let fields = objects(env, 7)?;
    put(env, &fields, 0, entity_kind.as_ref())?;
    put(env, &fields, 1, entity.as_ref())?;
    put(env, &fields, 2, numbers.as_ref())?;
    put(env, &fields, 3, unit_index.as_ref())?;
    put(env, &fields, 4, owner.as_ref())?;
    if let Some(wait) = partition.waiting_for() {
        let wait = Auto::new(sync_wait(env, wait)?);
        put(env, &fields, 5, wait.as_ref())?;
    }
    put(env, &fields, 6, failure.as_ref())?;
    Ok(fields)
}

/// One wait as its kind, its states, how many servers keep a copy and the servers it names.
fn sync_wait<'local>(
    env: &mut Env<'local>,
    wait: &SyncWait,
) -> Result<JObjectArray<'local>, Error> {
    let kind: jint = marshal::sync_wait_kind(wait.kind());
    let kind = Auto::new(marshal::longs(env, &[kind.into()])?);
    let assigned = Auto::new(optional_unsigned(env, wait.assigned().map(u64::from))?);
    let fields = objects(env, 4)?;
    put(env, &fields, 0, kind.as_ref())?;
    if let Some(waited) = wait.states() {
        let waited = Auto::new(states(env, waited)?);
        put(env, &fields, 1, waited.as_ref())?;
    }
    put(env, &fields, 2, assigned.as_ref())?;
    if let Some(nodes) = wait.nodes() {
        let names = objects(env, nodes.len())?;
        for (index, node) in nodes.iter().enumerate() {
            let name = Auto::new(env.new_string(node.as_str())?);
            put(env, &names, index, name.as_ref())?;
        }
        let names = Auto::new(names);
        put(env, &fields, 3, names.as_ref())?;
    }
    Ok(fields)
}

/// One graph node as its kind, its name and its states with no saved form.
fn unsaved_states<'local>(
    env: &mut Env<'local>,
    entity: &UnsavedStates,
) -> Result<JObjectArray<'local>, Error> {
    let kind = Auto::new(env.new_string(entity.entity_kind())?);
    let name = Auto::new(env.new_string(entity.entity())?);
    let kept = Auto::new(states(env, entity.states())?);
    let fields = objects(env, 3)?;
    put(env, &fields, 0, kind.as_ref())?;
    put(env, &fields, 1, name.as_ref())?;
    put(env, &fields, 2, kept.as_ref())?;
    Ok(fields)
}

/// The stable values of `states`, in their order.
fn states<'local>(
    env: &mut Env<'local>,
    states: &[OwnershipStateComponent],
) -> Result<JLongArray<'local>, Error> {
    let mut values = Vec::with_capacity(states.len());
    for state in states {
        values.push(jlong::from(marshal::ownership_state_component(*state)));
    }
    marshal::longs(env, &values)
}

#[cfg(all(test, feature = "jvm-tests"))]
pub(super) const METHOD: jni::NativeMethod = outcome_sync_report::METHOD;
