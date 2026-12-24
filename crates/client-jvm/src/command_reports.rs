//! JNI access to the reports of a command, copied into Java records.
//!
//! Layer: edges.
//! - **Owns.** The array encoding of what dropping entities discarded, and of how a stop ended and
//!   what it cut, which the Java records are built from. The module below this one owns the encoding
//!   of a sync report.
//! - **Depends on.** The shared host reports and JNI.
//! - **Must not know.** Command text, or how a report was collected.
//!
//! An array encodes a record's fields in their declared order, and an absent value is a null
//! reference. Each pair or triple of numbers is one entry: a discarded kind with its count, or a cut's
//! kind, reason and count.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "projects command reports to the JVM")
)]

mod sync_report;

use jni::{
    Env,
    objects::{JClass, JObject, JObjectArray},
    refs::Auto,
    sys::{jint, jlong},
};
use nervix_client_host::{DroppedEntity, StopCut, StopNode};

use crate::{error::Error, marshal};

native!(outcome_drop_report(handle: long) -> [JObject]);
fn outcome_drop_report<'local>(
    env: &mut Env<'local>,
    _class: JClass<'local>,
    handle: jlong,
) -> Result<JObjectArray<'local>, Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(handle) },
        || {
            let Some(report) = value!(handle).outcome()?.drop_report() else {
                return Ok(JObjectArray::<JObject>::null());
            };
            let entities = report.entities();
            let dropped = objects(env, entities.len())?;
            for (index, entity) in entities.iter().enumerate() {
                let encoded = Auto::new(dropped_entity(env, entity)?);
                put(env, &dropped, index, encoded.as_ref())?;
            }
            let dropped = Auto::new(dropped);
            let unreported = report.unreported();
            let nodes = objects(env, unreported.len())?;
            for (index, node) in unreported.iter().enumerate() {
                let name = Auto::new(env.new_string(node.as_str())?);
                put(env, &nodes, index, name.as_ref())?;
            }
            let nodes = Auto::new(nodes);
            let fields = objects(env, 2)?;
            put(env, &fields, 0, dropped.as_ref())?;
            put(env, &fields, 1, nodes.as_ref())?;
            Ok(fields)
        },
    )
}

/// One dropped entity as its kind, its name and its discarded work.
fn dropped_entity<'local>(
    env: &mut Env<'local>,
    entity: &DroppedEntity,
) -> Result<JObjectArray<'local>, Error> {
    let kind = Auto::new(env.new_string(entity.kind())?);
    let name = Auto::new(env.new_string(entity.name())?);
    let mut numbers = Vec::new();
    for work in entity.discarded() {
        numbers.push(marshal::discarded_work_kind(work.kind).into());
        numbers.push(work.items.cast_signed());
    }
    let numbers = Auto::new(marshal::longs(env, &numbers)?);
    let fields = objects(env, 3)?;
    put(env, &fields, 0, kind.as_ref())?;
    put(env, &fields, 1, name.as_ref())?;
    put(env, &fields, 2, numbers.as_ref())?;
    Ok(fields)
}

native!(outcome_stop_report(handle: long) -> [JObject]);
fn outcome_stop_report<'local>(
    env: &mut Env<'local>,
    _class: JClass<'local>,
    handle: jlong,
) -> Result<JObjectArray<'local>, Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(handle) },
        || {
            let Some(report) = value!(handle).outcome()?.stop_report() else {
                return Ok(JObjectArray::<JObject>::null());
            };
            let domain = Auto::new(env.new_string(report.domain())?);
            let request = report.enforcing_request();
            let request = Auto::new(marshal::string(
                env,
                request.map(|reference| reference.as_str()),
            )?);
            let nodes = report.nodes();
            let encoded_nodes = objects(env, nodes.len())?;
            for (index, node) in nodes.iter().enumerate() {
                let encoded = Auto::new(stop_node(env, node)?);
                put(env, &encoded_nodes, index, encoded.as_ref())?;
            }
            let encoded_nodes = Auto::new(encoded_nodes);
            let ending = Auto::new(marshal::longs(
                env,
                &[marshal::stop_ending(report.ending()).into()],
            )?);
            let fields = objects(env, 4)?;
            put(env, &fields, 0, domain.as_ref())?;
            put(env, &fields, 1, ending.as_ref())?;
            put(env, &fields, 2, request.as_ref())?;
            put(env, &fields, 3, encoded_nodes.as_ref())?;
            Ok(fields)
        },
    )
}

/// One node as its name and its cuts, or a null reference when its cuts are not known.
fn stop_node<'local>(
    env: &mut Env<'local>,
    node: &StopNode,
) -> Result<JObjectArray<'local>, Error> {
    let name = Auto::new(env.new_string(node.node())?);
    let fields = objects(env, 2)?;
    put(env, &fields, 0, name.as_ref())?;
    if let Some(cuts) = node.cuts() {
        let encoded_cuts = objects(env, cuts.len())?;
        for (index, cut) in cuts.iter().enumerate() {
            let encoded = Auto::new(stop_cut(env, cut)?);
            put(env, &encoded_cuts, index, encoded.as_ref())?;
        }
        let encoded_cuts = Auto::new(encoded_cuts);
        put(env, &fields, 1, encoded_cuts.as_ref())?;
    }
    Ok(fields)
}

/// One cut as its entity's kind and name and its kind, reason and count.
fn stop_cut<'local>(env: &mut Env<'local>, cut: &StopCut) -> Result<JObjectArray<'local>, Error> {
    let entity_kind = Auto::new(env.new_string(cut.entity_kind())?);
    let entity = Auto::new(env.new_string(cut.entity())?);
    let kind: jint = marshal::stop_cut_kind(cut.kind);
    let reason: jint = marshal::stop_cut_reason(cut.reason);
    let numbers = Auto::new(marshal::longs(
        env,
        &[kind.into(), reason.into(), cut.items.cast_signed()],
    )?);
    let fields = objects(env, 3)?;
    put(env, &fields, 0, entity_kind.as_ref())?;
    put(env, &fields, 1, entity.as_ref())?;
    put(env, &fields, 2, numbers.as_ref())?;
    Ok(fields)
}

/// Puts `value` at `index` of `array`.
pub(crate) fn put<'local>(
    env: &mut Env<'local>,
    array: &JObjectArray<'local>,
    index: usize,
    value: &JObject<'_>,
) -> Result<(), Error> {
    array.set_element(env, index, value)?;
    Ok(())
}

/// An array of `length` null references.
pub(crate) fn objects<'local>(
    env: &mut Env<'local>,
    length: usize,
) -> Result<JObjectArray<'local>, Error> {
    marshal::count(length)?;
    Ok(JObjectArray::<JObject>::new(env, length, JObject::null())?)
}

#[cfg(all(test, feature = "jvm-tests"))]
pub(crate) const METHODS: &[jni::NativeMethod] = &[
    outcome_drop_report::METHOD,
    outcome_stop_report::METHOD,
    sync_report::METHOD,
];
