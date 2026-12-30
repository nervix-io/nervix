//! JNI access to the warnings about the memory a change is planned to need, copied into Java
//! records.
//!
//! Layer: edges.
//! - **Owns.** The array encoding of the servers that lack the room, of the graph nodes they get
//!   and of the inputs and parametrizers a change is warned about, which the Java records are built
//!   from.
//! - **Depends on.** The shared host view and JNI.
//! - **Must not know.** Command text, or how a figure is calculated.
//!
//! An array encodes a record's fields in their declared order. An absent value is a null reference,
//! and a planned figure is two numbers: its bytes, and one when it can be more or zero otherwise.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "projects memory warnings to the JVM")
)]

use jni::{
    Env,
    objects::{JClass, JObject, JObjectArray},
    refs::Auto,
    sys::jlong,
};
use nervix_client_host::{
    AwaitingMemory, CrowdedParametrizer, MemoryRoom, NodeShortfall, PlannedMemory, ServerShortfall,
};

use crate::{
    error::Error,
    marshal::{self, objects, put},
};

native!(outcome_memory_warnings(handle: long) -> [JObject]);
fn outcome_memory_warnings<'local>(
    env: &mut Env<'local>,
    _class: JClass<'local>,
    handle: jlong,
) -> Result<JObjectArray<'local>, Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(handle) },
        || {
            let Some(warnings) = value!(handle).outcome()?.memory_warnings() else {
                return Ok(JObjectArray::<JObject>::null());
            };
            let shortfalls = Auto::new(encoded(env, warnings.shortfalls(), server_shortfall)?);
            let awaiting = Auto::new(encoded(env, warnings.awaiting(), awaiting_memory)?);
            let crowded = Auto::new(encoded(env, warnings.crowded(), crowded_parametrizer)?);
            let fields = objects(env, 3)?;
            put(env, &fields, 0, shortfalls.as_ref())?;
            put(env, &fields, 1, awaiting.as_ref())?;
            put(env, &fields, 2, crowded.as_ref())?;
            Ok(fields)
        },
    )
}

/// Each of `entries` as the array `encode` makes of it, in their order.
pub(crate) fn encoded<'local, T>(
    env: &mut Env<'local>,
    entries: &[T],
    encode: impl Fn(&mut Env<'local>, &T) -> Result<JObjectArray<'local>, Error>,
) -> Result<JObjectArray<'local>, Error> {
    let array = objects(env, entries.len())?;
    for (index, entry) in entries.iter().enumerate() {
        let entry = Auto::new(encode(env, entry)?);
        put(env, &array, index, entry.as_ref())?;
    }
    Ok(array)
}

/// A planned figure as its bytes and whether it can be more.
pub(crate) fn planned(planned: PlannedMemory) -> [jlong; 2] {
    [planned.bytes().cast_signed(), planned.at_least().into()]
}

/// One server as its name, its planned figure and its shortfall, its room and its graph nodes.
fn server_shortfall<'local>(
    env: &mut Env<'local>,
    shortfall: &ServerShortfall,
) -> Result<JObjectArray<'local>, Error> {
    let server = Auto::new(env.new_string(shortfall.server())?);
    let [bytes, at_least] = planned(shortfall.planned());
    let [short_by, short_by_at_least] = planned(shortfall.short_by());
    let numbers = Auto::new(marshal::longs(
        env,
        &[bytes, at_least, short_by, short_by_at_least],
    )?);
    let room = Auto::new(memory_room(env, shortfall.room())?);
    let nodes = Auto::new(encoded(env, shortfall.nodes(), node_shortfall)?);
    let fields = objects(env, 4)?;
    put(env, &fields, 0, server.as_ref())?;
    put(env, &fields, 1, numbers.as_ref())?;
    put(env, &fields, 2, room.as_ref())?;
    put(env, &fields, 3, nodes.as_ref())?;
    Ok(fields)
}

/// A room as its bytes, the code of its bound and whether it is complete, and the path of its
/// control group.
pub(crate) fn memory_room<'local>(
    env: &mut Env<'local>,
    room: &MemoryRoom,
) -> Result<JObjectArray<'local>, Error> {
    let numbers = Auto::new(marshal::longs(
        env,
        &[
            room.bytes().cast_signed(),
            marshal::memory_room_bound(room.bound()).into(),
            room.is_complete().into(),
        ],
    )?);
    let control_group = Auto::new(marshal::string(env, room.control_group())?);
    let fields = objects(env, 2)?;
    put(env, &fields, 0, numbers.as_ref())?;
    put(env, &fields, 1, control_group.as_ref())?;
    Ok(fields)
}

/// One graph node as its kind and name, its units, its planned figure and the code of its basis,
/// and another server with the room.
fn node_shortfall<'local>(
    env: &mut Env<'local>,
    node: &NodeShortfall,
) -> Result<JObjectArray<'local>, Error> {
    let entity_kind = Auto::new(env.new_string(node.entity_kind())?);
    let entity = Auto::new(env.new_string(node.entity())?);
    let [bytes, at_least] = planned(node.planned());
    let numbers = Auto::new(marshal::longs(
        env,
        &[
            node.units().cast_signed(),
            bytes,
            at_least,
            marshal::plan_basis(node.basis()).into(),
        ],
    )?);
    let elsewhere = Auto::new(marshal::string(env, node.elsewhere())?);
    let fields = objects(env, 4)?;
    put(env, &fields, 0, entity_kind.as_ref())?;
    put(env, &fields, 1, entity.as_ref())?;
    put(env, &fields, 2, numbers.as_ref())?;
    put(env, &fields, 3, elsewhere.as_ref())?;
    Ok(fields)
}

/// One pending graph node as its kind and name, its planned figure and the code of its basis.
fn awaiting_memory<'local>(
    env: &mut Env<'local>,
    awaiting: &AwaitingMemory,
) -> Result<JObjectArray<'local>, Error> {
    let entity_kind = Auto::new(env.new_string(awaiting.entity_kind())?);
    let entity = Auto::new(env.new_string(awaiting.entity())?);
    let [bytes, at_least] = planned(awaiting.planned());
    let numbers = Auto::new(marshal::longs(
        env,
        &[
            bytes,
            at_least,
            marshal::plan_basis(awaiting.basis()).into(),
        ],
    )?);
    let fields = objects(env, 3)?;
    put(env, &fields, 0, entity_kind.as_ref())?;
    put(env, &fields, 1, entity.as_ref())?;
    put(env, &fields, 2, numbers.as_ref())?;
    Ok(fields)
}

/// One crowded parametrizer as its name, its partitions and its `MAX BRANCHES`.
pub(crate) fn crowded_parametrizer<'local>(
    env: &mut Env<'local>,
    crowded: &CrowdedParametrizer,
) -> Result<JObjectArray<'local>, Error> {
    let parametrizer = Auto::new(env.new_string(crowded.parametrizer())?);
    let numbers = Auto::new(marshal::unsigned_longs(
        env,
        &[crowded.partitions().into(), crowded.max_branches()],
    )?);
    let fields = objects(env, 2)?;
    put(env, &fields, 0, parametrizer.as_ref())?;
    put(env, &fields, 1, numbers.as_ref())?;
    Ok(fields)
}

#[cfg(all(test, feature = "jvm-tests"))]
pub(crate) const METHODS: &[jni::NativeMethod] = &[outcome_memory_warnings::METHOD];
