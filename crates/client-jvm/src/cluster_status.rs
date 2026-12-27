//! JNI access to what a cluster status says of the node that answered it and the cluster
//! schedule, copied into Java records.
//!
//! Layer: edges.
//! - **Owns.** The array encoding the Java records of a cluster status are built from.
//! - **Depends on.** The shared host status and JNI.
//! - **Must not know.** Command text, how a node loads its graphs, or how the scheduler places
//!   units.
//!
//! An array encodes a record's fields in their declared order, and an absent value is a null
//! reference. A revision is an array of one number.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "projects cluster statuses to the JVM")
)]

use jni::{
    Env,
    objects::{JClass, JObject, JObjectArray},
    refs::Auto,
    sys::jlong,
};
use nervix_client_core::RefusedGraphs;
use nervix_client_host::UnderReplicatedUnit;

use crate::{
    error::Error,
    inspection::optional_unsigned,
    marshal::{self, objects, put},
};

native!(outcome_cluster_status(handle: long) -> [JObject]);
fn outcome_cluster_status<'local>(
    env: &mut Env<'local>,
    _class: JClass<'local>,
    handle: jlong,
) -> Result<JObjectArray<'local>, Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(handle) },
        || {
            let Some(status) = value!(handle).outcome()?.cluster_status() else {
                return Ok(JObjectArray::<JObject>::null());
            };
            let fields = objects(env, 5)?;
            let node = Auto::new(env.new_string(status.node())?);
            put(env, &fields, 0, node.as_ref())?;
            if let Some(revision) = status.loaded_revision() {
                let loaded = Auto::new(marshal::unsigned_longs(env, &[revision])?);
                put(env, &fields, 1, loaded.as_ref())?;
            }
            if let Some(refused) = status.refused_graphs() {
                let refused = Auto::new(refused_graphs(env, refused)?);
                put(env, &fields, 2, refused.as_ref())?;
            }
            let units = status.under_replicated_units();
            let encoded_units = objects(env, units.len())?;
            for (index, unit) in units.iter().enumerate() {
                let encoded = Auto::new(under_replicated_unit(env, unit)?);
                put(env, &encoded_units, index, encoded.as_ref())?;
            }
            let encoded_units = Auto::new(encoded_units);
            put(env, &fields, 3, encoded_units.as_ref())?;
            let json = Auto::new(env.new_string(status.json())?);
            put(env, &fields, 4, json.as_ref())?;
            Ok(fields)
        },
    )
}

/// The refused graphs as their revision, their domain and the reason.
fn refused_graphs<'local>(
    env: &mut Env<'local>,
    refused: &RefusedGraphs,
) -> Result<JObjectArray<'local>, Error> {
    let fields = objects(env, 3)?;
    let revision = Auto::new(marshal::unsigned_longs(env, &[refused.revision])?);
    put(env, &fields, 0, revision.as_ref())?;
    let domain = Auto::new(env.new_string(refused.domain.as_str())?);
    put(env, &fields, 1, domain.as_ref())?;
    let reason = Auto::new(env.new_string(&refused.reason)?);
    put(env, &fields, 2, reason.as_ref())?;
    Ok(fields)
}

/// One under-replicated unit as its domain, entity kind, entity name, optional unit index, and
/// three longs (unit kind code, assigned replicas, requested replicas).
fn under_replicated_unit<'local>(
    env: &mut Env<'local>,
    unit: &UnderReplicatedUnit,
) -> Result<JObjectArray<'local>, Error> {
    let fields = objects(env, 5)?;
    let domain = Auto::new(env.new_string(unit.domain())?);
    put(env, &fields, 0, domain.as_ref())?;
    let entity_kind = Auto::new(env.new_string(unit.entity_kind())?);
    put(env, &fields, 1, entity_kind.as_ref())?;
    let entity = Auto::new(env.new_string(unit.entity())?);
    put(env, &fields, 2, entity.as_ref())?;
    let unit_index = Auto::new(optional_unsigned(env, unit.unit_index())?);
    put(env, &fields, 3, unit_index.as_ref())?;
    let numbers = Auto::new(marshal::longs(
        env,
        &[
            marshal::inspection_unit_kind(unit.unit_kind()).into(),
            i64::from(unit.replicas()),
            i64::from(unit.requested_replicas()),
        ],
    )?);
    put(env, &fields, 4, numbers.as_ref())?;
    Ok(fields)
}

#[cfg(all(test, feature = "jvm-tests"))]
pub(crate) const METHODS: &[jni::NativeMethod] = &[outcome_cluster_status::METHOD];
