//! JNI access to the memory report of a domain's graph, copied into Java records.
//!
//! Layer: edges.
//! - **Owns.** The array encoding of what a graph and each of its graph nodes hold on every server
//!   beside what is planned for them, which the Java records are built from.
//! - **Depends on.** The shared host view and JNI.
//! - **Must not know.** Command text, or how a figure is measured or planned.
//!
//! An array encodes a record's fields in their declared order, a record of numbers alone as an array
//! of numbers. An absent value is a null reference, and a planned or measured figure is two numbers:
//! its bytes, and one when it can be more or zero otherwise.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "projects a domain's memory report to the JVM")
)]

use jni::{
    Env,
    objects::{JClass, JLongArray, JObject, JObjectArray},
    refs::Auto,
    sys::jlong,
};
use nervix_client_host::{
    ConnectorBuffer, GraphNodeHoldings, GraphNodeMemory, GraphNodeOnServer, GraphNodePlan,
    HeldInMemory, LimitedUse, LiveBranches, MeasuredMemory, MemoryTotal, PhysicalMemory,
    ServerMemory, ServerReading, UncountedPartitions,
};

use crate::{
    error::Error,
    inspection::optional_unsigned,
    marshal::{self, objects, put},
    memory_warnings::{crowded_parametrizer, encoded, memory_room, planned},
};

native!(outcome_domain_memory(handle: long) -> [JObject]);
fn outcome_domain_memory<'local>(
    env: &mut Env<'local>,
    _class: JClass<'local>,
    handle: jlong,
) -> Result<JObjectArray<'local>, Error> {
    crate::error::guarded(
        // SAFETY: the native call's contract keeps the handle's allocation alive, and
        // the lookup's borrow ends before the call borrows it.
        unsafe { crate::handles::Value::boundary_of(handle) },
        || {
            let Some(memory) = value!(handle).outcome()?.domain_memory() else {
                return Ok(JObjectArray::<JObject>::null());
            };
            let totals = Auto::new(memory_totals(env, memory.totals())?);
            let servers = Auto::new(encoded(env, memory.servers(), server_memory)?);
            let graph_nodes = Auto::new(encoded(env, memory.graph_nodes(), graph_node_memory)?);
            let branches = Auto::new(encoded(env, memory.branches(), live_branches)?);
            let crowded = Auto::new(encoded(env, memory.crowded(), crowded_parametrizer)?);
            let fields = objects(env, 5)?;
            put(env, &fields, 0, totals.as_ref())?;
            put(env, &fields, 1, servers.as_ref())?;
            put(env, &fields, 2, graph_nodes.as_ref())?;
            put(env, &fields, 3, branches.as_ref())?;
            put(env, &fields, 4, crowded.as_ref())?;
            Ok(fields)
        },
    )
}

/// A measured figure as its bytes and whether it can be more.
fn measured(held: MeasuredMemory) -> [jlong; 2] {
    [held.bytes().cast_signed(), held.at_least().into()]
}

/// Every total as three numbers: the code of its class and its measured figure.
fn memory_totals<'local>(
    env: &mut Env<'local>,
    totals: &[MemoryTotal],
) -> Result<JLongArray<'local>, Error> {
    let mut numbers = Vec::new();
    for total in totals {
        numbers.push(marshal::physical_memory_class(total.memory_class()).into());
        numbers.extend(measured(total.held()));
    }
    marshal::longs(env, &numbers)
}

/// One server as its name, and either what it answered or why it gave no answer.
fn server_memory<'local>(
    env: &mut Env<'local>,
    server: &ServerMemory,
) -> Result<JObjectArray<'local>, Error> {
    let name = Auto::new(env.new_string(server.server())?);
    let fields = objects(env, 3)?;
    put(env, &fields, 0, name.as_ref())?;
    if let Some(reading) = server.reading() {
        let reading = Auto::new(server_reading(env, reading)?);
        put(env, &fields, 1, reading.as_ref())?;
    }
    let unavailable = Auto::new(marshal::string(env, server.unavailable())?);
    put(env, &fields, 2, unavailable.as_ref())?;
    Ok(fields)
}

/// What a server answered as what it holds and its data limit, its room, and what the domain holds
/// in each of its memories.
fn server_reading<'local>(
    env: &mut Env<'local>,
    reading: &ServerReading,
) -> Result<JObjectArray<'local>, Error> {
    let numbers = Auto::new(marshal::unsigned_longs(
        env,
        &[reading.held_bytes(), reading.data_limit_bytes()],
    )?);
    let room = Auto::new(memory_room(env, reading.room())?);
    let memories = Auto::new(encoded(env, reading.memories(), held_in_memory)?);
    let fields = objects(env, 3)?;
    put(env, &fields, 0, numbers.as_ref())?;
    put(env, &fields, 1, room.as_ref())?;
    put(env, &fields, 2, memories.as_ref())?;
    Ok(fields)
}

/// What the domain holds in one memory as that memory and the measured figure.
fn held_in_memory<'local>(
    env: &mut Env<'local>,
    held: &HeldInMemory,
) -> Result<JObjectArray<'local>, Error> {
    let memory = Auto::new(physical_memory(env, held.memory())?);
    let numbers = Auto::new(marshal::longs(env, &measured(held.held()))?);
    let fields = objects(env, 2)?;
    put(env, &fields, 0, memory.as_ref())?;
    put(env, &fields, 1, numbers.as_ref())?;
    Ok(fields)
}

/// One memory as the code of its class, its GPU and the number of its GPU instance.
fn physical_memory<'local>(
    env: &mut Env<'local>,
    memory: &PhysicalMemory,
) -> Result<JObjectArray<'local>, Error> {
    let class = Auto::new(marshal::longs(
        env,
        &[marshal::physical_memory_class(memory.memory_class()).into()],
    )?);
    let gpu = Auto::new(marshal::string(env, memory.gpu())?);
    let instance = Auto::new(optional_unsigned(
        env,
        memory.gpu_instance().map(u64::from),
    )?);
    let fields = objects(env, 3)?;
    put(env, &fields, 0, class.as_ref())?;
    put(env, &fields, 1, gpu.as_ref())?;
    put(env, &fields, 2, instance.as_ref())?;
    Ok(fields)
}

/// One graph node as its kind and name, its plan, its totals and its servers.
fn graph_node_memory<'local>(
    env: &mut Env<'local>,
    node: &GraphNodeMemory,
) -> Result<JObjectArray<'local>, Error> {
    let entity_kind = Auto::new(env.new_string(node.entity_kind())?);
    let entity = Auto::new(env.new_string(node.entity())?);
    let totals = Auto::new(memory_totals(env, node.totals())?);
    let servers = Auto::new(encoded(env, node.servers(), graph_node_on_server)?);
    let fields = objects(env, 5)?;
    put(env, &fields, 0, entity_kind.as_ref())?;
    put(env, &fields, 1, entity.as_ref())?;
    if let Some(plan) = node.plan() {
        let plan = Auto::new(graph_node_plan(env, plan)?);
        put(env, &fields, 2, plan.as_ref())?;
    }
    put(env, &fields, 3, totals.as_ref())?;
    put(env, &fields, 4, servers.as_ref())?;
    Ok(fields)
}

/// A plan as its request, and five numbers: its planned figure, the code of its basis and its
/// maximum.
fn graph_node_plan<'local>(
    env: &mut Env<'local>,
    plan: &GraphNodePlan,
) -> Result<JObjectArray<'local>, Error> {
    let request = Auto::new(optional_unsigned(env, plan.request_bytes())?);
    let [bytes, at_least] = planned(plan.planned());
    let [maximum, maximum_at_least] = planned(plan.maximum());
    let numbers = Auto::new(marshal::longs(
        env,
        &[
            bytes,
            at_least,
            marshal::plan_basis(plan.basis()).into(),
            maximum,
            maximum_at_least,
        ],
    )?);
    let fields = objects(env, 2)?;
    put(env, &fields, 0, request.as_ref())?;
    put(env, &fields, 1, numbers.as_ref())?;
    Ok(fields)
}

/// A graph node on one server as the server's name, what is planned there and what it holds there.
fn graph_node_on_server<'local>(
    env: &mut Env<'local>,
    on_server: &GraphNodeOnServer,
) -> Result<JObjectArray<'local>, Error> {
    let server = Auto::new(env.new_string(on_server.server())?);
    let fields = objects(env, 3)?;
    put(env, &fields, 0, server.as_ref())?;
    if let Some(figure) = on_server.planned() {
        let figure = Auto::new(marshal::longs(env, &planned(figure))?);
        put(env, &fields, 1, figure.as_ref())?;
    }
    if let Some(holdings) = on_server.holdings() {
        let holdings = Auto::new(encoded(env, holdings, graph_node_holdings)?);
        put(env, &fields, 2, holdings.as_ref())?;
    }
    Ok(fields)
}

/// What a graph node holds in one memory as that memory, the measured figure with its own and its
/// shared bytes, its limits and the buffers of its connector.
fn graph_node_holdings<'local>(
    env: &mut Env<'local>,
    holdings: &GraphNodeHoldings,
) -> Result<JObjectArray<'local>, Error> {
    let memory = Auto::new(physical_memory(env, holdings.memory())?);
    let [bytes, at_least] = measured(holdings.held());
    let numbers = Auto::new(marshal::longs(
        env,
        &[
            bytes,
            at_least,
            holdings.own_bytes().cast_signed(),
            holdings.shared_bytes().cast_signed(),
        ],
    )?);
    let limits = Auto::new(limits(env, holdings.limits())?);
    let buffers = Auto::new(encoded(env, holdings.buffers(), connector_buffer)?);
    let fields = objects(env, 4)?;
    put(env, &fields, 0, memory.as_ref())?;
    put(env, &fields, 1, numbers.as_ref())?;
    put(env, &fields, 2, limits.as_ref())?;
    put(env, &fields, 3, buffers.as_ref())?;
    Ok(fields)
}

/// Every limit as five numbers: the code of what it limits, the limit, the copies, and what they and
/// the fullest of them use.
fn limits<'local>(
    env: &mut Env<'local>,
    limits: &[LimitedUse],
) -> Result<JLongArray<'local>, Error> {
    let mut numbers = Vec::new();
    for limited in limits {
        numbers.extend([
            marshal::limited_resource(limited.resource()).into(),
            limited.limit_bytes().cast_signed(),
            limited.copies().cast_signed(),
            limited.used_bytes().cast_signed(),
            limited.fullest_bytes().cast_signed(),
        ]);
    }
    marshal::longs(env, &numbers)
}

/// One buffer as its connector, its entity and its name, and either its bytes or what bounds it.
fn connector_buffer<'local>(
    env: &mut Env<'local>,
    buffer: &ConnectorBuffer,
) -> Result<JObjectArray<'local>, Error> {
    let connector = Auto::new(env.new_string(buffer.connector())?);
    let entity = Auto::new(env.new_string(buffer.entity())?);
    let name = Auto::new(env.new_string(buffer.buffer())?);
    let held = Auto::new(optional_unsigned(env, buffer.held_bytes())?);
    let bounded_by = Auto::new(marshal::string(env, buffer.bounded_by())?);
    let accounting = Auto::new(env.new_string(buffer.accounting())?);
    let declared_bound = Auto::new(env.new_string(buffer.declared_bound())?);
    let owner = Auto::new(env.new_string(buffer.owners().kind().as_ref())?);
    let owner_count = Auto::new(optional_unsigned(env, buffer.owners().count())?);
    let shared_client = Auto::new(marshal::string(
        env,
        buffer.owners().client().map(|name| name.as_str()),
    )?);
    let limits = Auto::new(encoded(env, buffer.limits(), |env, limit| {
        let amount = Auto::new(optional_unsigned(env, Some(limit.amount))?);
        let unit = Auto::new(env.new_string(limit.unit.as_ref())?);
        let scope = Auto::new(env.new_string(limit.scope.as_ref())?);
        let fields = objects(env, 3)?;
        put(env, &fields, 0, amount.as_ref())?;
        put(env, &fields, 1, unit.as_ref())?;
        put(env, &fields, 2, scope.as_ref())?;
        Ok(fields)
    })?);
    let fields = objects(env, 11)?;
    put(env, &fields, 0, connector.as_ref())?;
    put(env, &fields, 1, entity.as_ref())?;
    put(env, &fields, 2, name.as_ref())?;
    put(env, &fields, 3, held.as_ref())?;
    put(env, &fields, 4, bounded_by.as_ref())?;
    put(env, &fields, 5, accounting.as_ref())?;
    put(env, &fields, 6, declared_bound.as_ref())?;
    put(env, &fields, 7, owner.as_ref())?;
    put(env, &fields, 8, owner_count.as_ref())?;
    put(env, &fields, 9, shared_client.as_ref())?;
    put(env, &fields, 10, limits.as_ref())?;
    Ok(fields)
}

/// The live branches of one parametrizer as its name, its `MAX BRANCHES`, the branches that were
/// counted and the partitions nobody counted.
fn live_branches<'local>(
    env: &mut Env<'local>,
    branches: &LiveBranches,
) -> Result<JObjectArray<'local>, Error> {
    let parametrizer = Auto::new(env.new_string(branches.parametrizer())?);
    let max_branches = Auto::new(marshal::unsigned_longs(env, &[branches.max_branches()])?);
    let counted = Auto::new(optional_unsigned(env, branches.counted())?);
    let uncounted = Auto::new(encoded(env, branches.uncounted(), uncounted_partitions)?);
    let fields = objects(env, 4)?;
    put(env, &fields, 0, parametrizer.as_ref())?;
    put(env, &fields, 1, max_branches.as_ref())?;
    put(env, &fields, 2, counted.as_ref())?;
    put(env, &fields, 3, uncounted.as_ref())?;
    Ok(fields)
}

/// Uncounted partitions as the code of the reason and their number, their server and why it gave no
/// answer.
fn uncounted_partitions<'local>(
    env: &mut Env<'local>,
    uncounted: &UncountedPartitions,
) -> Result<JObjectArray<'local>, Error> {
    let numbers = Auto::new(marshal::longs(
        env,
        &[
            marshal::uncounted_reason(uncounted.reason()).into(),
            uncounted.partitions().cast_signed(),
        ],
    )?);
    let server = Auto::new(marshal::string(env, uncounted.server())?);
    let detail = Auto::new(marshal::string(env, uncounted.detail())?);
    let fields = objects(env, 3)?;
    put(env, &fields, 0, numbers.as_ref())?;
    put(env, &fields, 1, server.as_ref())?;
    put(env, &fields, 2, detail.as_ref())?;
    Ok(fields)
}

#[cfg(all(test, feature = "jvm-tests"))]
pub(crate) const METHODS: &[jni::NativeMethod] = &[outcome_domain_memory::METHOD];
