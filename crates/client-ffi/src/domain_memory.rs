//! C access to the independently retained memory report of a domain's graph.
//!
//! Layer: edges.
//! - **Owns.** The C handle of a domain memory report and its indexed borrowed reads.
//! - **Depends on.** The shared host view and checked C ABI helpers.
//! - **Must not know.** Command text, or how a figure is measured or planned.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "projects a domain's memory report to C")
)]

use nervix_client_host::{
    ConnectorBuffer, DomainMemory, Failure, FailureKind, GraphNodeHoldings, GraphNodeMemory,
    GraphNodeOnServer, HeldInMemory, LimitedResource, MeasuredMemory, MemoryRoomBound, MemoryTotal,
    Outcome, PhysicalMemory, PhysicalMemoryClass, PlanBasis, PlannedMemory, ServerReading,
    UncountedPartitions, UncountedReason,
};

use crate::abi;

/// # Safety
/// The outcome is live and out is writable. The returned handle is independently owned.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_outcome_domain_memory(
    outcome: *const Outcome,
    out: *mut *mut DomainMemory,
) -> *mut Failure {
    abi::guarded(None, || {
        abi::outcome((|| unsafe {
            abi::require_out(out, "out")?;
            let memory = abi::handle(outcome, "outcome")?
                .domain_memory()
                .ok_or_else(|| {
                    Failure::new(
                        FailureKind::InvalidArgument,
                        "the command reported no memory of a domain",
                    )
                })?;
            abi::write(out, abi::into_handle(memory));
            Ok(())
        })())
    })
}

/// Writes a measured figure: its bytes, and whether more can be held.
///
/// # Safety
/// Non-null out-parameters are writable.
unsafe fn write_held(held: MeasuredMemory, bytes: *mut u64, at_least: *mut bool) {
    // SAFETY: the caller guarantees writable out-parameters when non-null.
    unsafe {
        abi::write(bytes, held.bytes());
        abi::write(at_least, held.at_least());
    }
}

/// Writes a planned figure: its bytes, and whether it can be more.
///
/// # Safety
/// Non-null out-parameters are writable.
unsafe fn write_planned(planned: PlannedMemory, bytes: *mut u64, at_least: *mut bool) {
    // SAFETY: the caller guarantees writable out-parameters when non-null.
    unsafe {
        abi::write(bytes, planned.bytes());
        abi::write(at_least, planned.at_least());
    }
}

/// Writes which GPU a memory belongs to, and says whether it belongs to one.
///
/// # Safety
/// Non-null out-parameters are writable. The bytes borrow the memory.
unsafe fn write_gpu(
    memory: &PhysicalMemory,
    gpu: *mut *const u8,
    gpu_len: *mut usize,
    is_instance: *mut bool,
    instance: *mut u32,
) -> bool {
    let Some(name) = memory.gpu() else {
        return false;
    };
    // SAFETY: the caller guarantees writable out-parameters when non-null.
    unsafe {
        abi::write_bytes(gpu, gpu_len, name.as_bytes());
        abi::write(is_instance, memory.gpu_instance().is_some());
        if let Some(number) = memory.gpu_instance() {
            abi::write(instance, number);
        }
    }
    true
}

/// Writes one total, and says whether there is one at `index`.
///
/// # Safety
/// Non-null out-parameters are writable.
unsafe fn write_total(
    totals: &[MemoryTotal],
    index: usize,
    class: *mut PhysicalMemoryClass,
    bytes: *mut u64,
    at_least: *mut bool,
) -> bool {
    let Some(total) = totals.get(index) else {
        return false;
    };
    // SAFETY: the caller guarantees writable out-parameters when non-null.
    unsafe {
        abi::write(class, total.memory_class());
        write_held(total.held(), bytes, at_least);
    }
    true
}

/// # Safety
/// The memory is a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_domain_memory_total_count(memory: *const DomainMemory) -> usize {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        unsafe { abi::accessor(memory) }.totals().len()
    })
}

/// # Safety
/// The memory is live and non-null out-parameters are writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_domain_memory_total(
    memory: *const DomainMemory,
    index: usize,
    class: *mut PhysicalMemoryClass,
    bytes: *mut u64,
    at_least: *mut bool,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle and writable out-parameters when non-null.
        unsafe {
            write_total(
                abi::accessor(memory).totals(),
                index,
                class,
                bytes,
                at_least,
            )
        }
    })
}

/// # Safety
/// The memory is a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_domain_memory_server_count(memory: *const DomainMemory) -> usize {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        unsafe { abi::accessor(memory) }.servers().len()
    })
}

/// What the server at `index` answered, when it did.
fn reading_at(memory: &DomainMemory, index: usize) -> Option<&ServerReading> {
    memory.servers().get(index)?.reading()
}

/// # Safety
/// The memory is live and non-null out-parameters are writable. Bytes borrow the handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_domain_memory_server(
    memory: *const DomainMemory,
    index: usize,
    server: *mut *const u8,
    server_len: *mut usize,
    memories: *mut usize,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(of_server) = (unsafe { abi::accessor(memory) }).servers().get(index) else {
            return false;
        };
        let shown = match of_server.reading() {
            Some(reading) => reading.memories().len(),
            None => 0,
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            abi::write_bytes(server, server_len, of_server.server().as_bytes());
            abi::write(memories, shown);
        }
        true
    })
}

/// # Safety
/// The memory is live and non-null out-parameters are writable. Bytes borrow the handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_domain_memory_server_unavailable(
    memory: *const DomainMemory,
    index: usize,
    reason: *mut *const u8,
    reason_len: *mut usize,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(of_server) = (unsafe { abi::accessor(memory) }).servers().get(index) else {
            return false;
        };
        let Some(unavailable) = of_server.unavailable() else {
            return false;
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            abi::write_bytes(reason, reason_len, unavailable.as_bytes());
        }
        true
    })
}

/// # Safety
/// The memory is live and non-null out-parameters are writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_domain_memory_server_reading(
    memory: *const DomainMemory,
    index: usize,
    held_bytes: *mut u64,
    data_limit_bytes: *mut u64,
    room_bytes: *mut u64,
    room_bound: *mut MemoryRoomBound,
    room_complete: *mut bool,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(reading) = reading_at(unsafe { abi::accessor(memory) }, index) else {
            return false;
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            abi::write(held_bytes, reading.held_bytes());
            abi::write(data_limit_bytes, reading.data_limit_bytes());
            abi::write(room_bytes, reading.room().bytes());
            abi::write(room_bound, reading.room().bound());
            abi::write(room_complete, reading.room().is_complete());
        }
        true
    })
}

/// # Safety
/// The memory is live and non-null out-parameters are writable. Bytes borrow the handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_domain_memory_server_control_group(
    memory: *const DomainMemory,
    index: usize,
    path: *mut *const u8,
    path_len: *mut usize,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(reading) = reading_at(unsafe { abi::accessor(memory) }, index) else {
            return false;
        };
        let Some(group) = reading.room().control_group() else {
            return false;
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            abi::write_bytes(path, path_len, group.as_bytes());
        }
        true
    })
}

/// What the domain holds in the memory at `index` of the server at `server`.
fn held_at(memory: &DomainMemory, server: usize, index: usize) -> Option<&HeldInMemory> {
    reading_at(memory, server)?.memories().get(index)
}

/// # Safety
/// The memory is live and non-null out-parameters are writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_domain_memory_server_memory(
    memory: *const DomainMemory,
    server: usize,
    index: usize,
    class: *mut PhysicalMemoryClass,
    bytes: *mut u64,
    at_least: *mut bool,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(held) = held_at(unsafe { abi::accessor(memory) }, server, index) else {
            return false;
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            abi::write(class, held.memory().memory_class());
            write_held(held.held(), bytes, at_least);
        }
        true
    })
}

/// # Safety
/// The memory is live and non-null out-parameters are writable. Bytes borrow the handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_domain_memory_server_memory_gpu(
    memory: *const DomainMemory,
    server: usize,
    index: usize,
    gpu: *mut *const u8,
    gpu_len: *mut usize,
    is_instance: *mut bool,
    instance: *mut u32,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(held) = held_at(unsafe { abi::accessor(memory) }, server, index) else {
            return false;
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe { write_gpu(held.memory(), gpu, gpu_len, is_instance, instance) }
    })
}

/// # Safety
/// The memory is a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_domain_memory_graph_node_count(memory: *const DomainMemory) -> usize {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        unsafe { abi::accessor(memory) }.graph_nodes().len()
    })
}

fn graph_node_at(memory: &DomainMemory, index: usize) -> Option<&GraphNodeMemory> {
    memory.graph_nodes().get(index)
}

/// # Safety
/// The memory is live and non-null out-parameters are writable. Bytes borrow the handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_domain_memory_graph_node(
    memory: *const DomainMemory,
    index: usize,
    entity_kind: *mut *const u8,
    entity_kind_len: *mut usize,
    entity: *mut *const u8,
    entity_len: *mut usize,
    totals: *mut usize,
    servers: *mut usize,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(node) = graph_node_at(unsafe { abi::accessor(memory) }, index) else {
            return false;
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            abi::write_bytes(entity_kind, entity_kind_len, node.entity_kind().as_bytes());
            abi::write_bytes(entity, entity_len, node.entity().as_bytes());
            abi::write(totals, node.totals().len());
            abi::write(servers, node.servers().len());
        }
        true
    })
}

/// # Safety
/// The memory is live and non-null out-parameters are writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_domain_memory_graph_node_plan(
    memory: *const DomainMemory,
    index: usize,
    planned_bytes: *mut u64,
    planned_at_least: *mut bool,
    basis: *mut PlanBasis,
    maximum_bytes: *mut u64,
    maximum_at_least: *mut bool,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(node) = graph_node_at(unsafe { abi::accessor(memory) }, index) else {
            return false;
        };
        let Some(plan) = node.plan() else {
            return false;
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            write_planned(plan.planned(), planned_bytes, planned_at_least);
            abi::write(basis, plan.basis());
            write_planned(plan.maximum(), maximum_bytes, maximum_at_least);
        }
        true
    })
}

/// # Safety
/// The memory is live and non-null out-parameters are writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_domain_memory_graph_node_request(
    memory: *const DomainMemory,
    index: usize,
    bytes: *mut u64,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(node) = graph_node_at(unsafe { abi::accessor(memory) }, index) else {
            return false;
        };
        let Some(plan) = node.plan() else {
            return false;
        };
        let Some(request) = plan.request_bytes() else {
            return false;
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            abi::write(bytes, request);
        }
        true
    })
}

/// # Safety
/// The memory is live and non-null out-parameters are writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_domain_memory_graph_node_total(
    memory: *const DomainMemory,
    graph_node: usize,
    index: usize,
    class: *mut PhysicalMemoryClass,
    bytes: *mut u64,
    at_least: *mut bool,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(node) = graph_node_at(unsafe { abi::accessor(memory) }, graph_node) else {
            return false;
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe { write_total(node.totals(), index, class, bytes, at_least) }
    })
}

/// The graph node at `graph_node` on its server at `index`.
fn on_server_at(
    memory: &DomainMemory,
    graph_node: usize,
    index: usize,
) -> Option<&GraphNodeOnServer> {
    graph_node_at(memory, graph_node)?.servers().get(index)
}

/// # Safety
/// The memory is live and non-null out-parameters are writable. Bytes borrow the handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_domain_memory_graph_node_server(
    memory: *const DomainMemory,
    graph_node: usize,
    index: usize,
    server: *mut *const u8,
    server_len: *mut usize,
    answered: *mut bool,
    holdings: *mut usize,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(on_server) = on_server_at(unsafe { abi::accessor(memory) }, graph_node, index)
        else {
            return false;
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            abi::write_bytes(server, server_len, on_server.server().as_bytes());
            abi::write(answered, on_server.holdings().is_some());
            abi::write(holdings, on_server.holdings().unwrap_or_default().len());
        }
        true
    })
}

/// # Safety
/// The memory is live and non-null out-parameters are writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_domain_memory_graph_node_server_planned(
    memory: *const DomainMemory,
    graph_node: usize,
    index: usize,
    bytes: *mut u64,
    at_least: *mut bool,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(on_server) = on_server_at(unsafe { abi::accessor(memory) }, graph_node, index)
        else {
            return false;
        };
        let Some(planned) = on_server.planned() else {
            return false;
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            write_planned(planned, bytes, at_least);
        }
        true
    })
}

/// What the graph node at `graph_node` holds in the memory at `index` of its server at `server`.
fn holdings_at(
    memory: &DomainMemory,
    graph_node: usize,
    server: usize,
    index: usize,
) -> Option<&GraphNodeHoldings> {
    on_server_at(memory, graph_node, server)?
        .holdings()?
        .get(index)
}

/// # Safety
/// The memory is live and non-null out-parameters are writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_domain_memory_holdings(
    memory: *const DomainMemory,
    graph_node: usize,
    server: usize,
    index: usize,
    class: *mut PhysicalMemoryClass,
    own_bytes: *mut u64,
    shared_bytes: *mut u64,
    at_least: *mut bool,
    limits: *mut usize,
    buffers: *mut usize,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(holdings) =
            holdings_at(unsafe { abi::accessor(memory) }, graph_node, server, index)
        else {
            return false;
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            abi::write(class, holdings.memory().memory_class());
            abi::write(own_bytes, holdings.own_bytes());
            abi::write(shared_bytes, holdings.shared_bytes());
            abi::write(at_least, holdings.held().at_least());
            abi::write(limits, holdings.limits().len());
            abi::write(buffers, holdings.buffers().len());
        }
        true
    })
}

/// # Safety
/// The memory is live and non-null out-parameters are writable. Bytes borrow the handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_domain_memory_holdings_gpu(
    memory: *const DomainMemory,
    graph_node: usize,
    server: usize,
    index: usize,
    gpu: *mut *const u8,
    gpu_len: *mut usize,
    is_instance: *mut bool,
    instance: *mut u32,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(holdings) =
            holdings_at(unsafe { abi::accessor(memory) }, graph_node, server, index)
        else {
            return false;
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe { write_gpu(holdings.memory(), gpu, gpu_len, is_instance, instance) }
    })
}

/// # Safety
/// The memory is live and non-null out-parameters are writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_domain_memory_holdings_limit(
    memory: *const DomainMemory,
    graph_node: usize,
    server: usize,
    holdings: usize,
    index: usize,
    resource: *mut LimitedResource,
    limit_bytes: *mut u64,
    copies: *mut u64,
    used_bytes: *mut u64,
    fullest_bytes: *mut u64,
) -> bool {
    abi::guarded_value(None, || {
        let held = holdings_at(
            // SAFETY: the caller guarantees a live handle.
            unsafe { abi::accessor(memory) },
            graph_node,
            server,
            holdings,
        );
        let Some(limited) = held.and_then(|held| held.limits().get(index)) else {
            return false;
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            abi::write(resource, limited.resource());
            abi::write(limit_bytes, limited.limit_bytes());
            abi::write(copies, limited.copies());
            abi::write(used_bytes, limited.used_bytes());
            abi::write(fullest_bytes, limited.fullest_bytes());
        }
        true
    })
}

/// The buffer at `index` of the connector of a graph node, among what that holds in one memory.
fn buffer_at(
    memory: &DomainMemory,
    graph_node: usize,
    server: usize,
    holdings: usize,
    index: usize,
) -> Option<&ConnectorBuffer> {
    holdings_at(memory, graph_node, server, holdings)?
        .buffers()
        .get(index)
}

/// # Safety
/// The memory is live and non-null out-parameters are writable. Bytes borrow the handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_domain_memory_holdings_buffer(
    memory: *const DomainMemory,
    graph_node: usize,
    server: usize,
    holdings: usize,
    index: usize,
    connector: *mut *const u8,
    connector_len: *mut usize,
    entity: *mut *const u8,
    entity_len: *mut usize,
    buffer: *mut *const u8,
    buffer_len: *mut usize,
) -> bool {
    abi::guarded_value(None, || {
        let of_connector = buffer_at(
            // SAFETY: the caller guarantees a live handle.
            unsafe { abi::accessor(memory) },
            graph_node,
            server,
            holdings,
            index,
        );
        let Some(of_connector) = of_connector else {
            return false;
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            abi::write_bytes(
                connector,
                connector_len,
                of_connector.connector().as_bytes(),
            );
            abi::write_bytes(entity, entity_len, of_connector.entity().as_bytes());
            abi::write_bytes(buffer, buffer_len, of_connector.buffer().as_bytes());
        }
        true
    })
}

/// # Safety
/// The memory is live and non-null out-parameters are writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_domain_memory_holdings_buffer_held(
    memory: *const DomainMemory,
    graph_node: usize,
    server: usize,
    holdings: usize,
    index: usize,
    bytes: *mut u64,
) -> bool {
    abi::guarded_value(None, || {
        let of_connector = buffer_at(
            // SAFETY: the caller guarantees a live handle.
            unsafe { abi::accessor(memory) },
            graph_node,
            server,
            holdings,
            index,
        );
        let Some(held) = of_connector.and_then(ConnectorBuffer::held_bytes) else {
            return false;
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            abi::write(bytes, held);
        }
        true
    })
}

/// # Safety
/// The memory is live and non-null out-parameters are writable. Bytes borrow the handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_domain_memory_holdings_buffer_bounded_by(
    memory: *const DomainMemory,
    graph_node: usize,
    server: usize,
    holdings: usize,
    index: usize,
    bounded_by: *mut *const u8,
    bounded_by_len: *mut usize,
) -> bool {
    abi::guarded_value(None, || {
        let of_connector = buffer_at(
            // SAFETY: the caller guarantees a live handle.
            unsafe { abi::accessor(memory) },
            graph_node,
            server,
            holdings,
            index,
        );
        let Some(bound) = of_connector.and_then(ConnectorBuffer::bounded_by) else {
            return false;
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            abi::write_bytes(bounded_by, bounded_by_len, bound.as_bytes());
        }
        true
    })
}

/// # Safety
/// The memory is live and non-null out-parameters are writable. Bytes borrow the handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_domain_memory_holdings_buffer_details(
    memory: *const DomainMemory,
    graph_node: usize,
    server: usize,
    holdings: usize,
    index: usize,
    accounting: *mut *const u8,
    accounting_len: *mut usize,
    declared_bound: *mut *const u8,
    declared_bound_len: *mut usize,
    owner: *mut *const u8,
    owner_len: *mut usize,
    count_known: *mut bool,
    count: *mut u64,
    shared_client: *mut *const u8,
    shared_client_len: *mut usize,
    limits: *mut usize,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(buffer) = buffer_at(
            unsafe { abi::accessor(memory) },
            graph_node,
            server,
            holdings,
            index,
        ) else {
            return false;
        };
        let owners = buffer.owners();
        let shared = match owners.client() {
            Some(name) => name.as_str(),
            None => "",
        };
        let kind = match owners {
            nervix_models::BufferOwners::Independent { kind, .. } => kind,
            nervix_models::BufferOwners::SharedClient { .. } => {
                &nervix_models::BufferOwner::ClientPool
            }
        };
        let observed = owners.count();
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            abi::write_bytes(accounting, accounting_len, buffer.accounting().as_bytes());
            abi::write_bytes(
                declared_bound,
                declared_bound_len,
                buffer.declared_bound().as_bytes(),
            );
            abi::write_bytes(owner, owner_len, kind.as_ref().as_bytes());
            abi::write(count_known, observed.is_some());
            if let Some(observed) = observed {
                abi::write(count, observed);
            }
            abi::write_bytes(shared_client, shared_client_len, shared.as_bytes());
            abi::write(limits, buffer.limits().len());
        }
        true
    })
}

/// # Safety
/// The memory is live and non-null out-parameters are writable. Bytes borrow the handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_domain_memory_holdings_buffer_limit(
    memory: *const DomainMemory,
    graph_node: usize,
    server: usize,
    holdings: usize,
    buffer: usize,
    index: usize,
    amount: *mut u64,
    unit: *mut *const u8,
    unit_len: *mut usize,
    scope: *mut *const u8,
    scope_len: *mut usize,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(limit) = buffer_at(
            unsafe { abi::accessor(memory) },
            graph_node,
            server,
            holdings,
            buffer,
        )
        .and_then(|buffer| buffer.limits().get(index)) else {
            return false;
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            abi::write(amount, limit.amount);
            abi::write_bytes(unit, unit_len, limit.unit.as_ref().as_bytes());
            abi::write_bytes(scope, scope_len, limit.scope.as_ref().as_bytes());
        }
        true
    })
}

/// # Safety
/// The memory is a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_domain_memory_branches_count(memory: *const DomainMemory) -> usize {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        unsafe { abi::accessor(memory) }.branches().len()
    })
}

/// # Safety
/// The memory is live and non-null out-parameters are writable. Bytes borrow the handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_domain_memory_branches(
    memory: *const DomainMemory,
    index: usize,
    parametrizer: *mut *const u8,
    parametrizer_len: *mut usize,
    max_branches: *mut u64,
    running: *mut bool,
    counted: *mut u64,
    uncounted: *mut usize,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(branches) = (unsafe { abi::accessor(memory) }).branches().get(index) else {
            return false;
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            abi::write_bytes(
                parametrizer,
                parametrizer_len,
                branches.parametrizer().as_bytes(),
            );
            abi::write(max_branches, branches.max_branches());
            abi::write(running, branches.counted().is_some());
            abi::write(counted, branches.counted().unwrap_or(0));
            abi::write(uncounted, branches.uncounted().len());
        }
        true
    })
}

/// The partitions at `index` that nobody counted under the parametrizer at `branches`.
fn uncounted_at(
    memory: &DomainMemory,
    branches: usize,
    index: usize,
) -> Option<&UncountedPartitions> {
    memory.branches().get(branches)?.uncounted().get(index)
}

/// # Safety
/// The memory is live and non-null out-parameters are writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_domain_memory_uncounted(
    memory: *const DomainMemory,
    branches: usize,
    index: usize,
    reason: *mut UncountedReason,
    partitions: *mut u64,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(uncounted) = uncounted_at(unsafe { abi::accessor(memory) }, branches, index)
        else {
            return false;
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            abi::write(reason, uncounted.reason());
            abi::write(partitions, uncounted.partitions());
        }
        true
    })
}

/// # Safety
/// The memory is live and non-null out-parameters are writable. Bytes borrow the handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_domain_memory_uncounted_server(
    memory: *const DomainMemory,
    branches: usize,
    index: usize,
    server: *mut *const u8,
    server_len: *mut usize,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let uncounted = uncounted_at(unsafe { abi::accessor(memory) }, branches, index);
        let Some(on_server) = uncounted.and_then(UncountedPartitions::server) else {
            return false;
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            abi::write_bytes(server, server_len, on_server.as_bytes());
        }
        true
    })
}

/// # Safety
/// The memory is live and non-null out-parameters are writable. Bytes borrow the handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_domain_memory_uncounted_detail(
    memory: *const DomainMemory,
    branches: usize,
    index: usize,
    detail: *mut *const u8,
    detail_len: *mut usize,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let uncounted = uncounted_at(unsafe { abi::accessor(memory) }, branches, index);
        let Some(text) = uncounted.and_then(UncountedPartitions::detail) else {
            return false;
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            abi::write_bytes(detail, detail_len, text.as_bytes());
        }
        true
    })
}

/// # Safety
/// The memory is a live handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_domain_memory_crowded_count(memory: *const DomainMemory) -> usize {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        unsafe { abi::accessor(memory) }.crowded().len()
    })
}

/// # Safety
/// The memory is live and non-null out-parameters are writable. Bytes borrow the handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_domain_memory_crowded(
    memory: *const DomainMemory,
    index: usize,
    parametrizer: *mut *const u8,
    parametrizer_len: *mut usize,
    partitions: *mut u32,
    max_branches: *mut u64,
) -> bool {
    abi::guarded_value(None, || {
        // SAFETY: the caller guarantees a live handle.
        let Some(crowded) = (unsafe { abi::accessor(memory) }).crowded().get(index) else {
            return false;
        };
        // SAFETY: the caller guarantees writable out-parameters when non-null.
        unsafe {
            abi::write_bytes(
                parametrizer,
                parametrizer_len,
                crowded.parametrizer().as_bytes(),
            );
            abi::write(partitions, crowded.partitions());
            abi::write(max_branches, crowded.max_branches());
        }
        true
    })
}

/// # Safety
/// The caller transfers the live handle, or passes null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_domain_memory_free(memory: *mut DomainMemory) {
    abi::guarded_value(None, || {
        // SAFETY: the caller transfers the handle.
        unsafe {
            abi::release(memory);
        }
    })
}
