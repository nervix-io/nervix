//! Complete domain memory reports through the Python classes.

use nervix_arbitrary::{Arbitrary, Domain, domain_memory_facts};
use nervix_client_host as host;
use pyo3::prelude::*;

#[test]
fn bolero_domain_memory_reaches_python_complete() {
    bolero::check!()
        .with_iterations(128)
        .with_max_len(1024)
        .for_each(|input: &[u8]| {
            let memory = Arbitrary::new(input, Domain::Vocabulary).domain_memory();
            let expected = domain_memory_facts(&memory);
            let mut outcome = super::command_reports::completed();
            outcome.domain_memory = Some(Box::new(memory));
            let outcome = host::Outcome::new(outcome);
            let memory = outcome
                .domain_memory()
                .map(crate::domain_memory::DomainMemory::new);
            drop(outcome);
            super::run_with(
                c"
lines = []

def fact(about, *values):
    lines.append(' '.join([about, *('none' if value is None else str(value) for value in values)]))

def flag(value):
    assert isinstance(value, bool)
    return 'true' if value else 'false'

def measured(held):
    assert isinstance(held, nx.MeasuredMemory)
    return f'{held.bytes} {flag(held.at_least)}'

def planned(figure):
    assert isinstance(figure, nx.PlannedMemory)
    return f'{figure.bytes} {flag(figure.at_least)}'

def place(place):
    assert isinstance(place, nx.PhysicalMemory)
    gpu = 'none' if place.gpu is None else place.gpu
    instance = 'none' if place.gpu_instance is None else place.gpu_instance
    return f'{int(place.memory_class)} {gpu} {instance}'

def totals(about, entries):
    for total in entries:
        assert isinstance(total, nx.MemoryTotal)
        fact(about, int(total.memory_class), measured(total.held))

def answered(reading):
    assert isinstance(reading, nx.ServerReading)
    fact('reading', reading.held_bytes, reading.data_limit_bytes)
    room = reading.room
    assert isinstance(room, nx.MemoryRoom)
    fact('room', room.bytes, int(room.bound), flag(room.complete), room.control_group)
    for held in reading.memories:
        assert isinstance(held, nx.HeldInMemory)
        fact('memory', place(held.memory), measured(held.held))

def holds(holdings):
    assert isinstance(holdings, nx.GraphNodeHoldings)
    fact('holds', place(holdings.memory), measured(holdings.held), holdings.own_bytes, holdings.shared_bytes)
    for limited in holdings.limits:
        assert isinstance(limited, nx.LimitedUse)
        fact(
            'limit', int(limited.resource), limited.limit_bytes, limited.copies, limited.used_bytes,
            limited.fullest_bytes,
        )
    for buffer in holdings.buffers:
        assert isinstance(buffer, nx.ConnectorBuffer)
        fact('buffer', buffer.connector, buffer.entity, buffer.buffer)
        if buffer.held_bytes is not None:
            fact('buffer holds', buffer.held_bytes)
        elif buffer.bounded_by is not None:
            fact('buffer bounded by', buffer.bounded_by)
        fact('buffer accounting', buffer.accounting)
        fact('buffer declaration', buffer.declared_bound)
        fact('buffer owner', buffer.owner, buffer.owner_count, buffer.shared_client)
        for limit in buffer.limits:
            assert isinstance(limit, nx.ConnectorBufferLimit)
            fact('buffer limit', limit.amount, limit.unit, limit.scope)

def graph_node(node):
    assert isinstance(node, nx.GraphNodeMemory)
    fact('graph node', node.entity_kind, node.entity)
    plan = node.plan
    if plan is None:
        fact('no plan')
    else:
        assert isinstance(plan, nx.GraphNodePlan)
        fact('plan', plan.request_bytes, planned(plan.planned), int(plan.basis), planned(plan.maximum))
    totals('graph node total', node.totals)
    for on_server in node.servers:
        assert isinstance(on_server, nx.GraphNodeOnServer)
        fact('on', on_server.server, None if on_server.planned is None else planned(on_server.planned))
        if on_server.holdings is None:
            fact('holdings', None)
            continue
        fact('holdings', len(on_server.holdings))
        for holdings in on_server.holdings:
            holds(holdings)

assert isinstance(memory, nx.DomainMemory)
totals('total', memory.totals)
for server in memory.servers:
    assert isinstance(server, nx.ServerMemory)
    fact('server', server.server)
    assert (server.reading is None) != (server.unavailable is None)
    if server.reading is None:
        fact('unavailable', server.unavailable)
    else:
        answered(server.reading)
for node in memory.graph_nodes:
    graph_node(node)
for branches in memory.branches:
    assert isinstance(branches, nx.LiveBranches)
    fact('branches', branches.parametrizer, branches.max_branches, branches.counted)
    for uncounted in branches.uncounted:
        assert isinstance(uncounted, nx.UncountedPartitions)
        fact('uncounted', int(uncounted.reason), uncounted.partitions, uncounted.server, uncounted.detail)
for crowded in memory.crowded:
    assert isinstance(crowded, nx.CrowdedParametrizer)
    fact('crowded', crowded.parametrizer, crowded.partitions, crowded.max_branches)
text = ''.join(line + chr(10) for line in lines)
assert text == expected, f'{text!r} is not {expected!r}'
",
                |py, globals| {
                    globals.set_item(
                        "memory",
                        memory.map(|memory| Bound::new(py, memory)).transpose()?,
                    )?;
                    globals.set_item("expected", expected)
                },
            );
        });
}
