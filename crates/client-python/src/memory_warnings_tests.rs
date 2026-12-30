//! Complete memory warnings through the Python classes.

use std::fmt::Write as _;

use meticulous::ResultExt as _;
use nervix_arbitrary::{Arbitrary, Domain};
use nervix_client_core::{CommandDisposition, CommandOutcome};
use nervix_client_host as host;
use nervix_models::{MemoryRoomBound, MemoryWarnings, PlanBasis, PlannedMemory};
use pyo3::prelude::*;

fn outcome(warnings: MemoryWarnings) -> host::Outcome {
    host::Outcome::new(CommandOutcome {
        execution_reference: None,
        origin: None,
        disposition: CommandDisposition::Completed {
            already_existed: false,
        },
        message: String::new(),
        diagnostics: Vec::new(),
        statements: Vec::new(),
        transaction: None,
        transaction_admission: None,
        inspection: None,
        state: None,
        entity_labels: None,
        node_inspection: None,
        resource: None,
        subscription: None,
        resource_upload: None,
        backup: None,
        restore: None,
        drop_report: None,
        stop_report: None,
        state_change: None,
        memory_warnings: Some(Box::new(warnings)),
        domain_memory: None,
        cluster_status: None,
        sync_report: None,
        user_inspection: None,
    })
}

/// A planned figure as Python writes it from its attributes.
fn planned(planned: PlannedMemory) -> String {
    let at_least = if planned.is_partial() {
        "True"
    } else {
        "False"
    };
    format!("{} {at_least}", planned.known_bytes())
}

fn basis(basis: PlanBasis) -> &'static str {
    match basis {
        PlanBasis::Request => "REQUEST",
        PlanBasis::Maximum => "MAXIMUM",
    }
}

/// Every fact of the warnings as the Python code writes it from the classes' attributes, with the
/// name of each enumeration's member.
fn expected_text(warnings: &MemoryWarnings) -> String {
    let mut text = String::new();
    for shortfall in &warnings.shortfalls {
        let (bound, group) = match &shortfall.room.bound {
            MemoryRoomBound::Data => ("DATA", None),
            MemoryRoomBound::AvailableRam => ("AVAILABLE_RAM", None),
            MemoryRoomBound::ControlGroup(group) => ("CONTROL_GROUP", Some(group.path.as_str())),
        };
        writeln!(
            text,
            "server {} {} {}",
            shortfall.server,
            planned(shortfall.planned()),
            planned(shortfall.short_by().unwrap_or(PlannedMemory::NOTHING)),
        )
        .assured("writing to a String cannot fail");
        let complete = if shortfall.room.is_complete() {
            "True"
        } else {
            "False"
        };
        writeln!(
            text,
            "room {} {bound} {complete} {}",
            shortfall.room.bytes,
            group.unwrap_or("None")
        )
        .assured("writing to a String cannot fail");
        for node in &shortfall.nodes {
            let elsewhere = match &node.elsewhere {
                Some(server) => server.as_str(),
                None => "None",
            };
            writeln!(
                text,
                "node {} {} {} {} {} {elsewhere}",
                node.node.kind.keyword_phrase(),
                node.node.identifier,
                node.units,
                planned(node.planned),
                basis(node.basis)
            )
            .assured("writing to a String cannot fail");
        }
    }
    for awaiting in &warnings.awaiting {
        writeln!(
            text,
            "awaiting {} {} {} {}",
            awaiting.node.kind.keyword_phrase(),
            awaiting.node.identifier,
            planned(awaiting.planned),
            basis(awaiting.basis)
        )
        .assured("writing to a String cannot fail");
    }
    for crowded in &warnings.crowded {
        writeln!(
            text,
            "crowded {} {} {}",
            crowded.parametrizer, crowded.partitions, crowded.max_branches
        )
        .assured("writing to a String cannot fail");
    }
    text
}

#[test]
fn bolero_memory_warnings_reach_python_complete() {
    bolero::check!()
        .with_iterations(128)
        .with_max_len(1024)
        .for_each(|input: &[u8]| {
            let warnings = Arbitrary::new(input, Domain::Vocabulary).memory_warnings();
            let expected = expected_text(&warnings);
            let outcome = outcome(warnings);
            let warned = outcome
                .memory_warnings()
                .map(crate::memory_warnings::MemoryWarnings::new);
            drop(outcome);
            super::run_with(
                c"
def member(value):
    return str(value).rpartition('.')[2]

def planned(figure):
    assert isinstance(figure, nx.PlannedMemory)
    return f'{figure.bytes} {figure.at_least}'

assert isinstance(warned, nx.MemoryWarnings)
lines = []
for shortfall in warned.shortfalls:
    assert isinstance(shortfall, nx.ServerShortfall)
    lines.append(f'server {shortfall.server} {planned(shortfall.planned)} {planned(shortfall.short_by)}')
    room = shortfall.room
    assert isinstance(room, nx.MemoryRoom)
    lines.append(f'room {room.bytes} {member(room.bound)} {room.complete} {room.control_group}')
    for node in shortfall.nodes:
        assert isinstance(node, nx.NodeShortfall)
        lines.append(
            f'node {node.entity_kind} {node.entity} {node.units} {planned(node.planned)}'
            f' {member(node.basis)} {node.elsewhere}'
        )
for awaiting in warned.awaiting:
    assert isinstance(awaiting, nx.AwaitingMemory)
    lines.append(
        f'awaiting {awaiting.entity_kind} {awaiting.entity} {planned(awaiting.planned)}'
        f' {member(awaiting.basis)}'
    )
for crowded in warned.crowded:
    assert isinstance(crowded, nx.CrowdedParametrizer)
    lines.append(f'crowded {crowded.parametrizer} {crowded.partitions} {crowded.max_branches}')
text = ''.join(line + chr(10) for line in lines)
assert text == expected, f'{text!r} is not {expected!r}'
",
                |py, globals| {
                    globals.set_item(
                        "warned",
                        warned.map(|warnings| Bound::new(py, warnings)).transpose()?,
                    )?;
                    globals.set_item("expected", expected)
                },
            );
        });
}
