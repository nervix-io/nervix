//! The typed memory plan and memory warnings a command's outcome carries beside its message.
//!
//! Outside the layer order: a harness module.
//! - **Owns.** Reading both from the last client outcome, the lines a scenario lists the warnings
//!   as, and the pointers it reads the plan by.
//! - **Depends on.** The scenario world, the Rust client's typed outcome and the vocabulary's plans
//!   and warnings.
//! - **Must not know.** How a graph is planned, how a server is chosen, or the text a command
//!   prints for either.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "observes typed memory plans and warnings through public sessions"
    )
)]

use cucumber::{gherkin::Step, then};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_core::CommandOutcome;
use nervix_models::{MemoryWarnings, PlanBasis, PlannedMemory};

use crate::{ScenarioWorld, assert_json_values, docstring, expand_placeholders};

fn last_outcome(world: &ScenarioWorld) -> &CommandOutcome {
    world
        .last_client_outcome
        .as_ref()
        .expect("a preceding step read a command's outcome through a client")
}

/// The bytes of a figure, with `or more` when a part of what it stands for has no limit.
fn bytes(planned: PlannedMemory) -> String {
    match planned {
        PlannedMemory::Exactly(bytes) => bytes.to_string(),
        PlannedMemory::AtLeast(bytes) => format!("{bytes} or more"),
    }
}

fn basis(basis: PlanBasis) -> &'static str {
    match basis {
        PlanBasis::Request => "request",
        PlanBasis::Maximum => "maximum",
    }
}

/// One line for each server, graph node and parametrizer the warnings name, with every size in
/// bytes.
fn warning_lines(warnings: &MemoryWarnings) -> Vec<String> {
    let MemoryWarnings {
        shortfalls,
        awaiting,
        crowded,
    } = warnings;
    let mut lines = Vec::new();
    for shortfall in shortfalls {
        let short_by = shortfall
            .short_by()
            .assured("a warning names only servers that lack the room");
        lines.push(format!(
            "{}: planned {}, room {}, short by {}",
            shortfall.server,
            bytes(shortfall.planned()),
            shortfall.room.bytes,
            bytes(short_by)
        ));
        for node in &shortfall.nodes {
            let mut line = format!(
                "{}: {}: units {}, {} by {}",
                shortfall.server,
                node.node.in_words(),
                node.units,
                bytes(node.planned),
                basis(node.basis)
            );
            if let Some(server) = &node.elsewhere {
                line.push_str(&format!(", room on {server}"));
            }
            lines.push(line);
        }
    }
    for node in awaiting {
        lines.push(format!(
            "pending: {}: {} by {}",
            node.node.in_words(),
            bytes(node.planned),
            basis(node.basis)
        ));
    }
    for parametrizer in crowded {
        lines.push(format!(
            "crowded: {}: partitions {}, max branches {}",
            parametrizer.parametrizer, parametrizer.partitions, parametrizer.max_branches
        ));
    }
    lines
}

/// Compares the typed memory warnings of the last client outcome with the listed lines, in order:
/// `<server>: planned <bytes>, room <bytes>, short by <bytes>`, then for each graph node it names
/// `<server>: <kind> <name>: units <count>, <bytes> by request|maximum[, room on <server>]`;
/// `pending: <kind> <name>: <bytes> by request|maximum`; and
/// `crowded: <parametrizer>: partitions <count>, max branches <count>`.
#[then("the typed memory warnings are")]
fn then_typed_memory_warnings_are(world: &mut ScenarioWorld, #[step] step: &Step) {
    let outcome = last_outcome(world);
    let warnings = outcome.memory_warnings.as_deref().unwrap_or_else(|| {
        panic!(
            "the last command carried no memory warnings: {}",
            outcome.message
        )
    });
    let mut expected = Vec::new();
    for line in expand_placeholders(world, docstring(step)).lines() {
        let line = line.trim();
        if !line.is_empty() {
            expected.push(line.to_string());
        }
    }
    assert_eq!(warning_lines(warnings), expected);
}

#[then("the last command carries no memory warnings")]
fn then_last_command_carries_no_memory_warnings(world: &mut ScenarioWorld) {
    let outcome = last_outcome(world);
    assert!(
        outcome.memory_warnings.is_none(),
        "the last command warned about memory: {:?}",
        outcome.memory_warnings
    );
}

/// Reads the memory plan of the whole transaction from the typed inspection the last client outcome
/// carried, by `pointer = literal` lines that address it as its JSON does.
#[then("the last inspection plans memory where")]
fn then_last_inspection_plans_memory_where(world: &mut ScenarioWorld, #[step] step: &Step) {
    let expected = expand_placeholders(world, docstring(step));
    let outcome = last_outcome(world);
    let inspection = outcome.inspection.as_ref().unwrap_or_else(|| {
        panic!(
            "the last command carried no inspection: {}",
            outcome.message
        )
    });
    let plan = inspection
        .report
        .memory()
        .expect("the inspected transaction has a memory plan");
    let plan = serde_json::to_value(plan).assured("a memory plan has a JSON form");
    assert_json_values(&expected, &plan);
}
