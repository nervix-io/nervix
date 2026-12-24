//! Statements that change the rows of a state table: held at one unit, called off, and read back as
//! the typed report their outcome carries.
//!
//! Outside the layer order: a harness module.
//! - **Owns.** The hold of one unit's change, the statement a client runs in the background with
//!   its interrupt, and the lines a scenario lists a report's facts as.
//! - **Depends on.** The scenario world, its fault injector and the Rust client's typed outcome.
//! - **Must not know.** How a node finds or changes the rows, or the text an answer renders the
//!   report as.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "runs state changes and observes their typed reports through public sessions"
    )
)]

mod posted_events;

use std::{num::ParseIntError, str::FromStr, time::Duration};

use cucumber::{Parameter, gherkin::Step, given, then, when};
use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_core::{ClientError, CommandOutcome};
use nervix_models::{
    DomainName, DomainNodeRef, DomainNodeUnitRef, ModelKind, ModelName, PartitionChangeOutcome,
    StateChangeReport, Unit, UnitKind, parse_duration_text,
};
use nervix_primitives::{sync::CancellationToken, task::AbortOnDropHandle};

pub(crate) use self::posted_events::PostedEvents;
use crate::{ScenarioWorld, docstring, expand_placeholders};

/// How long a scenario waits for a held page to reach its hold or to leave it.
const HOLD_WAIT: Duration = Duration::from_secs(60);

/// A statement that changes state rows, which a client runs in the background.
pub(crate) struct BackgroundStateChange {
    interrupt: CancellationToken,
    task: AbortOnDropHandle<Result<CommandOutcome, Report<ClientError>>>,
}

/// How a step names a unit of a graph node: `partition 3`, or `the only unit` of a node without a
/// parametrizer or with a single partition.
#[derive(Debug, Clone, Copy, Parameter)]
#[param(name = "unit", regex = r"partition \d+|the only unit")]
struct NamedUnit(Unit);

impl FromStr for NamedUnit {
    type Err = ParseIntError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let unit = match text.strip_prefix("partition ") {
            Some(index) => Unit::partition(index.parse()?),
            None => Unit::SINGLE,
        };
        Ok(Self(unit))
    }
}

/// The unit a step names of a graph node it names, such as `DEDUPLICATOR "seen"`.
fn changed_unit(
    world: &ScenarioWorld,
    NamedUnit(unit): NamedUnit,
    kind: &str,
    name: &str,
) -> DomainNodeUnitRef {
    let kind = match kind {
        "DEDUPLICATOR" => ModelKind::Deduplicator,
        "RELAY" => ModelKind::Relay,
        other => panic!("a {other} keeps no table a statement changes"),
    };
    let entity = DomainNodeRef::node_in(
        DomainName::try_from(world.domain.as_str())
            .assured("the scenario domain is an identifier-shaped name"),
        kind,
        ModelName::try_from(expand_placeholders(world, name).as_str())
            .assured("the scenario entity is an identifier-shaped name"),
    );
    DomainNodeUnitRef::new(entity, unit)
}

#[given(expr = "the state change of {unit} of {word} {string} is held")]
fn given_state_change_held(world: &mut ScenarioWorld, unit: NamedUnit, kind: String, name: String) {
    let unit = changed_unit(world, unit, &kind, &name);
    world.fault_injection.pause_state_change(unit);
}

/// Holds the change once the unit has changed as many branches as one page takes.
#[given(expr = "the state change of {unit} of {word} {string} is held after its first page")]
fn given_state_change_held_after_its_first_page(
    world: &mut ScenarioWorld,
    unit: NamedUnit,
    kind: String,
    name: String,
) {
    let unit = changed_unit(world, unit, &kind, &name);
    world.fault_injection.pause_state_change_after(unit, 1);
}

#[then(expr = "the state change of {unit} of {word} {string} reaches its hold")]
async fn then_state_change_reaches_its_hold(
    world: &mut ScenarioWorld,
    unit: NamedUnit,
    kind: String,
    name: String,
) {
    let unit = changed_unit(world, unit, &kind, &name);
    nervix_primitives::time::timeout(
        HOLD_WAIT,
        world.fault_injection.wait_for_state_change(&unit),
    )
    .await
    .expect("the unit's owner begins the change while the scenario holds it");
}

#[when(expr = "the held state change of {unit} of {word} {string} is released")]
fn when_state_change_released(
    world: &mut ScenarioWorld,
    unit: NamedUnit,
    kind: String,
    name: String,
) {
    let unit = changed_unit(world, unit, &kind, &name);
    world.fault_injection.release_state_change(&unit);
}

/// The owner gives the held page up without the scenario's release, because the statement was
/// called off or the unit's task ended.
#[then(expr = "the held state change of {unit} of {word} {string} is given up")]
async fn then_held_state_change_is_given_up(
    world: &mut ScenarioWorld,
    unit: NamedUnit,
    kind: String,
    name: String,
) {
    let unit = changed_unit(world, unit, &kind, &name);
    nervix_primitives::time::timeout(
        HOLD_WAIT,
        world.fault_injection.wait_until_state_change_left(&unit),
    )
    .await
    .expect("the owner gives up a page whose statement or unit ended");
}

#[when(expr = "client {string} begins this state change in the background")]
async fn when_client_begins_state_change_in_background(
    world: &mut ScenarioWorld,
    name: String,
    #[step] step: &Step,
) {
    assert!(
        world.background_state_change.is_none(),
        "a background state change is already active"
    );
    let name = expand_placeholders(world, &name);
    let statement = expand_placeholders(world, docstring(step));
    let client = world
        .transaction_clients
        .get(&name)
        .unwrap_or_else(|| panic!("client '{name}' must be connected"))
        .clone();
    let interrupt = CancellationToken::new();
    let interrupted = interrupt.clone();
    let execution = client.prepare_execution(statement).await;
    let task = AbortOnDropHandle::new(nervix_primitives::task::spawn(async move {
        client
            .execute_prepared_with_cancellation(&execution, &interrupted)
            .await
    }));
    world.background_state_change = Some(BackgroundStateChange { interrupt, task });
}

/// What Ctrl-C does in the CLI: the client asks the node to cancel, and waits for the outcome.
#[when("the background state change is interrupted")]
fn when_background_state_change_is_interrupted(world: &mut ScenarioWorld) {
    world
        .background_state_change
        .as_ref()
        .verified("a preceding step began a background state change")
        .interrupt
        .cancel();
}

/// Ends the session the statement runs in without asking for its outcome, as a client that exits
/// or loses its connection does.
#[when(expr = "client {string} drops the session of its background state change")]
fn when_client_drops_the_session_of_its_state_change(world: &mut ScenarioWorld, name: String) {
    let name = expand_placeholders(world, &name);
    let change = world
        .background_state_change
        .take()
        .verified("a preceding step began a background state change");
    let client = world
        .transaction_clients
        .remove(&name)
        .unwrap_or_else(|| panic!("client '{name}' must be connected"));
    drop(change);
    drop(client);
}

#[then(expr = "the background state change is still running after {string}")]
async fn then_background_state_change_is_still_running(
    world: &mut ScenarioWorld,
    duration: String,
) {
    let window = parse_duration_text(&duration).assured("the step's window is a valid duration");
    let change = world
        .background_state_change
        .as_mut()
        .verified("a preceding step began a background state change");
    if let Ok(ended) = nervix_primitives::time::timeout(window, &mut change.task).await {
        panic!(
            "the background state change ended within {duration} while it was meant to wait: \
             {ended:?}"
        );
    }
}

/// Waits for the statement's outcome and keeps it as the last client outcome. The outcome of a
/// statement that did not apply everywhere is a failed command, whose message is the last error.
#[then(expr = "within {string} the background state change ends")]
async fn then_background_state_change_ends(world: &mut ScenarioWorld, limit: String) {
    let bound = parse_duration_text(&limit).assured("the step's bound is a valid duration");
    let change = world
        .background_state_change
        .take()
        .verified("a preceding step began a background state change");
    let outcome = nervix_primitives::time::timeout(bound, change.task)
        .await
        .unwrap_or_else(|_| panic!("the background state change did not end within {limit}"))
        .assured("the background state change is never aborted while it is awaited")
        .unwrap_or_else(|error| panic!("the background state change has no outcome: {error:#}"));
    world.last_command_output = None;
    world.last_command_error = None;
    if outcome.succeeded() {
        world.last_command_output = Some(outcome.message.clone());
    } else {
        world.last_command_error = Some(outcome.message.clone());
    }
    world.last_client_outcome = Some(outcome);
}

fn last_outcome(world: &ScenarioWorld) -> &CommandOutcome {
    world
        .last_client_outcome
        .as_ref()
        .expect("a preceding step read a command's outcome through a client")
}

/// How a report's lines name a unit: `partition 3`, or `single unit` for the one unit of a graph
/// node without a parametrizer or with a single partition.
fn unit_name(unit: Unit) -> String {
    match unit.kind() {
        UnitKind::Single => "single unit".to_string(),
        UnitKind::Partition(index) => format!("partition {index}"),
        UnitKind::Instance(index) => format!("instance {index}"),
    }
}

fn report_lines(report: &StateChangeReport) -> Vec<String> {
    let mut lines = vec![format!(
        "{} {} of {} {}",
        report.operation.as_str(),
        report.table.name(),
        report.target.kind.as_str(),
        report.target.identifier.as_str()
    )];
    for partition in &report.partitions {
        let outcome = match partition.outcome {
            PartitionChangeOutcome::Applied => "applied".to_string(),
            PartitionChangeOutcome::Cancelled(cause) => format!("cancelled {}", cause.as_str()),
            PartitionChangeOutcome::Failed(failure) => format!("failed {}", failure.as_str()),
        };
        let counts = &partition.counts;
        lines.push(format!(
            "{}: {outcome}, examined {}, changed {}, rows {}, in flight {}",
            unit_name(partition.unit),
            counts.branches_examined,
            counts.branches_changed,
            counts.rows_changed,
            counts.rows_in_flight,
        ));
    }
    for failed in report.failed_branches.shown() {
        lines.push(format!(
            "failed branch of {}: {}",
            unit_name(failed.unit),
            failed.failure.as_str()
        ));
    }
    if report.failed_branches.not_shown() > 0 {
        lines.push(format!(
            "failed branches not shown: {}",
            report.failed_branches.not_shown()
        ));
    }
    lines
}

/// Compares the typed state change report of the last client outcome with the listed lines, in
/// their order: `<operation> <table> of <kind> <name>`, then for each partition
/// `partition <n>: <outcome>, examined <n>, changed <n>, rows <n>, in flight <n>`, where the outcome
/// is `applied`, `cancelled <cause>` or `failed <reason>`, then
/// `failed branch of partition <n>: <reason>` for each branch the report lists.
#[then("the typed state change report is")]
fn then_typed_state_change_report_is(world: &mut ScenarioWorld, #[step] step: &Step) {
    let outcome = last_outcome(world);
    let Some(report) = outcome.state_change.as_deref() else {
        panic!(
            "the last command carried no state change report: {}",
            outcome.message
        );
    };
    let expected = expand_placeholders(world, docstring(step))
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(str::to_string)
        .collect::<Vec<_>>();
    assert_eq!(report_lines(report), expected, "{}", outcome.message);
    assert_eq!(
        outcome.succeeded(),
        report.is_applied(),
        "a command succeeds exactly when every partition applied its change: {}",
        outcome.message
    );
}

#[then("the last command carries no state change report")]
fn then_last_command_carries_no_state_change_report(world: &mut ScenarioWorld) {
    let outcome = last_outcome(world);
    assert!(
        outcome.state_change.is_none(),
        "the last command changed no state rows: {:?}",
        outcome.state_change
    );
}
