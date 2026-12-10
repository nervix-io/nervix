//! Steps for a streamed `DESCRIBE` summary: an owner held alive but slow, the parts that arrive
//! before it, and an operator's interrupt.

use std::time::Duration;

use cucumber::{gherkin::Step, given, then, when};
use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_core::{
    ClientError, CommandOutcome,
    wire::{CancellationStage, DescribeRecord},
};
use nervix_models::{DomainName, DomainNodeRef, ModelKind, ModelName, Unit, parse_duration_text};
use nervix_primitives::{
    sync::{Arc as StdArc, CancellationToken, blocking::Mutex},
    task::AbortOnDropHandle,
};

use crate::{ScenarioWorld, docstring, expand_placeholders};

/// A `DESCRIBE` a client runs in the background, and every part it has received so far.
pub(crate) struct BackgroundDescribe {
    records: StdArc<Mutex<Vec<DescribeRecord>>>,
    cancellation: CancellationToken,
    task: AbortOnDropHandle<Result<CommandOutcome, Report<ClientError>>>,
}

fn described_entity(world: &ScenarioWorld, kind: &str, name: &str) -> DomainNodeRef {
    let kind = match kind {
        "DEDUPLICATOR" => ModelKind::Deduplicator,
        "REORDERER" => ModelKind::Reorderer,
        "CORRELATOR" => ModelKind::Correlator,
        "INFERENCER" => ModelKind::Inferencer,
        "RELAY" => ModelKind::Relay,
        "WINDOW_PROCESSOR" => ModelKind::WindowProcessor,
        other => panic!("no DESCRIBE summary step for kind {other}"),
    };
    DomainNodeRef::node_in(
        DomainName::try_from(world.domain.as_str())
            .assured("the scenario domain is an identifier-shaped name"),
        kind,
        ModelName::try_from(expand_placeholders(world, name).as_str())
            .assured("the scenario entity is an identifier-shaped name"),
    )
}

fn partition(index: u32) -> Unit {
    Unit::partition(index)
}

#[given(expr = "the count answer of partition {int} of {word} {string} is held")]
fn given_count_answer_held(world: &mut ScenarioWorld, index: u32, kind: String, name: String) {
    let entity = described_entity(world, &kind, &name);
    world
        .fault_injection
        .pause_state_count_answer(entity, partition(index));
}

#[then(expr = "the count answer hold of partition {int} of {word} {string} is reached")]
async fn then_count_answer_hold_reached(
    world: &mut ScenarioWorld,
    index: u32,
    kind: String,
    name: String,
) {
    let entity = described_entity(world, &kind, &name);
    nervix_primitives::time::timeout(
        Duration::from_secs(60),
        world
            .fault_injection
            .wait_for_state_count_answer_pause(&entity, partition(index)),
    )
    .await
    .expect("the owner begins to answer the count read while the scenario holds it");
}

#[when(expr = "the count answer hold of partition {int} of {word} {string} is released")]
fn when_count_answer_hold_released(
    world: &mut ScenarioWorld,
    index: u32,
    kind: String,
    name: String,
) {
    let entity = described_entity(world, &kind, &name);
    world
        .fault_injection
        .release_state_count_answer_pause(&entity, partition(index));
}

#[when(expr = "client {string} runs this DESCRIBE in the background")]
async fn when_client_describes_in_background(
    world: &mut ScenarioWorld,
    name: String,
    #[step] step: &Step,
) {
    let name = expand_placeholders(world, &name);
    let query = expand_placeholders(world, docstring(step));
    let client = world
        .transaction_clients
        .get(&name)
        .unwrap_or_else(|| panic!("client '{name}' must be connected"))
        .clone();
    let records = StdArc::new(Mutex::new(Vec::new()));
    let received = records.clone();
    let cancellation = CancellationToken::new();
    let cancel = cancellation.clone();
    let execution = client
        .prepare_execution(query)
        .await
        .with_describe_records(move |record| received.lock().push(record));
    let task = AbortOnDropHandle::new(nervix_primitives::task::spawn(async move {
        client
            .execute_prepared_with_cancellation(&execution, &cancel)
            .await
    }));
    world.background_describe = Some(BackgroundDescribe {
        records,
        cancellation,
        task,
    });
}

/// The lines every unit record of the background `DESCRIBE` has delivered, in arrival order.
fn delivered_unit_lines(world: &ScenarioWorld) -> Vec<String> {
    let describe = world
        .background_describe
        .as_ref()
        .verified("a preceding step started a background DESCRIBE");
    let records = describe.records.lock();
    let mut lines = Vec::new();
    for record in records.iter() {
        if let DescribeRecord::Unit { lines: unit, .. } = record {
            lines.extend(unit.iter().cloned());
        }
    }
    lines
}

#[then(expr = "within {string} the background DESCRIBE has streamed these lines")]
async fn then_background_describe_streamed(
    world: &mut ScenarioWorld,
    limit: String,
    #[step] step: &Step,
) {
    let limit = parse_duration_text(&limit).assured("the scenario duration is valid");
    let expected = expand_placeholders(world, docstring(step));
    let started = nervix_primitives::time::Instant::now();
    loop {
        let delivered = delivered_unit_lines(world);
        let missing = expected
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty())
            .filter(|line| !delivered.iter().any(|got| got == line))
            .map(str::to_owned)
            .collect::<Vec<_>>();
        if missing.is_empty() {
            return;
        }
        assert!(
            started.elapsed() < limit,
            "the background DESCRIBE has not streamed {missing:?}; it streamed {delivered:?}"
        );
        nervix_primitives::time::sleep(Duration::from_millis(50)).await;
    }
}

#[then(expr = "the background DESCRIBE has streamed no line starting with {string}")]
fn then_background_describe_streamed_no(world: &mut ScenarioWorld, prefix: String) {
    let delivered = delivered_unit_lines(world);
    assert!(
        !delivered.iter().any(|line| line.starts_with(&prefix)),
        "the held unit reported before its owner answered: {delivered:?}"
    );
}

#[then(expr = "within {string} the background DESCRIBE completes with every unit in order")]
async fn then_background_describe_completes(
    world: &mut ScenarioWorld,
    limit: String,
    #[step] step: &Step,
) {
    let limit = parse_duration_text(&limit).assured("the scenario duration is valid");
    let expected = expand_placeholders(world, docstring(step));
    let describe = world
        .background_describe
        .take()
        .verified("a preceding step started a background DESCRIBE");
    let outcome = nervix_primitives::time::timeout(limit, describe.task)
        .await
        .expect("the DESCRIBE completes once every owner answered")
        .assured("the background DESCRIBE task is never aborted while awaited")
        .unwrap_or_else(|error| panic!("the DESCRIBE failed: {error:#}"));
    assert!(outcome.succeeded(), "{}", outcome.message);
    assert!(
        !outcome.message.contains("unavailable (deadline)"),
        "a summary never reports a deadline: {}",
        outcome.message
    );
    let mut position = 0;
    for line in expected
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
    {
        let Some(found) = outcome.message[position..].find(line) else {
            panic!(
                "the final DESCRIBE text lacks {line:?} after position {position}:\n{}",
                outcome.message
            );
        };
        position += found + line.len();
    }
    world.last_command_output = Some(outcome.message);
}

#[when("the background DESCRIBE is interrupted")]
fn when_background_describe_interrupted(world: &mut ScenarioWorld) {
    world
        .background_describe
        .as_ref()
        .verified("a preceding step started a background DESCRIBE")
        .cancellation
        .cancel();
}

#[then(expr = "within {string} the background DESCRIBE ends as cancelled with nothing changed")]
async fn then_background_describe_cancelled(world: &mut ScenarioWorld, limit: String) {
    let limit = parse_duration_text(&limit).assured("the scenario duration is valid");
    let describe = world
        .background_describe
        .take()
        .verified("a preceding step started a background DESCRIBE");
    let ended = nervix_primitives::time::timeout(limit, describe.task)
        .await
        .expect("an interrupted DESCRIBE ends at once")
        .assured("the background DESCRIBE task is never aborted while awaited");
    let report = match ended {
        Ok(outcome) => panic!("the interrupted DESCRIBE completed: {}", outcome.message),
        Err(report) => report,
    };
    assert!(
        matches!(
            report.current_context(),
            ClientError::RequestCancelled {
                stage: CancellationStage::BeforeAdmission,
                ..
            }
        ),
        "the interrupted DESCRIBE ended otherwise: {report:?}"
    );
}
