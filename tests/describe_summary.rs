//! Steps for a streamed `DESCRIBE` summary: an owner held alive but slow, the parts that arrive
//! before it, and an operator's interrupt, which stops a read of state rows in the same way.

use std::time::Duration;

use cucumber::{gherkin::Step, given, then, when};
use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_core::{
    ClientError, CommandOutcome,
    wire::{CancellationStage, DescribeRecord},
};
use nervix_models::{
    ClusterNodeName, DomainName, DomainNodeRef, ModelKind, ModelName, ParametrizerName, Unit,
    parse_duration_text,
};
use nervix_primitives::{
    sync::{Arc as StdArc, CancellationToken, blocking::Mutex},
    task::AbortOnDropHandle,
};

use crate::{ScenarioWorld, docstring, expand_placeholders};

/// A `DESCRIBE` or a read of state rows that a client runs in the background, and every part it has
/// received so far.
pub(crate) struct BackgroundDescribe {
    records: StdArc<Mutex<Vec<DescribeRecord>>>,
    cancellation: CancellationToken,
    task: AbortOnDropHandle<Result<CommandOutcome, Report<ClientError>>>,
}

/// The entity of the scenario's domain that a step names by the kind its `DESCRIBE` writes.
pub(crate) fn described_entity(world: &ScenarioWorld, kind: &str, name: &str) -> DomainNodeRef {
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

struct ParametrizerAnswer {
    domain: DomainName,
    parametrizer: ParametrizerName,
    owner: ClusterNodeName,
}

impl ParametrizerAnswer {
    fn new(world: &ScenarioWorld, owner: &str, parametrizer: &str) -> Self {
        Self {
            domain: DomainName::try_from(world.domain.as_str())
                .assured("the scenario domain is an identifier-shaped name"),
            parametrizer: ParametrizerName::try_from(parametrizer)
                .assured("the scenario names a parametrizer"),
            owner: ClusterNodeName::try_from(owner).assured("the scenario names a node"),
        }
    }
}

#[given(expr = "node {string} has its holdings answer for parametrizer {string} held")]
fn given_holdings_answer_held(world: &mut ScenarioWorld, owner: String, parametrizer: String) {
    let answer = ParametrizerAnswer::new(world, &owner, &parametrizer);
    world.fault_injection.pause_parametrizer_holdings_answer(
        &answer.domain,
        &answer.parametrizer,
        &answer.owner,
    );
}

#[then(expr = "node {string} reaches the holdings answer hold for parametrizer {string}")]
async fn then_holdings_answer_hold_reached(
    world: &mut ScenarioWorld,
    owner: String,
    parametrizer: String,
) {
    let answer = ParametrizerAnswer::new(world, &owner, &parametrizer);
    nervix_primitives::time::timeout(
        Duration::from_secs(60),
        world
            .fault_injection
            .wait_for_parametrizer_holdings_answer_pause(
                &answer.domain,
                &answer.parametrizer,
                &answer.owner,
            ),
    )
    .await
    .expect("the DESCRIBE receives the owner's holdings answer and holds it");
}

#[when(expr = "node {string} has its holdings answer hold released for parametrizer {string}")]
fn when_holdings_answer_hold_released(
    world: &mut ScenarioWorld,
    owner: String,
    parametrizer: String,
) {
    let answer = ParametrizerAnswer::new(world, &owner, &parametrizer);
    world
        .fault_injection
        .release_parametrizer_holdings_answer_pause(
            &answer.domain,
            &answer.parametrizer,
            &answer.owner,
        );
}

#[when(expr = "client {string} runs this DESCRIBE in the background")]
#[when(expr = "client {string} runs this state read in the background")]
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

/// The lines the background `DESCRIBE` has delivered, in arrival order.
fn delivered_lines(world: &ScenarioWorld) -> Vec<String> {
    let describe = world
        .background_describe
        .as_ref()
        .verified("a preceding step started a background DESCRIBE");
    let records = describe.records.lock();
    let mut lines = Vec::new();
    for record in records.iter() {
        lines.extend(record.lines().iter().cloned());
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
        let delivered = delivered_lines(world);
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
    let delivered = delivered_lines(world);
    assert!(
        !delivered.iter().any(|line| line.starts_with(&prefix)),
        "the held unit reported before its owner answered: {delivered:?}"
    );
}

#[then(
    expr = "within {string} the background DESCRIBE has streamed {int} lines starting with \
            {string}"
)]
async fn then_background_describe_streamed_count(
    world: &mut ScenarioWorld,
    limit: String,
    expected: usize,
    prefix: String,
) {
    let limit = parse_duration_text(&limit).assured("the scenario duration is valid");
    let started = nervix_primitives::time::Instant::now();
    loop {
        let delivered = delivered_lines(world);
        let count = delivered
            .iter()
            .filter(|line| line.starts_with(&prefix))
            .count();
        if count == expected {
            return;
        }
        assert!(
            count < expected && started.elapsed() < limit,
            "expected {expected} streamed lines starting with {prefix:?}, got {delivered:?}"
        );
        nervix_primitives::time::sleep(Duration::from_millis(50)).await;
    }
}

#[then(
    expr = "the background DESCRIBE has streamed node {string} in at least {int} progress groups \
            of at most {int} units, covering at least {int} units"
)]
fn then_parametrizer_owner_groups(
    world: &mut ScenarioWorld,
    owner: String,
    min_groups: usize,
    max_units_per_group: usize,
    min_units: usize,
) {
    let describe = world
        .background_describe
        .as_ref()
        .verified("a preceding step started a background DESCRIBE");
    let records = describe.records.lock();
    let mut groups = Vec::new();
    for record in records.iter() {
        if let DescribeRecord::ParametrizerOwner {
            owner: Some(node),
            units,
            lines,
        } = record
            && node.as_str() == owner
        {
            assert_eq!(units.len(), lines.len(), "each unit has one display line");
            groups.push(units.len());
        }
    }
    assert!(
        groups.len() >= min_groups,
        "{owner} arrived in {groups:?}, fewer than {min_groups} groups"
    );
    assert!(
        groups
            .iter()
            .all(|count| *count > 0 && *count <= max_units_per_group),
        "{owner} arrived in {groups:?}, outside the per-record bound of {max_units_per_group}"
    );
    assert!(
        groups.iter().sum::<usize>() >= min_units,
        "{owner} arrived in {groups:?}, covering fewer than {min_units} units"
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
#[when("the background state read is interrupted")]
fn when_background_describe_interrupted(world: &mut ScenarioWorld) {
    world
        .background_describe
        .as_ref()
        .verified("a preceding step started a read in the background")
        .cancellation
        .cancel();
}

#[then(expr = "within {string} the background DESCRIBE ends as cancelled with nothing changed")]
#[then(expr = "within {string} the background state read ends as cancelled with nothing changed")]
async fn then_background_describe_cancelled(world: &mut ScenarioWorld, limit: String) {
    let limit = parse_duration_text(&limit).assured("the scenario duration is valid");
    let describe = world
        .background_describe
        .take()
        .verified("a preceding step started a read in the background");
    let ended = nervix_primitives::time::timeout(limit, describe.task)
        .await
        .expect("an interrupted read ends at once")
        .assured("the task of a background read is never aborted while awaited");
    let report = match ended {
        Ok(outcome) => panic!("the interrupted read completed: {}", outcome.message),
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
        "the interrupted read ended otherwise: {report:?}"
    );
}
