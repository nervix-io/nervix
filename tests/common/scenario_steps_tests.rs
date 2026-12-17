//! Regressions of the step a running scenario publishes.

use std::{future, time::Duration};

use cucumber::{World as _, WriterExt as _, given, then, when, writer};
use meticulous::{OptionExt as _, ResultExt as _};

use super::{
    scenario_phase::{ActiveScenario, ActiveScenarioRegistration, ScenarioIdentity, ScenarioPhase},
    scenario_schedule::ScenarioLength,
    scenario_steps::StepPublisher,
    suite_watchdog::{SuiteRun, SuiteWatchdog},
    tests::WATCHDOG_REGRESSIONS,
};

const FEATURE: &str = "Harness liveness steps";

/// A world whose steps run through the real Cucumber runner, which registers its scenario as the
/// suite's own world does.
#[derive(Debug, Default, cucumber::World)]
struct SteppedWorld {
    registration: Option<ActiveScenarioRegistration>,
}

#[given("a step that returns")]
#[then("a step that returns")]
fn a_step_that_returns(_world: &mut SteppedWorld) {}

#[when(expr = "a step for {word} never returns")]
async fn a_step_that_never_returns(_world: &mut SteppedWorld, _tenant: String) {
    future::pending::<()>().await;
}

fn published(identity: &ScenarioIdentity) -> ActiveScenario {
    let mut newest = None;
    for active in ActiveScenario::active() {
        if &active.identity == identity {
            newest = Some(active);
        }
    }
    newest.verified("the scenario stays registered while the regression holds its registration")
}

fn register(scenario: &str, line: usize) -> ActiveScenarioRegistration {
    ActiveScenarioRegistration::start(FEATURE, scenario, line, ScenarioLength::Ordinary)
}

/// The suite's writers print a scenario only once it has ended, so the report of a suite timeout is
/// the only output that can name the step a scenario never returned from. The run here is the real
/// one: Cucumber parses the feature, runs its steps and hands their events to the writers.
#[nervix_primitives::test(start_paused = true)]
async fn the_step_a_scenario_never_returns_from_is_named_by_the_suite_timeout() {
    // A suite timeout asks every live node of the process to stop, other regressions' included.
    let _serialized = WATCHDOG_REGRESSIONS.lock().await;
    let directory = tempfile::tempdir().assured("a test creates its own temporary directory");
    let feature = directory.path().join("stalled.feature");
    let text = format!(
        "Feature: {FEATURE}\n\n  Scenario Outline: one step of an outline stalls\n    Given a \
         step that returns\n    When a step for <tenant> never returns\n    Then a step that \
         returns\n\n    Examples:\n      | tenant |\n      | acme   |\n"
    );
    std::fs::write(&feature, text).assured("the temporary directory is writable");

    let budget = Duration::from_secs(30);
    let run = SteppedWorld::cucumber()
        .before(|feature, _rule, scenario, world: &mut SteppedWorld| {
            let registration = ActiveScenarioRegistration::start(
                &feature.name,
                &scenario.name,
                scenario.position.line,
                ScenarioLength::Ordinary,
            );
            registration.enter(ScenarioPhase::Body);
            world.registration = Some(registration);
            Box::pin(future::ready(()))
        })
        .with_writer(StepPublisher::new(
            writer::Basic::raw(
                std::io::sink(),
                writer::Coloring::Never,
                writer::Verbosity::Default,
            )
            .summarized()
            .normalized(),
        ))
        .fail_on_skipped()
        .with_default_cli()
        .run(feature);
    let SuiteRun::TimedOut(timeout) = SuiteWatchdog::new(budget, Duration::from_secs(5))
        .bound(run)
        .await
    else {
        panic!("a step that never returns keeps the run from completing");
    };

    let mut stalled = None;
    for scenario in &timeout.stall.scenarios {
        if scenario.active.identity.feature == FEATURE
            && scenario.active.identity.scenario == "one step of an outline stalls"
        {
            stalled = Some(scenario.active.clone());
        }
    }
    let stalled = stalled.verified("the stalled scenario is registered until its world is dropped");
    let step = stalled
        .step
        .as_ref()
        .verified("the scenario's second step started and never ended");
    assert_eq!(step.text, "When a step for acme never returns");
    assert_eq!(step.line, 5);
    assert!(
        step.age() >= budget,
        "the step ran for the whole budget: {:?}",
        step.age()
    );
    let report = timeout.to_string();
    assert!(
        report.contains(r#"step="When a step for acme never returns" step_line=5 step_age="#),
        "{report}"
    );
}

#[nervix_primitives::test(start_paused = true)]
async fn a_step_is_published_from_its_start_to_its_end() {
    let scenario = register("a step starts and ends", 20);
    scenario.enter(ScenarioPhase::Body);
    assert!(published(scenario.identity()).step.is_none());

    ActiveScenario::step_started(scenario.identity(), "Given a first step".to_string(), 21);
    nervix_primitives::time::advance(Duration::from_secs(7)).await;
    let running = published(scenario.identity());
    let step = running
        .step
        .as_ref()
        .verified("the step started and has not ended");
    assert_eq!(step.age(), Duration::from_secs(7));
    assert!(
        running
            .to_string()
            .ends_with(r#"step="Given a first step" step_line=21 step_age=7s"#),
        "{running}"
    );

    ActiveScenario::step_ended(scenario.identity());
    let between = published(scenario.identity());
    assert!(between.step.is_none());
    assert!(!between.to_string().contains("step="), "{between}");

    // A body that ends with its step still in flight, as a failed one can, leaves no step behind.
    ActiveScenario::step_started(scenario.identity(), "Then a second step".to_string(), 22);
    scenario.enter(ScenarioPhase::BodyComplete);
    assert!(published(scenario.identity()).step.is_none());
}

/// Cucumber keeps the world of a failed attempt, and with it that attempt's entry, while the retry
/// runs. A step names only its scenario, so it has to reach the retry and leave the ended attempt
/// alone.
#[nervix_primitives::test]
async fn a_step_belongs_to_the_newest_attempt_of_its_scenario() {
    let first = register("a retried scenario steps", 30);
    first.enter(ScenarioPhase::Body);
    first.enter(ScenarioPhase::Finished);
    let retry = register("a retried scenario steps", 30);
    retry.enter(ScenarioPhase::Body);

    ActiveScenario::step_started(retry.identity(), "Given a step".to_string(), 31);
    for active in ActiveScenario::active() {
        if &active.identity == retry.identity() {
            assert_eq!(active.step.is_some(), active.attempt == 2, "{active}");
        }
    }

    // Dropping the ended attempt does not take the retry's steps away, and a scenario nothing holds
    // any more publishes nothing.
    let identity = retry.identity().clone();
    drop(first);
    ActiveScenario::step_started(&identity, "When another step".to_string(), 32);
    let running = published(&identity);
    assert_eq!(
        running
            .step
            .map(|step| step.line)
            .verified("the retry still runs its steps"),
        32
    );
    drop(retry);
    ActiveScenario::step_started(&identity, "Then a late step".to_string(), 33);
    for active in ActiveScenario::active() {
        assert_ne!(active.identity, identity, "{active}");
    }
}
