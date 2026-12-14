//! Regressions for the run slots a run of each suite takes from the CPUs it was granted.
//!
//! Layer: test harness.
//! - **Owns.** The slots each suite takes on the CI runners and on larger and busier machines, and
//!   the `--suite` option.
//! - **Depends on.** The suites' declared scenarios per CPU and the runner thread's limit.
//! - **Must not know.** How the sizing owner measures the machine.

use std::num::NonZeroUsize;

use clap::Parser as _;

use crate::scenario_parallelism::{RUNNER_THREAD_SLOTS, ScenarioSuite, ScenarioSuiteArgs};

#[derive(clap::Parser)]
struct SuiteCli {
    #[command(flatten)]
    suite: ScenarioSuiteArgs,
}

fn slots(suite: ScenarioSuite, granted_cpus: usize) -> usize {
    let granted_cpus = NonZeroUsize::new(granted_cpus).expect("a test grants at least one CPU");
    suite.run_slots(granted_cpus).get()
}

#[test]
fn an_idle_ci_runner_keeps_the_slots_each_suite_had_before_the_owner_sized_it() {
    // The 8-CPU scenario shard runner and the 16-CPU client-conformance runner.
    assert_eq!(slots(ScenarioSuite::Scenarios, 8), 24);
    assert_eq!(slots(ScenarioSuite::ClientConformance, 16), 32);
}

#[test]
fn a_busy_machine_gets_fewer_slots_and_never_none() {
    assert_eq!(slots(ScenarioSuite::Scenarios, 5), 15);
    assert_eq!(slots(ScenarioSuite::Scenarios, 1), 3);
    assert_eq!(slots(ScenarioSuite::ClientConformance, 1), 2);
}

#[test]
fn more_cpus_never_raise_the_slots_past_what_the_runner_thread_drives() {
    for suite in [ScenarioSuite::Scenarios, ScenarioSuite::ClientConformance] {
        for granted_cpus in [24, 32, 128, usize::MAX] {
            assert_eq!(
                slots(suite, granted_cpus),
                RUNNER_THREAD_SLOTS.get(),
                "{suite} on {granted_cpus} CPUs"
            );
        }
    }
    assert_eq!(
        slots(ScenarioSuite::Scenarios, 16),
        RUNNER_THREAD_SLOTS.get()
    );
}

#[test]
fn a_run_is_the_scenario_suite_unless_it_names_client_conformance() {
    let suite = |arguments: &[&str]| {
        SuiteCli::try_parse_from(std::iter::once("scenarios").chain(arguments.iter().copied()))
            .map(|cli| cli.suite.suite())
    };

    assert_eq!(suite(&[]).ok(), Some(ScenarioSuite::Scenarios));
    assert_eq!(
        suite(&["--suite", "client-conformance"]).ok(),
        Some(ScenarioSuite::ClientConformance)
    );
    assert_eq!(
        suite(&["--suite", "scenarios"]).ok(),
        Some(ScenarioSuite::Scenarios)
    );
    assert!(suite(&["--suite", "chaos"]).is_err());
}

#[test]
fn each_suite_names_itself_to_the_sizing_owner_as_its_option_names_it() {
    for suite in [ScenarioSuite::Scenarios, ScenarioSuite::ClientConformance] {
        let parsed = SuiteCli::try_parse_from(["scenarios", "--suite", suite.step()])
            .map(|cli| cli.suite.suite())
            .ok();
        assert_eq!(parsed, Some(suite));
        assert_eq!(suite.to_string(), suite.step());
    }
}
