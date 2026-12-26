//! Regressions for the run slots a run of each suite takes from the CPUs it was granted, and for
//! the slots a measured run adds while its scenarios wait.
//!
//! Layer: test harness.
//! - **Owns.** The slots each suite takes on the CI runners and on larger and busier machines, the
//!   `--suite` option, and when and by how much a waiting run grows.
//! - **Depends on.** The suites' declared scenarios per CPU, the runner thread's limit and the
//!   run-slot pool.
//! - **Must not know.** How the sizing owner measures the machine.

use std::{cell::RefCell, collections::VecDeque, num::NonZeroUsize, path::PathBuf, time::Duration};

use clap::Parser as _;
use error_stack::Report;
use nervix_test_environment::{SizingError, SizingQuestion};

use crate::{
    scenario_parallelism::{
        RUN_SLOT_GROWTH_PERIOD, RUNNER_THREAD_SLOTS, RunSlotGrowth, RunSlotsGrown, ScenarioSuite,
        ScenarioSuiteArgs, grow_while_scenarios_wait,
    },
    scenario_schedule::{
        FeatureLimit, ScenarioAdmission, ScenarioLength, ScenarioRun, ScenarioRunSlots,
        ScenarioWeight,
    },
};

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

fn count(value: usize) -> NonZeroUsize {
    NonZeroUsize::new(value).expect("a test count is non-zero")
}

#[test]
fn each_suite_declares_the_memory_its_scenarios_take_for_each_granted_cpu() {
    // Decision 6 of Build Parallelism 05: the owner grants a measured run no more CPUs than this
    // memory fits in.
    const MIB: u64 = 1 << 20;
    for (suite, per_slot, per_cpu) in [
        (ScenarioSuite::Scenarios, 1024 * MIB, 3 * 1024 * MIB),
        (ScenarioSuite::ClientConformance, 256 * MIB, 512 * MIB),
    ] {
        assert_eq!(suite.memory_per_slot_bytes().get(), per_slot, "{suite}");
        assert_eq!(suite.memory_per_cpu_bytes().get(), per_cpu, "{suite}");
    }
}

#[test]
fn a_run_grows_by_its_suite_slots_for_each_added_cpu_up_to_every_usable_cpu() {
    // A scenario run that was granted five of 24 usable CPUs.
    let mut scenarios = RunSlotGrowth::after_start(ScenarioSuite::Scenarios, count(15), count(24))
        .expect("15 slots are fewer than the 48 the suite takes with 24 CPUs");
    assert_eq!(scenarios.slots(), count(15));
    assert_eq!(scenarios.most(), RUNNER_THREAD_SLOTS);

    assert_eq!(scenarios.add_cpus(0), None, "no idle CPU adds no slot");
    assert_eq!(scenarios.add_cpus(2), Some(count(21)));
    assert_eq!(scenarios.slots(), count(21));
    assert!(!scenarios.complete());
    assert_eq!(
        scenarios.add_cpus(100),
        Some(RUNNER_THREAD_SLOTS),
        "a run never grows past what the suite takes with every usable CPU"
    );
    assert!(scenarios.complete());
    assert_eq!(scenarios.add_cpus(1), None);

    // A client-conformance run that was granted two of 16 usable CPUs.
    let mut conformance =
        RunSlotGrowth::after_start(ScenarioSuite::ClientConformance, count(4), count(16))
            .expect("four slots are fewer than the 32 the suite takes with 16 CPUs");
    assert_eq!(conformance.most(), count(32));
    assert_eq!(conformance.add_cpus(3), Some(count(10)));
    assert_eq!(conformance.add_cpus(usize::MAX), Some(count(32)));
}

#[test]
fn a_run_that_holds_the_slots_of_every_usable_cpu_does_not_grow() {
    assert_eq!(
        RunSlotGrowth::after_start(ScenarioSuite::Scenarios, count(24), count(8)),
        None
    );
    assert_eq!(
        RunSlotGrowth::after_start(ScenarioSuite::Scenarios, RUNNER_THREAD_SLOTS, count(64)),
        None
    );
    assert!(RunSlotGrowth::after_start(ScenarioSuite::Scenarios, count(23), count(8)).is_some());
}

/// A sizing owner that gives the scripted answers in order and counts the questions it was asked.
struct ScriptedOwner {
    answers: RefCell<VecDeque<error_stack::Result<usize, SizingError>>>,
    asked: RefCell<usize>,
}

impl ScriptedOwner {
    fn answering(
        answers: impl IntoIterator<Item = error_stack::Result<usize, SizingError>>,
    ) -> Self {
        Self {
            answers: RefCell::new(answers.into_iter().collect()),
            asked: RefCell::new(0),
        }
    }

    fn ask(&self) -> std::future::Ready<error_stack::Result<usize, SizingError>> {
        *self.asked.borrow_mut() += 1;
        let answer = self
            .answers
            .borrow_mut()
            .pop_front()
            .expect("the test scripts an answer for every question the run asks");
        std::future::ready(answer)
    }

    fn asked(&self) -> usize {
        *self.asked.borrow()
    }
}

async fn admit(pool: &ScenarioRunSlots, name: &str) -> ScenarioAdmission {
    pool.admit_with(
        FeatureLimit::Unlimited,
        ScenarioLength::Ordinary,
        ScenarioWeight::ONE,
        name,
        ScenarioRun::FIRST,
        |_| {},
    )
    .await
}

#[test]
fn a_waiting_run_asks_for_another_cpu_at_most_once_a_minute() {
    // Decision 9 of Build Parallelism 05: at 10 s a run grew from 12 to 33 slots in 92 s beside
    // `just validate`, before the load of what it had added showed.
    assert_eq!(RUN_SLOT_GROWTH_PERIOD, Duration::from_secs(60));
}

#[nervix_primitives::test(start_paused = true)]
async fn a_run_asks_the_owner_only_after_its_scenarios_waited_a_whole_period_and_grows() {
    let pool = ScenarioRunSlots::new(3);
    let mut running = Vec::new();
    for _ in 0..3 {
        nervix_primitives::task::consume_budget().await;
        running.push(admit(&pool, "running scenario").await);
    }
    let owner = ScriptedOwner::answering([Ok(2)]);
    let grown = RefCell::new(Vec::new());
    let growth = RunSlotGrowth::after_start(ScenarioSuite::Scenarios, count(3), count(8))
        .expect("three slots are fewer than the 24 of eight CPUs");
    let mut growing = std::pin::pin!(grow_while_scenarios_wait(
        growth,
        &pool,
        || owner.ask(),
        |growth| grown.borrow_mut().push(growth),
    ));

    assert!(futures_util::poll!(growing.as_mut()).is_pending());
    for _ in 0..3 {
        nervix_primitives::time::advance(RUN_SLOT_GROWTH_PERIOD).await;
        assert!(futures_util::poll!(growing.as_mut()).is_pending());
    }
    assert_eq!(
        owner.asked(),
        0,
        "a full pool with no waiting scenario asks nothing"
    );

    let mut waiting = std::pin::pin!(admit(&pool, "waiting scenario"));
    assert!(futures_util::poll!(waiting.as_mut()).is_pending());
    assert!(futures_util::poll!(growing.as_mut()).is_pending());
    nervix_primitives::time::advance(RUN_SLOT_GROWTH_PERIOD - Duration::from_secs(1)).await;
    assert!(futures_util::poll!(growing.as_mut()).is_pending());
    assert_eq!(
        owner.asked(),
        0,
        "the scenario has not waited a whole period yet"
    );

    nervix_primitives::time::advance(Duration::from_secs(1)).await;
    assert!(futures_util::poll!(growing.as_mut()).is_pending());
    assert_eq!(owner.asked(), 1);
    assert_eq!(
        *grown.borrow(),
        [RunSlotsGrown {
            added_cpus: 2,
            run_slots: count(9),
        }],
        "two idle CPUs add three slots each"
    );
    assert!(
        futures_util::poll!(waiting.as_mut()).is_ready(),
        "the grown pool admits the waiting scenario"
    );
}

#[nervix_primitives::test(start_paused = true)]
async fn a_slot_that_frees_up_within_the_period_spares_the_question() {
    let pool = ScenarioRunSlots::new(1);
    let held = admit(&pool, "running scenario").await;
    let owner = ScriptedOwner::answering([]);
    let growth = RunSlotGrowth::after_start(ScenarioSuite::Scenarios, count(1), count(8))
        .expect("one slot is fewer than the 24 of eight CPUs");
    let mut growing = std::pin::pin!(grow_while_scenarios_wait(
        growth,
        &pool,
        || owner.ask(),
        |growth| panic!("the run grew without waiting: {growth:?}"),
    ));
    let mut waiting = std::pin::pin!(admit(&pool, "waiting scenario"));
    assert!(futures_util::poll!(waiting.as_mut()).is_pending());
    assert!(futures_util::poll!(growing.as_mut()).is_pending());

    drop(held);
    assert!(futures_util::poll!(waiting.as_mut()).is_ready());
    nervix_primitives::time::advance(RUN_SLOT_GROWTH_PERIOD).await;

    assert!(futures_util::poll!(growing.as_mut()).is_pending());
    assert_eq!(owner.asked(), 0);
}

#[nervix_primitives::test(start_paused = true)]
async fn a_run_the_owner_finds_no_room_for_asks_again_after_another_period() {
    let pool = ScenarioRunSlots::new(1);
    let _held = admit(&pool, "running scenario").await;
    let owner = ScriptedOwner::answering([Ok(0), Ok(1)]);
    let grown = RefCell::new(Vec::new());
    let growth = RunSlotGrowth::after_start(ScenarioSuite::Scenarios, count(1), count(8))
        .expect("one slot is fewer than the 24 of eight CPUs");
    let mut growing = std::pin::pin!(grow_while_scenarios_wait(
        growth,
        &pool,
        || owner.ask(),
        |growth| grown.borrow_mut().push(growth),
    ));
    let mut waiting = std::pin::pin!(admit(&pool, "waiting scenario"));
    assert!(futures_util::poll!(waiting.as_mut()).is_pending());
    assert!(futures_util::poll!(growing.as_mut()).is_pending());

    nervix_primitives::time::advance(RUN_SLOT_GROWTH_PERIOD).await;
    assert!(futures_util::poll!(growing.as_mut()).is_pending());
    assert_eq!(owner.asked(), 1);
    assert!(grown.borrow().is_empty(), "no idle CPU adds no slot");
    nervix_primitives::time::advance(RUN_SLOT_GROWTH_PERIOD - Duration::from_secs(1)).await;
    assert!(futures_util::poll!(growing.as_mut()).is_pending());
    assert_eq!(
        owner.asked(),
        1,
        "the next question waits for another whole period"
    );

    nervix_primitives::time::advance(Duration::from_secs(1)).await;
    assert!(futures_util::poll!(growing.as_mut()).is_pending());
    assert_eq!(owner.asked(), 2);
    assert_eq!(
        *grown.borrow(),
        [RunSlotsGrown {
            added_cpus: 1,
            run_slots: count(4),
        }]
    );
    assert!(futures_util::poll!(waiting.as_mut()).is_ready());
}

#[nervix_primitives::test(start_paused = true)]
async fn a_run_stops_growing_once_it_holds_the_slots_of_every_usable_cpu() {
    let pool = ScenarioRunSlots::new(3);
    let mut running = Vec::new();
    for _ in 0..3 {
        nervix_primitives::task::consume_budget().await;
        running.push(admit(&pool, "running scenario").await);
    }
    let owner = ScriptedOwner::answering([Ok(5)]);
    let growth = RunSlotGrowth::after_start(ScenarioSuite::Scenarios, count(3), count(2))
        .expect("three slots are fewer than the six of two CPUs");
    let mut growing = std::pin::pin!(grow_while_scenarios_wait(
        growth,
        &pool,
        || owner.ask(),
        |growth| {
            assert_eq!(growth.run_slots, count(6), "two usable CPUs hold six slots");
            assert_eq!(growth.added_cpus, 5);
        },
    ));
    let mut waiting = Vec::new();
    for _ in 0..4 {
        let mut scenario = Box::pin(admit(&pool, "waiting scenario"));
        assert!(futures_util::poll!(scenario.as_mut()).is_pending());
        waiting.push(scenario);
    }
    assert!(futures_util::poll!(growing.as_mut()).is_pending());

    nervix_primitives::time::advance(RUN_SLOT_GROWTH_PERIOD).await;
    let std::task::Poll::Ready(ended) = futures_util::poll!(growing.as_mut()) else {
        panic!("a run that holds the slots of every usable CPU stops growing");
    };
    ended.expect("the owner answered");
    assert_eq!(owner.asked(), 1);
    assert!(
        futures_util::poll!(waiting[3].as_mut()).is_pending(),
        "the fourth waiting scenario waits for a slot of the six"
    );
}

#[nervix_primitives::test(start_paused = true)]
async fn an_owner_that_fails_ends_growth_with_its_report() {
    let pool = ScenarioRunSlots::new(1);
    let _held = admit(&pool, "running scenario").await;
    let owner = ScriptedOwner::answering([Err(Report::new(SizingError::Answer {
        owner: PathBuf::from("scripts/build_parallelism.py"),
        question: SizingQuestion::Growth,
        answer: "all of them".to_owned(),
    }))]);
    let growth = RunSlotGrowth::after_start(ScenarioSuite::Scenarios, count(1), count(8))
        .expect("one slot is fewer than the 24 of eight CPUs");
    let mut growing = std::pin::pin!(grow_while_scenarios_wait(
        growth,
        &pool,
        || owner.ask(),
        |growth| panic!("a failed question grows nothing: {growth:?}"),
    ));
    let mut waiting = std::pin::pin!(admit(&pool, "waiting scenario"));
    assert!(futures_util::poll!(waiting.as_mut()).is_pending());
    assert!(futures_util::poll!(growing.as_mut()).is_pending());

    nervix_primitives::time::advance(RUN_SLOT_GROWTH_PERIOD).await;
    let std::task::Poll::Ready(ended) = futures_util::poll!(growing.as_mut()) else {
        panic!("a failed question ends growth");
    };
    let failure = ended.expect_err("the owner's failure is the run's to report");
    assert!(matches!(
        failure.current_context(),
        SizingError::Answer { answer, .. } if answer == "all of them"
    ));
    assert!(futures_util::poll!(waiting.as_mut()).is_pending());
}
