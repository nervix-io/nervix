//! How many scenarios a run of the suite starts at once.
//!
//! Outside the layer order: a harness. It may name any layer, and no product code may name it.
//!
//! - **Owns.** The `--suite` option, the scenarios per CPU and the memory per scenario each suite
//!   declares with its evidence, the most scenarios the one runner thread drives, the run slots a
//!   run takes from the CPUs the sizing owner granted it, and the slots a measured run adds while
//!   its scenarios wait.
//! - **Depends on.** The CPUs the sizing owner granted the run and those it lets a running run
//!   add, and whether the run's scenarios wait for a run slot.
//! - **Must not know.** What a scenario does, how a run admits a scenario to a slot, or which CI
//!   job runs the suite.
//!
//! # Run slots
//!
//! Right before a run starts, it asks the sizing owner, `scripts/build_parallelism.py`, how many
//! CPUs it may use: the idle ones in the default `measured` mode, every usable one in `full`, and a
//! quarter of them in `cautious`. The run then takes its suite's declared scenarios for every
//! granted CPU, and never more than the one runner thread drives well, because that thread polls
//! the steps of every scenario. `--concurrency` sets the slots explicitly instead, and is the only
//! override.
//!
//! A run tells the owner the memory its scenarios take for each CPU, and in `measured` mode the
//! owner grants no more CPUs than that memory fits in above its floor and the memory shares other
//! steps hold. A measured run that started beside other work grows as the machine frees up: while
//! its scenarios wait for a run slot, it asks the owner again every [`RUN_SLOT_GROWTH_PERIOD`], and
//! adds its suite's scenarios for one more CPU when the owner finds one idle, the checks that admit
//! another measured step pass and that CPU's memory fits. One CPU at a time lets the load the new
//! scenarios bring show in the next reading. A run never takes more than its suite would take with
//! every usable CPU, and never gives slots back. A `full` or `cautious` grant does not follow the
//! load, and an explicit `--concurrency` keeps its count.
//!
//! Each value below is a property of its suite, declared once with its evidence. Changing one
//! changes how much every run starts, which AGENTS.md reserves for the human directing the work.

use std::{
    fmt,
    future::Future,
    num::{NonZeroU64, NonZeroUsize},
    time::Duration,
};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_test_environment::SizingError;

use super::scenario_schedule::ScenarioRunSlots;

/// How long a measured run's scenarios wait for a run slot before the run asks the sizing owner
/// again whether the machine has room for more, so a run adds at most one CPU's scenarios a minute:
/// the period the human directing [Build Parallelism 05](https://app.clickup.com/t/86bd9jm8v)
/// chose in its Decision 9. Beside a running `just validate`, a period of 10 s added one CPU at
/// almost every answer, taking a run from 12 to 33 slots in 92 s, before the scenarios those answers
/// added had loaded the CPUs, and deadline failures followed. Each question starts the owner in a
/// new process, which reads the CPUs idle over a second.
pub(crate) const RUN_SLOT_GROWTH_PERIOD: Duration = Duration::from_secs(60);

/// The most scenarios one run starts at once, whatever its CPUs: the runner thread polls every
/// scenario's steps, so more CPUs do not raise what it drives. 48 slots, three per CPU of the
/// 16-CPU runner, used at most 28 GiB of 62 and kept the thread responsive. 64, four per CPU in
/// Check 40358096404, kept the thread on its CPU for 86% of the run and made every scenario about
/// 1.45 times slower: the suite needed 279,439 slot-seconds instead of at most 215,000.
pub(crate) const RUNNER_THREAD_SLOTS: NonZeroUsize = match NonZeroUsize::new(48) {
    Some(slots) => slots,
    None => panic!("a run starts at least one scenario"),
};

/// A suite this binary runs, with the scenarios per granted CPU its scenarios keep busy.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, clap::ValueEnum)]
pub(crate) enum ScenarioSuite {
    /// The scenarios of `tests/features` that the default tags select.
    #[default]
    Scenarios,
    /// The client probes and host suites `just test-client-conformance-run` selects.
    ClientConformance,
}

impl ScenarioSuite {
    /// The scenarios the suite runs at once for every CPU the sizing owner grants the run.
    pub(crate) const fn slots_per_cpu(self) -> NonZeroUsize {
        let slots = match self {
            // A scenario mostly waits on its nodes and dependencies. Three per CPU, 24 slots on the
            // 8-CPU scenario shard runner, keep the CPUs busy without delaying the runner thread
            // (docs/src/integration-test-lifecycle.md, "Run slots"); four were slower.
            Self::Scenarios => NonZeroUsize::new(3),
            // A conformance scenario also starts a client probe or host suite, a Python, Java,
            // Ruby, C or C++ process, beside its nodes. Two per CPU, 32 slots on the 16-CPU
            // client-conformance runner, ran each of Check runs 48627622452, 48714497491,
            // 48842616084 and 49048902341 in 74 to 148 seconds with no retry, the runner thread on
            // a CPU for at most 22% of the run, and the runner's CPUs 49 to 55% busy on average
            // with peaks of 89 to 97% while those processes started.
            Self::ClientConformance => NonZeroUsize::new(2),
        };
        match slots {
            Some(slots) => slots,
            None => panic!("a suite runs at least one scenario per CPU"),
        }
    }

    /// The memory one of the suite's scenarios takes while it runs. A measured run's grant has to
    /// fit it: the sizing owner grants no more CPUs than their scenarios' memory fits in above its
    /// floor and the memory shares other steps hold (Decision 6 of Build Parallelism 05).
    pub(crate) const fn memory_per_slot_bytes(self) -> NonZeroU64 {
        let bytes = match self {
            // 1 GiB. In nine CI shards at 24 slots on the 8-CPU, 32 GB runner (Check runs
            // 48842616084, 49048902341 and 49215199881), memory in use while the shard was busy had
            // a 95th percentile of 10.8 to 25.2 GiB, at most 1.05 GiB per slot. The 24 GiB of
            // those runners' 8 CPUs and the owner's 1 GiB floor fit in the 30 GiB they read at the
            // start, so they keep their 24 slots.
            Self::Scenarios => NonZeroU64::new(1 << 30),
            // 256 MiB. The four measured CI runs of the suite peaked at 4.3 GiB with 32 slots, 138
            // MiB per slot, on a 16-CPU runner that read 60 GiB available at the start.
            Self::ClientConformance => NonZeroU64::new(256 << 20),
        };
        match bytes {
            Some(bytes) => bytes,
            None => panic!("a scenario takes some memory"),
        }
    }

    /// The memory the suite's scenarios take for each CPU the sizing owner grants the run.
    pub(crate) fn memory_per_cpu_bytes(self) -> NonZeroU64 {
        let slots = NonZeroU64::try_from(self.slots_per_cpu())
            .assured("a suite runs a few scenarios per CPU, far fewer than 2^64");
        self.memory_per_slot_bytes()
            .checked_mul(slots)
            .assured("a few scenarios of at most a GiB each take far less than 2^64 bytes")
    }

    /// How many scenarios a run of the suite starts at once, given the CPUs it was granted.
    pub(crate) fn run_slots(self, granted_cpus: NonZeroUsize) -> NonZeroUsize {
        granted_cpus
            .saturating_mul(self.slots_per_cpu())
            .min(RUNNER_THREAD_SLOTS)
    }

    /// The suite's name, as `--suite` takes it, which a run also gives the sizing owner to report
    /// with its decision.
    pub(crate) const fn step(self) -> &'static str {
        match self {
            Self::Scenarios => "scenarios",
            Self::ClientConformance => "client-conformance",
        }
    }
}

impl fmt::Display for ScenarioSuite {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.step())
    }
}

/// The run slots a measured run holds and may still add while its scenarios wait for one: its
/// suite's scenarios for every further CPU the sizing owner finds idle beside it, up to what the
/// suite takes with every usable CPU.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RunSlotGrowth {
    suite: ScenarioSuite,
    slots: NonZeroUsize,
    most: NonZeroUsize,
}

impl RunSlotGrowth {
    /// Growth for a run of `suite` that started with `slots`, or none when it already holds what
    /// the suite takes with all `usable_cpus`.
    pub(crate) fn after_start(
        suite: ScenarioSuite,
        slots: NonZeroUsize,
        usable_cpus: NonZeroUsize,
    ) -> Option<Self> {
        let most = suite.run_slots(usable_cpus);
        if slots >= most {
            return None;
        }
        Some(Self { suite, slots, most })
    }

    /// The run's slots once it adds `added_cpus` more CPUs, or none when they add no slot. The
    /// sums saturate because the suite's most caps them anyway.
    pub(crate) fn add_cpus(&mut self, added_cpus: usize) -> Option<NonZeroUsize> {
        let added_cpus = NonZeroUsize::new(added_cpus)?;
        let wanted = self.suite.slots_per_cpu().saturating_mul(added_cpus);
        let slots = self.slots.saturating_add(wanted.get()).min(self.most);
        if slots == self.slots {
            return None;
        }
        self.slots = slots;
        Some(slots)
    }

    /// The run slots the run holds now.
    pub(crate) const fn slots(self) -> NonZeroUsize {
        self.slots
    }

    /// The most run slots the run may hold: what its suite takes with every usable CPU.
    pub(crate) const fn most(self) -> NonZeroUsize {
        self.most
    }

    /// Whether the run holds what its suite takes with every usable CPU.
    pub(crate) fn complete(self) -> bool {
        self.slots >= self.most
    }
}

/// One growth of a run's slots.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RunSlotsGrown {
    /// The CPUs the sizing owner found idle beside the run.
    pub(crate) added_cpus: usize,
    /// The slots the run holds after the growth.
    pub(crate) run_slots: NonZeroUsize,
}

/// Grows `pool` while its scenarios wait for a run slot. Each time they have waited for
/// [`RUN_SLOT_GROWTH_PERIOD`], it asks `ask` how many more CPUs the machine has room for and adds
/// their slots, reporting each growth to `grown`. It ends once the run holds what its suite takes
/// with every usable CPU, or with the owner's error; the run that owns the pool ends it otherwise.
pub(crate) async fn grow_while_scenarios_wait<Ask, Asked>(
    mut growth: RunSlotGrowth,
    pool: &ScenarioRunSlots,
    mut ask: Ask,
    mut grown: impl FnMut(RunSlotsGrown),
) -> error_stack::Result<(), SizingError>
where
    Ask: FnMut() -> Asked,
    Asked: Future<Output = error_stack::Result<usize, SizingError>>,
{
    let mut waiting = pool.run_slot_waiters();
    while !growth.complete() {
        nervix_primitives::task::consume_budget().await;
        let waits = waiting.wait_for(|waits| *waits).await;
        drop(waits.assured("the pool this growth borrows owns the sender"));
        // Waiting is what triggers the question: the owner is asked only once scenarios have
        // waited a whole period, and not at all when a slot freed up meanwhile.
        nervix_primitives::time::sleep(RUN_SLOT_GROWTH_PERIOD).await;
        if !*waiting.borrow_and_update() {
            continue;
        }
        let added_cpus = ask().await?;
        let Some(run_slots) = growth.add_cpus(added_cpus) else {
            continue;
        };
        pool.grow_to(run_slots);
        grown(RunSlotsGrown {
            added_cpus,
            run_slots,
        });
    }
    Ok(())
}

/// Which suite a run belongs to, so it takes that suite's scenarios per CPU.
#[derive(Clone, Copy, Debug, clap::Args)]
pub(crate) struct ScenarioSuiteArgs {
    /// The suite whose declared scenarios per CPU size this run.
    #[arg(long = "suite", value_enum, default_value_t, value_name = "SUITE")]
    suite: ScenarioSuite,
}

impl ScenarioSuiteArgs {
    /// The suite this run belongs to.
    pub(crate) const fn suite(self) -> ScenarioSuite {
        self.suite
    }
}
