//! How many scenarios a run of the suite starts at once.
//!
//! Outside the layer order: a harness. It may name any layer, and no product code may name it.
//!
//! - **Owns.** The `--suite` option, the scenarios per CPU each suite declares with its evidence,
//!   the most scenarios the one runner thread drives, and the run slots a run takes from the CPUs
//!   the sizing owner granted it.
//! - **Depends on.** The CPUs the sizing owner granted the run.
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
//! Each value below is a property of its suite, declared once with its evidence. Changing one
//! changes how much every run starts, which AGENTS.md reserves for the human directing the work.

use std::{fmt, num::NonZeroUsize};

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
