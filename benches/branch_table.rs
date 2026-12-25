//! Same-host timing and allocation samples of one parametrizer partition's branch table.
//!
//! Layer: test harness.
//! - **Owns.** The mixes of present and new keys, the samples and their report.
//! - **Depends on.** The opaque partition fixture, jemalloc's counters and monotonic time.
//! - **Must not know.** How the table orders or finds its keys.

use std::{fs, ops::Range, path::PathBuf};

use arch_into::ArchInto as _;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_approx_into::ApproxInto as _;
use nervix_primitives::time::Instant;
use nervix_server::runtime::branch_table_benchmark::{
    BRANCH_TABLE_KEYS, BranchTableBenchmark, BranchTableKeys,
};
use serde::Serialize;
use tikv_jemalloc_ctl::thread;

/// How much one run measures. A smoke run executes every operation once.
#[derive(Clone, Copy)]
struct Effort {
    branches: &'static [u64],
    rounds: usize,
    records: u64,
}

const MEASURED: Effort = Effort {
    branches: &[100, 10_000, 100_000],
    rounds: 9,
    records: 5_000,
};

const SMOKE: Effort = Effort {
    branches: &[100],
    rounds: 1,
    records: 100,
};

/// The nanoseconds one operation took in each round.
#[derive(Serialize)]
struct Samples {
    keys: String,
    branches: u64,
    /// Making a record's key, which every resolution below includes.
    make_key: Vec<f64>,
    /// Making a record's key and finding its branch, when 99 of 100 records name a present one.
    resolve_mostly_present: Vec<f64>,
    /// The same, when 9 of 10 records name a new key.
    resolve_mostly_new: Vec<f64>,
    /// Placing a new key below the partition's limit and showing the decision on the owner's node.
    create: Vec<f64>,
    /// Applying that decision on another node that follows the partition.
    follow_create: Vec<f64>,
    /// Expiring one idle branch of a batch and showing the decision on the owner's node.
    expire: Vec<f64>,
    /// Applying one branch's share of that decision on another node.
    follow_expire: Vec<f64>,
    /// Placing a new key at the partition's limit, which retires the least recently active branch.
    retire_and_create: Vec<f64>,
    /// What the owner keeps for each branch, in bytes.
    owned_bytes: f64,
    /// What each node that follows the partition keeps for each branch, in bytes.
    followed_bytes: f64,
}

/// A fixed sequence of numbers, the same on every run.
struct Draws(u64);

impl Draws {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn within(&mut self, range: Range<u64>) -> u64 {
        range.start + self.next() % (range.end - range.start)
    }
}

fn per_operation(operations: u64, operation: impl FnOnce()) -> f64 {
    let started = Instant::now();
    operation();
    let elapsed: f64 = started.elapsed().as_nanos().approx_into();
    let operations: f64 = operations.approx_into();
    elapsed / operations
}

fn per_branch(bytes: i64, branches: u64) -> f64 {
    let bytes: f64 = bytes.approx_into();
    let branches: f64 = branches.approx_into();
    bytes / branches
}

/// The bytes this thread has allocated and not freed.
fn retained() -> i64 {
    let allocated = thread::allocatedp::read().assured("the server benchmark uses jemalloc");
    let freed = thread::deallocatedp::read().assured("the server benchmark uses jemalloc");
    // SAFETY: The benchmark's main thread acquires and reads both counters before thread cleanup.
    let (allocated, freed) = unsafe { (allocated.get(), freed.get()) };
    allocated.cast_signed() - freed.cast_signed()
}

fn measure(keys: BranchTableKeys, branches: u64, effort: Effort) -> Samples {
    let footprint = BranchTableBenchmark::retained(keys, branches, retained);
    let mut samples = Samples {
        keys: format!("{keys:?}"),
        branches,
        make_key: Vec::new(),
        resolve_mostly_present: Vec::new(),
        resolve_mostly_new: Vec::new(),
        create: Vec::new(),
        follow_create: Vec::new(),
        expire: Vec::new(),
        follow_expire: Vec::new(),
        retire_and_create: Vec::new(),
        owned_bytes: per_branch(footprint.owned, branches),
        followed_bytes: per_branch(footprint.followed, branches),
    };
    let mut benchmark = BranchTableBenchmark::new(keys, branches);
    let mut draws = Draws(0x1234_5678_9abc_def1);
    let present = 0..branches;
    let absent = branches..branches * 2;
    let records = effort.records;
    for _ in 0..effort.rounds {
        let mut mostly_present = Vec::new();
        let mut mostly_new = Vec::new();
        for record in 0..records {
            let (usual, other) = if record % 100 == 0 {
                (absent.clone(), present.clone())
            } else if record % 10 == 0 {
                (present.clone(), present.clone())
            } else {
                (present.clone(), absent.clone())
            };
            mostly_present.push(draws.within(usual));
            mostly_new.push(draws.within(other));
        }
        let input = benchmark.record_keys(mostly_present.iter().copied());
        samples.make_key.push(per_operation(records, || {
            assert!(benchmark.make_keys(input) > 0);
        }));
        let input = benchmark.record_keys(mostly_present);
        samples
            .resolve_mostly_present
            .push(per_operation(records, || {
                let found: u64 = benchmark.resolve(input).arch_into();
                assert_eq!(found, records - records.div_ceil(100));
            }));
        let input = benchmark.record_keys(mostly_new);
        samples.resolve_mostly_new.push(per_operation(records, || {
            let found: u64 = benchmark.resolve(input).arch_into();
            assert_eq!(found, records.div_ceil(10));
        }));
    }
    // Creations and removals shift which keys are present, so they follow every resolution.
    let batch = (branches / 10).clamp(1, 1_000);
    let mut next = branches;
    let mut fresh = |count: u64| {
        let numbers = next..next + count;
        next += count;
        numbers
    };
    let held = i64::try_from(branches).assured("a measured partition's branches fit i64");
    for _ in 0..effort.rounds {
        let input = benchmark.new_keys(fresh(batch));
        let mut decisions = None;
        samples.create.push(per_operation(batch, || {
            decisions = Some(benchmark.place(input));
        }));
        let created = decisions.take().verified("the round placed its keys");
        samples
            .follow_create
            .push(per_operation(batch, || benchmark.follow(created)));
        samples.expire.push(per_operation(batch, || {
            decisions = Some(benchmark.expire_all_but(held));
        }));
        let expired = decisions.take().verified("the round expired its branches");
        samples
            .follow_expire
            .push(per_operation(batch, || benchmark.follow(expired)));
        assert_eq!(benchmark.branches(), branches);
    }
    benchmark.close_to_new_branches();
    // Retiring the least recently active branch moves every other one up in the registry's activity
    // order, so one placement costs as much as its partition is large.
    let retired = (100_000 / branches).clamp(3, 100);
    for _ in 0..effort.rounds {
        let input = benchmark.new_keys(fresh(retired));
        let mut decisions = None;
        samples.retire_and_create.push(per_operation(retired, || {
            decisions = Some(benchmark.place(input));
        }));
        benchmark.follow(decisions.verified("the round placed its keys"));
        assert_eq!(benchmark.branches(), branches);
    }
    samples
}

fn main() {
    let mut effort = MEASURED;
    let mut output = PathBuf::from("target/branch-table.json");
    for argument in std::env::args().skip(1) {
        match argument.as_str() {
            "--smoke" => effort = SMOKE,
            // Cargo passes this to every benchmark it runs.
            "--bench" => {}
            path => output = PathBuf::from(path),
        }
    }
    println!("nanoseconds per operation, fastest and middle round; bytes per branch");
    println!(
        "{:<13}{:>8}{:>12}{:>16}{:>12}{:>12}{:>15}{:>15}{:>15}{:>16}{:>8}{:>10}",
        "keys",
        "branches",
        "make key",
        "mostly present",
        "mostly new",
        "create",
        "follow create",
        "expire",
        "follow expire",
        "retire+create",
        "owner",
        "follower"
    );
    let mut report = Vec::new();
    for keys in BRANCH_TABLE_KEYS {
        for &branches in effort.branches {
            let samples = measure(keys, branches, effort);
            let shown = |rounds: &[f64]| {
                let mut ordered = rounds.to_vec();
                ordered.sort_by(f64::total_cmp);
                format!("{:.0}/{:.0}", ordered[0], ordered[ordered.len() / 2])
            };
            println!(
                "{:<13}{:>8}{:>12}{:>16}{:>12}{:>12}{:>15}{:>15}{:>15}{:>16}{:>8.0}{:>10.0}",
                samples.keys,
                samples.branches,
                shown(&samples.make_key),
                shown(&samples.resolve_mostly_present),
                shown(&samples.resolve_mostly_new),
                shown(&samples.create),
                shown(&samples.follow_create),
                shown(&samples.expire),
                shown(&samples.follow_expire),
                shown(&samples.retire_and_create),
                samples.owned_bytes,
                samples.followed_bytes,
            );
            report.push(samples);
        }
    }
    if let Some(parent) = output.parent() {
        fs::create_dir_all(parent).assured("the report directory is writable");
    }
    fs::write(
        &output,
        serde_json::to_vec_pretty(&report).assured("the samples serialize"),
    )
    .assured("the report is writable");
    println!("every round: {}", output.display());
}
