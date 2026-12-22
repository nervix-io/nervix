# Build And Test Parallelism

Building and checking Nervix runs many things at once: lint groups, compiler processes, test
threads, scenarios. How many is decided in one place for every local and CI run: the sizing owner,
`scripts/build_parallelism.py`. Right before a step, a Cargo invocation or a test run starts, the
owner measures the CPUs and memory the run may use and decides how much to start now. A long
`just validate` measures again before every step, so a machine that becomes busy or quiet halfway
through is seen.

For example, on an idle 16-CPU runner a lint step gets 16 compilers. Beside another worktree's
build that leaves 4 CPUs idle, the same step gets 4, and a further step starts only while a CPU is
idle.

This chapter owns that contract:

- the rule for changing it;
- the owner's readings, modes and overrides;
- the start gate and the memory shares;
- the decisions the owner records;
- how kache and the typed ratchet's queue divide the work with it;
- how each test runner turns its grant into a count;
- the contract register and its validator;
- the evidence behind each policy value.

[Developing Nervix](./developing-nervix.md#validation-and-tests) gives the validation commands and
the [CI runners](./developing-nervix.md#ci-runners).
[Integration Test Lifecycle](./integration-test-lifecycle.md) gives the scenario suite's run slots
and how weighted scenarios are admitted into them.

## The Rule

How much work runs at once is policy that only the human directing the session decides, for every
local and CI run. It covers:

- the recipe bodies `just` starts together, such as the lint lanes of the `[parallel]` groups;
- the compiler processes of each Cargo invocation, and the jobs of `make` and `cmake --build`;
- how many tests, scenarios, Shuttle checks and typed ratchet configurations a runner starts at
  once;
- the memory a step holds while it compiles the server;
- the compiler cache's scheduler settings.

An agent never changes or adds such a value or derivation on its own initiative. This holds in a
workflow, composite action, Dockerfile, recipe, script, harness default or cache setting, and
never inside a change made for another purpose. When a run appears to need different parallelism,
the agent stops, brings the evidence to the human and proposes a change to the policy for every run
([Proposing A Change](#proposing-a-change)). It goes ahead only once the human agrees to that
global adjustment. Agreement to a temporary, per-job or per-change alignment does not count, and
is not asked for.

A concurrency that a test's own contract fixes is part of that test, not of this policy. Examples
are a model checker's serial run, a Turmoil simulation, a Deloxide inventory's declared load, a
benchmark's measurement settings, and a probe that measures one case at a time. Such a count is
declared in the [contract register](#the-contract-register-and-its-validator). `AGENTS.md` states
the rule for agents under Repository Workflow, CI labels.

## The Sizing Owner

`scripts/build_parallelism.py` is the one owner. The justfile reaches it through three variables:
`build_parallelism` for the script, `validation_step` for a validation step and `test_runner` for a
test runner. Its operations:

| Operation | What it does |
| --- | --- |
| `run --target-dir <dir> --recipe-jobs <n> -- <command>` | Starts a run: a directory below the target directory that counts the run's active steps, the run's decision log, and a `cargo` shim placed first on `PATH`. `run-with-jobs` and `just sized <recipe>` start recipes this way |
| `step <name> -- <command>` | Admits one step, waiting while the machine has no room, then starts it |
| `cargo <name> -- <arguments>` | Admits one Cargo invocation and sets its compiler count. Inside a run, the shim sends every `cargo` command through it |
| `runner <name> -- <command>` | Grants a test runner its CPUs, as `NERVIX_PARALLELISM_CPUS` and, unless the caller set it, `RUST_TEST_THREADS`, then starts it |
| `cpus <name> [--memory-per-cpu <bytes>]` | Prints the CPUs a runner that sizes itself may use as it starts |
| `grow <name> [--memory-per-cpu <bytes>]` | Prints the CPUs a running test runner may add now |
| `jobs <name>` | Prints the compiler jobs a build tool other than Cargo may start now, as `make -j` takes them |
| `summary <record>` | Summarizes a decision record in Markdown |

The owner's policy values are constants at the top of the script. Each one states what it is
derived from, and that changing it is a global decision under [the rule](#the-rule). The values a
test runner declares for itself, such as scenarios per CPU, sit beside that runner
([Test Runners](#test-runners)). [Evidence](#evidence) gives the reason for each value.

### Readings

The owner reads the machine right before each decision and never reuses an earlier reading.

- **CPUs the run may use**: the CPUs in the process's affinity. They are capped by the smallest
  CPU quota (`cpu.max`) of every control group up the hierarchy, rounded up.
- **Idle CPUs**: CPU time from `/proc/stat` over about 25 ms. That is two ticks at Linux's common
  100 Hz, plus scheduling margin. Steal time counts as busy and I/O wait as idle. Inside a group
  with a quota, the group's own usage over the same interval caps the idle count. The reading
  includes the work already running. So a build near its end that uses one CPU leaves the rest to
  another step.
- **Available memory**: the smaller of the host's `MemAvailable` and the headroom of every control
  group with a memory limit. A group's headroom is its limit, less its usage, plus its reclaimable
  inactive file pages. The typed ratchet's host memory reader uses the same rule.
- **Memory pressure**: the share of the last ten seconds in which some task stalled on memory
  (`some avg10` in `/proc/pressure/memory`). A kernel without pressure stall information, such as
  on Blacksmith's CI runners, gives no such reading.

A reading that cannot be taken is reported as `unavailable`. The setting it decides then falls
back to cautious sizing.
[Linux CPU counters](https://docs.kernel.org/filesystems/proc.html),
[control group v2](https://docs.kernel.org/admin-guide/cgroup-v2.html),
[pressure stall information](https://docs.kernel.org/accounting/psi.html).

### Modes

`NERVIX_PARALLELISM` selects the mode. Any other value fails the run and names the three modes.

- `measured` is the default and uses what is free now. Each Cargo invocation gets one compiler for
  every whole idle CPU, and at least one. Another step starts when all of these hold:
  - at least one CPU is idle;
  - more than 1 GiB of memory is left once the held [memory shares](#memory-shares) have grown;
  - memory stalls took less than 10% of the last ten seconds.

  A machine whose kernel gives no memory-pressure reading is measured by its CPUs, memory and
  shares alone. That is the human's decision of 2026-12-14. Before it, such a runner started one
  step at a time, and the scenario build's six builds took turns, adding 2 to 4 minutes in checks
  49233376445 and 49315550341.
- `full` ignores the load. It starts every step at once and gives each Cargo invocation every CPU
  the run may use.
- `cautious` runs one step at a time. It gives each Cargo invocation a quarter of the CPUs the run
  may use, rounded down, and at least one.

`NERVIX_PARALLELISM` selects the mode of a validation run and of a test run alike
([Test Runners](#test-runners)):

```bash
just validate
NERVIX_PARALLELISM=full just validate
NERVIX_PARALLELISM=cautious just test-scenarios --input tests/features/runtime/generator.feature
```

### Overrides

An explicit count sets one control for one local run. The mode still decides the rest.

- **Recipe limit.** `just validate 2`, `just lint 2` and `just validate-ci 1/2 2` set it.
  `just --jobs 2 validate` and `JUST_JOBS=2` set it too when the recipe argument is empty. With an
  explicit recipe limit, just's own scheduler caps the run and the owner starts each step at once.
- **Compilers.** `CARGO_BUILD_JOBS=4` sets the compilers of every Cargo invocation. An explicit
  Cargo `--jobs` value takes precedence at its own invocation.
- **Runner counts.** `RUST_TEST_THREADS`, a scenario run's `--concurrency`, the Shuttle runner's
  `--jobs`, and the typed ratchet's `--jobs` or `NERVIX_TYPED_RATCHET_JOBS` each set their own
  runner's count ([Test Runners](#test-runners)).

For example, `NERVIX_PARALLELISM=cautious CARGO_BUILD_JOBS=2 just lint` runs one step at a time
with two compilers each. An override belongs on the command line of a local run. A workflow,
action, Dockerfile, recipe or script that sets one fails `just validate-parallelism`, unless it is
a declared test contract.

## Steps And The Start Gate

A run admits its steps one decision at a time, under the run's admission lock. A step counts as
active from the decision that starts it until its command ends. Its lease is a locked file in the
run's directory. The kernel releases the lock when the launcher ends, even when it is killed, and
the run's next decision removes the file.

In `measured` mode a step starts in either of these cases:

- It is its run's first active step, and it holds no share, its share fits in what is left, or no
  share is held on the host.
- All of these hold:
  - at least one CPU is idle;
  - more than 1 GiB of memory is left after the held shares' growth;
  - the memory-pressure reading, where the kernel reports one, is below 10%;
  - its own memory share fits in what is left.

Otherwise the step waits. It measures again every quarter of a second, and reports its decision
every ten seconds with the reason: `no idle CPU`, `low available memory`, `memory pressure` or
`memory share does not fit`. A step that could not read the machine starts only when its run has
nothing active, and reports `readings unavailable`. `full` starts every step, and `cautious` one at
a time.

**Progress.** A run with nothing active always starts a step, unless a share another run holds
leaves no room for the step's own share. A step with a share starts whenever no share is held on
the host. So every run progresses: with too little memory, the server's steps run one at a time,
across every run on the host.

**Outside a run.** A step or Cargo invocation started outside a run never waits. The owner sizes
its compilers and starts it, and reports `outside a run` where a run would have made it wait. A
memory share it holds still counts for every run on the host.

### Memory Shares

A step holds a memory share from its start to its end when its Cargo command compiles
`nervix-server`, or `nervix-scenarios`, the one package that depends on it. The share is 11 GiB
when the step checks all of the server's targets (`--all-targets` or `--tests`), and 7 GiB when it
checks only the library or one test target. Cargo's own selection decides whether a command
compiles the server: its `--package`, `--workspace` or `--manifest-path` options, or else the
package of the working directory.

Another step starts only where its own share, or the 1 GiB floor, fits in the available memory
once every held share has grown to its size. A held share's growth is its size, less what its
step's processes hold now.

Shares are held per user and host, in `nervix-build-memory-<uid>` below the temporary directory.
Each step places its share under the host's admission lock, so no two runs place their shares into
the same memory. The validations of several worktrees therefore count each other's server steps,
as the typed ratchet's analyses share one queue. `full` mode and an explicit recipe limit start a
step at once, and the other runs still count its share.

The shares exist because kache cannot yet weigh a server compile on a fresh machine
([What Kache And The Typed Ratchet Decide](#what-kache-and-the-typed-ratchet-decide)). kache weighs
each compile by the peak memory it last measured for that crate name on the same machine. A fresh
CI runner has measured nothing, and the server's small binary target overwrites what its library
measured. In check 48887704333, with four recipes at a time and no shares, kache admitted up to six
checks of the server together, and the 32 GB runner ran out of memory.

Until kache can weigh them, the owner holds these shares: the human's Decision 7 of 2026-12-14 on
[the epic](https://app.clickup.com/t/86bd9jm18).
[Build Parallelism 2 01](https://app.clickup.com/t/1k5v1m771fp) returns this guard to kache and
retires the shares once kache keeps the server's peaks on a fresh runner.

On 2026-12-14, with the server recompiling, a step that checks all of the server's targets peaked
at 10.80 GiB, its library and test builds side by side. A step that checks only the library or one
test target peaked at 6.32 GiB. Each share is the smallest whole GiB above its peak. These are the
peaks of Clippy's checks, the only validation steps that compile the server. A build that generates
the server's code needs far more: on the same day the Loom build of its library tests alone
exceeded 26 GB ([The Loom build's memory](./developing-nervix.md#the-loom-builds-memory)).

## The Decision Record

Each decision is one line on standard error. Inside a run it goes to the run's decision log, which
the run copies to its own standard error as the log grows. A caller that captures Cargo's output
therefore keeps that output unchanged. The line names:

- the time, the step and the launching process;
- the mode and every reading;
- the step's memory share, the shares held, and the memory left after their growth;
- the run's active steps and any fixed limit on them;
- the Cargo jobs or the runner's CPUs;
- whether the step starts or waits, and why.

This line was recorded on a 12-CPU development host for a Cargo invocation outside a run:

```text
build parallelism time=2026-12-21T17:23:17.996+00:00 step='cargo --version' pid=2500441 mode=measured affinity_cpus=12 quota_cpus=unlimited usable_cpus=12 busy_cpus=1.00 idle_cpus=11.00 available_memory_bytes=15440814080 memory_psi_some_avg10=0.0 memory_share_bytes=none shares_held=0 memory_left_bytes=15440814080 runner_memory_per_cpu_bytes=n/a active_steps=unavailable step_limit=none cargo_jobs=11 runner_cpus=n/a decision=start reason='first active step'
```

`NERVIX_PARALLELISM_RECORD` may name an absolute file. Every decision line, inside a run or
outside one, is then also appended to that file as it is made. So a run that a time limit stops
keeps what it decided. `python3 scripts/build_parallelism.py summary <file>` reports, in Markdown:

- the steps that started, those that held a share, and those that waited;
- the most shares held at a start, and the least memory left at a start;
- each wait reason;
- the ten steps that waited longest.

Every CI job that builds Nervix publishes this record. The runner-load action, and the jobs that
record their load themselves, point `NERVIX_PARALLELISM_RECORD` at
`${RUNNER_TEMP}/build-parallelism.log`. They add its summary to the job summary and keep the file in
the job's runner-load artifact. An image build's decisions reach the record from BuildKit's plain
progress output. The benchmark job keeps its record with the benchmark results, and runs no load
sampler beside the measurements.

## What Kache And The Typed Ratchet Decide

Three owners divide the work, and none decides what another does.

- **The sizing owner** decides what kache cannot see:
  - whether a step starts now;
  - how many compilers each Cargo invocation spawns;
  - how many tests, scenarios, checks or configurations a runner starts;
  - the memory shares of the server's compiles.
- **kache**, the compiler cache every Rust build runs through, schedules cache misses host-wide,
  across worktrees. Its permit pool is the machine's CPUs. It weighs each compile by the peak
  memory it last measured for the crate, and cuts back under memory pressure. Hits never wait.
  The repository sets nothing for kache's scheduler, so kache's own defaults decide. CI's kache
  configuration holds only its local store's budget and its remote, and `just validate-parallelism`
  refuses a scheduler setting.
  [kache scheduling](https://ninja.kunobi.com/docs/kache/how-it-works/limits).
- **The typed ratchet** admits its own compiler analyses, which run outside kache's scheduler, in
  its host memory queue
  ([Host Memory Admission](./architecture-enforcement.md#host-memory-admission)). The sizing owner
  sizes only how many configurations analyze at once
  ([Test Runners](#test-runners)). The ratchet starts its analyses after the validation lints
  finish, because running them beside the lints caused an out-of-memory kill in check
  41066649586.

## Test Runners

A test runner asks the owner how many CPUs it may use right before it starts. It turns the grant
into its own count with a property it declares beside itself. A runner always starts: its
decision only sizes it.

- In `measured` mode the grant is the idle CPUs. A runner may also declare the memory its work
  takes for each CPU. It then gets no more CPUs than that memory fits in, above the 1 GiB floor and
  the growth of the held shares, and never fewer than one.
- `full` grants every CPU the run may use, and `cautious` a quarter of them. Neither follows the
  load.

A runner holds no memory share. So a step that starts beside a running test runner sees only the
memory the runner's processes use now, not the memory the runner declared.
[Build Parallelism 2 02](https://app.clickup.com/t/1k5v1m78pw7) lets every sized step count the
declared memory too.

| Runner | Count per granted CPU | Memory it declares | Declared in | Explicit override |
| --- | --- | --- | --- | --- |
| Scenario suite | 3 scenarios, at most 48 in a run | 1 GiB per scenario | `tests/common/scenario_parallelism.rs` | `--concurrency` |
| Client conformance suite | 2 scenarios, at most 48 in a run | 256 MiB per scenario | `tests/common/scenario_parallelism.rs` | `--concurrency` |
| Shuttle checks | 1 check | None | `scripts/shuttle_checks.py` | `--jobs` |
| Typed ratchet configurations | 1 for every 4 CPUs, rounded up | None: its host memory queue admits each compile | `tools/nervix-lint/ratchet/src/matrix.rs` | `--jobs`, `NERVIX_TYPED_RATCHET_JOBS` |
| Unit test threads | 1 thread | None | libtest, through `RUST_TEST_THREADS` | `RUST_TEST_THREADS` |

The evidence behind each count:

- **Scenarios.** A scenario mostly waits on its nodes and dependencies, and one runner thread polls
  every scenario's steps. Three per CPU keep the CPUs busy without delaying that thread. Four per
  CPU, 64 slots in Check run 40358096404, kept the thread on its CPU for 86% of the run and made
  every scenario about 1.45 times slower. In nine CI shards at 24 slots, memory in use had a 95th
  percentile of at most 1.05 GiB per slot.
  [Integration Test Lifecycle](./integration-test-lifecycle.md) gives the full measurement.
- **Client conformance.** A conformance scenario also starts a client probe or host suite process
  beside its nodes. Two per CPU, 32 slots on the 16-CPU runner, ran each of Check runs
  48627622452, 48714497491, 48842616084 and 49048902341 in 74 to 148 seconds with no retry. Those
  runs peaked at 4.3 GiB, 138 MiB per slot.
- **Shuttle checks.** One check per CPU is how the runner started its checks before it asked the
  owner. [Build Parallelism 07](#build-parallelism-07) ran all 451 checks in 69.3 minutes on a
  16-CPU runner. Before the epic, the job took 76.5 to 88.6 minutes.
- **Typed ratchet.** One configuration for every four CPUs keeps the four configurations CI
  analyzed at once before the owner sized the ratchet: four on the idle 16-CPU validation runner.
  The human directing the work chose this ratio on
  [Build Parallelism 05](https://app.clickup.com/t/86bd9jm8v).
- **Unit tests.** One thread per CPU is libtest's own default.
  - `just test` asks the owner before each Cargo test invocation.
  - `scripts/unit_test_archive.py run` asks before each test executable in `measured` mode, whose
    grant follows the load. In `full` and `cautious` mode, whose grants do not, it asks once for
    the whole run.
  - `scripts/kani_runner.py` asks before the proof packages' unit tests, which the `kani` job runs
    before the proofs.
  - CI's `tests` job runs in `full` mode, because nothing else runs on its runner. It takes all 4
    CPUs of the `tests` runner.

### Growth

A `measured` scenario run that started beside other work grows as the machine frees up.

1. Once a scenario has waited a minute for a run slot, the run asks
   `scripts/build_parallelism.py grow`.
2. The owner answers with at most one more CPU. That CPU must have been idle beside the run over a
   whole second, the checks that admit another measured step must pass, and the memory its
   scenarios declare must fit.
3. The run adds its suite's scenarios for that CPU, and asks again after another minute of
   waiting.

A run never shrinks, and never grows past the slots of every CPU it may use. So an idle CI runner,
which starts with them, never grows.

These values are the human's decisions on
[Build Parallelism 05](https://app.clickup.com/t/86bd9jm8v). Beside a running `just validate`,
one answer that added nine CPUs took a scenario run from 33 slots to 48 at once and overloaded the
host (Decision 6). Questions every ten seconds on a 25 ms reading took a run from 12 to 33 slots in
92 seconds, before the scenarios already added had loaded the CPUs, and deadline failures followed
(Decision 9). [Integration Test Lifecycle](./integration-test-lifecycle.md) describes how the
scenario suite admits the new slots.

## Where Each Run Takes Its Count

| What runs at once | Where it is decided |
| --- | --- |
| Validation and lint steps, such as the lint lanes of the `[parallel]` groups | `just validate`, `just validate-ci` and `just lint` run in a run of the owner, which admits each step |
| Compilers of one Cargo invocation | The owner, for every Cargo command started in one of its runs or through `scripts/build_parallelism.py cargo` |
| Memory a step holds while it compiles the server | The owner, for every step it admits: 11 or 7 GiB ([Memory Shares](#memory-shares)) |
| Scenarios, Shuttle checks, typed ratchet configurations, unit test threads | The owner's grant, turned into a count by each runner ([Test Runners](#test-runners)) |
| Docker image builds | `build-parallelism`, the owner inside the builder of `Dockerfile.al2023`, for Cargo, `make`, `cmake --build` and cargo-sonic's payloads |
| Compiler cache misses across worktrees | kache's own scheduler, with its defaults |
| The typed ratchet's analysis compilations | The ratchet's host memory queue |
| Test contracts | The test itself, declared in `tests/parallelism-contracts.toml` |

**Validation and linting.** `just validate`, `just validate-ci`, `just lint` and the Clippy entry
points run in a run of the owner. Within each shard of the CI `checks` job, the owner admits every
step and sizes every Cargo command from the runner.

**CI build recipes.** These recipes run their dependencies and body in a run of the owner, which
admits each Cargo invocation right before it starts and sizes its compilers:

- `test-scenarios-coverage-build`
- `test-coverage-binaries`
- `build-client-conformance-tests`
- `build-bolero` and `prepare-bolero-shard`
- `test-licensing-production-smoke`
- `test-loom-qualification`
- `install-kani`, `test-kani` and `test-kani-inventory`

They size themselves the same way when run locally. The scenario coverage build starts its builds
together, and the owner admits each one when the machine has room for it. The native coverage
collector starts each producer's prepare, build and finish recipes in such a run. It does the same
for the check of a producer that builds and runs in one step. A check whose producer's separate
build recipe compiled it runs outside a run, because a test run is sized as one.

**The Kani recipes.** They are the builds of the `kani` job, and they size themselves as above.

- `install-kani` builds the pinned verifier. The owner admits each of its Cargo commands: the
  install and setup of the released Kani, which bring the backend, and the pinned driver's build.
- `test-kani` and `test-kani-inventory` run `scripts/kani_runner.py`. The owner admits each of the
  runner's own Cargo commands, such as the evidence reader's build. It also admits each build the
  verifier starts for a proof package. The verifier runs the `cargo` it finds on `PATH`, and in the
  owner's run that is the owner's shim.
- `scripts/kani_runner.py` starts the proof packages' unit tests as a
  [test runner](#test-runners) of the owner.

The proofs run one at a time. The runner verifies one harness per run of the verifier, and the
verifier then checks one harness at a time. That is the proof runner's own contract, which the code
expresses without a count.

`bench-primitives`, the harness build of `benchmark-ci`, the Miri and mutation recipes, and each
build of the Deloxide diagnostic lane ask the owner for the compilers of their Cargo invocation.

`just sized <recipe> [arguments]` runs any other recipe in a run of the owner. A CI step starts a
recipe that does not size itself this way, as in `just sized build-web-console`.

**Test archives.** Packing a test archive asks the owner for a fresh grant before stripping debug
information, and again before compressing the archive. In `measured` mode the grant accounts for
the memory each worker needs, as well as the available CPUs. Restoring the archive uses zstd's
decoder.

**Image builds.** The image builds size themselves inside the build container.
`Dockerfile.al2023` copies the owner into the builder as `build-parallelism`.

- Each Cargo build there asks it for its compilers, or runs in one of its runs.
- `make` and `cmake --build` take `build-parallelism jobs <name>`: the compilers a build other than
  Cargo may start now, by the rule that sizes Cargo.
- cargo-sonic builds one payload of the server for the baseline CPU, and one for each target CPU.
  It starts every payload's build at once through the Cargo it finds on `PATH`, which in the
  owner's run admits each when the container has room for it.

**Other recipes.** Every other recipe takes Cargo's usual allowance, one compiler per CPU, unless
a count is set on its command line.

## The Contract Register And Its Validator

`just validate-parallelism` runs `scripts/check_parallelism.py`, and `just validate` and the first
CI validation shard run it too. It reads the files that start parallel work without running them:

- the workflows and composite actions under `.github`, including their shell and Python scripts;
- every `Dockerfile`;
- the `justfile`, through `just --dump`;
- the shell and Python scripts under `scripts/` and `tools/`, apart from their tests and the
  fixtures those tests read;
- every kache TOML file;
- `tests/deloxide-inventory.toml`.

It skips the owner itself.

It reports each fixed parallelism setting with its file, line, item, setting and value:

- **Counts in the environment**: `CARGO_BUILD_JOBS`, `JUST_JOBS`, `RUST_TEST_THREADS`,
  `NERVIX_TYPED_RATCHET_JOBS`, `NERVIX_PARALLELISM_CPUS`, `NERVIX_PARALLELISM_RECIPE_JOBS`,
  `SONIC_PARALLELISM` or `VALIDATION_JOBS`, set to a number.
- **Counts on a command line**:
  - `--test-threads` and `--concurrency`;
  - `--jobs`, `-j` and `--parallel` given to Cargo, just, make, ninja, cmake, the ratchet or the
    Shuttle runner;
  - zstd's `-T` and `--threads`;
  - a `run-with-jobs` count.
- **Kache scheduler settings**, of any value.
- **Retired settings**: `NERVIX_TEST_CONCURRENCY_FACTOR` and `--concurrency-factor`.
- **Fixed counts in the scenario archive's worker pools.**
- **The `concurrency` of each Deloxide inventory invocation.**

The validator follows literal values, shell and environment aliases, a default given with
`${NAME:-value}`, GitHub expressions, matrix values and workflow inputs' defaults, and just
assignments and recipe parameters. It does not evaluate arbitrary expressions.

Every reported setting must match a declaration in `tests/parallelism-contracts.toml`. Each
`[[contract]]` names the exact file, item, setting and value, with the test contract that fixes
it as its reason. `occurrences` counts a declaration that applies several times in one item. The
check fails on:

- an undeclared setting;
- an additional or missing occurrence;
- a declaration nothing uses any more;
- a duplicate declaration;
- a declared retired setting.

The register holds only test contracts:

- the `--test-threads=1` of the Shuttle, Loom and Turmoil checks, which control the threads of one
  model or simulation per process;
- the `--test-threads=1` of the Bolero, Bolero coverage and Deloxide runners, whose processes each
  run one target, test or workload;
- the `concurrency` of each Deloxide inventory invocation, the load its workloads declare;
- the `--concurrency 1` of a benchmark and two cost probes that measure one case at a time.

A count that the code expresses without a setting, such as the Kani runner's proofs run one after
another, needs no declaration.

## Evidence

### Policy Values

| Value | Today | Why |
| --- | --- | --- |
| Default mode | `measured` | The human's answer in planning on 2026-12-11: measure by default, and measure again before each step, because a local machine is often under heavy load |
| `cautious` | One step, a quarter of the CPUs | The small declared share of a busy machine that the epic specifies |
| Idle CPUs to admit another measured step | 1 | Room for at least one whole compiler job |
| Memory floor | 1 GiB | Two of kache's minimum 512 MiB slots, what kache charges a first-time link |
| Memory pressure | Below 10% of the last ten seconds | kache's own Linux pressure warning threshold. A kernel without pressure readings is measured without them (2026-12-14) |
| Memory shares | 11 GiB and 7 GiB | Clippy's peaks of 10.80 and 6.32 GiB measured on 2026-12-14 ([Memory Shares](#memory-shares)) |
| CPU reading | About 25 ms, and one second for growth | Two ticks at 100 Hz plus margin. Growth: Decision 9 of Build Parallelism 05 |
| Growth | At most one CPU per answer, asked after a minute of waiting | Decisions 6 and 9 of Build Parallelism 05 ([Growth](#growth)) |
| Runner counts | See [Test Runners](#test-runners) | Each runner's own measurement |

### Build Parallelism 07

[Build Parallelism 07](https://app.clickup.com/t/86bd9jmkz) qualified machine-sized builds and
tests on one revision, in CI and locally. It landed in #1943. Its baselines are each job's last
successful runs before the epic's first change, #1846 on 2026-12-13. Most jobs ran on other
machines then: boat-xlarge, with 16 CPUs and 31.3 GiB, and boat-large, with 8 CPUs and 15.6 GiB.
Blacksmith runners have replaced both, so each qualified time and peak is read against its own
runner. The `checks` speed reference is check 47221584694 of 2026-12-03, from before validation
was cut to one compiler.

**Warm CI.** Every job ran with every label: Check 50337175083 and Docker Build 50337175489,
2026-12-18. The revision was bc7a27388, tree 296d1b32, equal to main 96fc90139. Times are whole
jobs in minutes, and memory is the peak of the job's runner-load record.

| Job | Runner | Time | Before the epic | Peak memory | Owner's decisions |
| --- | --- | --- | --- | --- | --- |
| `checks` (1 of 2) | 16 CPU, 62.0 GiB | 7.2 | 42–94; 14.7 on 2026-12-03 | 8.8 GiB | 328 steps, 10 with a share, 15 waits for an idle CPU |
| `checks` (2 of 2) | 16 CPU, 62.0 GiB | 28.3 | 23–41; 29.3 on 2026-12-03 | 17.4 GiB | 98 steps, 4 with a share, 2 waits |
| `diagnostic-evidence` | 16 CPU, 62.0 GiB | 1.9 | 1.9–2.1 | 2.0 GiB | 1 step |
| `scenarios-build` | 16 CPU, 62.0 GiB | 8.5 | 40.9–45.0 | 5.0 GiB | 52 steps, 4 with a share |
| `tests` | 4 CPU, 15.4 GiB | 11.8 | 11.5–11.6 | 3.0 GiB | `full` mode, 4 test threads |
| `scenarios` (1, 2 and 3 of 3) | 8 CPU, 30.9 GiB | 34.3, 30.9, 32.0 | 30.6–32.8 | 28.7, 15.2, 30.5 GiB | 24 slots each |
| `client-conformance` | 16 CPU, 62.0 GiB | 8.0 | 24.9–25.8 | 9.9 GiB | 22 steps, 1 with a share |
| `extra-tests`, every label | 16 CPU, 62.0 GiB | 53.2 | 90.0 with every label | 14.1 GiB | 245 steps, 18 with a share |
| `shuttle` | 16 CPU, 62.0 GiB | 69.3 | 76.5–88.6 | 29.4 GiB | 28 steps, 1 with a share |
| `loom` | 16 CPU, 62.0 GiB | 16.4 | 21.5–27.7 | 24.7 GiB | 13 steps, 1 with a share |
| `loom-qualification` (1 and 2 of 2) | 16 CPU, 62.0 GiB | 50.1, 39.7 | 56.4–71.0 | 20.2, 20.6 GiB | 46 and 38 steps |
| `turmoil` | 8 CPU, 30.9 GiB | 15.2 | 18.4–20.4 | 9.3 GiB | 8 steps, 1 with a share |
| `kani` | 8 CPU, 30.9 GiB | 11.3 | 6.5–7.3 | 3.9 GiB | None. Its builds did not ask the owner yet; [Build Parallelism 11](https://app.clickup.com/t/1k5v1m7929r) made them ask |
| `bolero-random` | 16 CPU, 62.0 GiB | 20.2 | 21.2–71.4 | 3.2 GiB | 272 steps, 5 with a share |
| `licensing-smoke` | 16 CPU, 62.0 GiB | 17.1, failed at production activation | 22.7–28.5 | 10.6 GiB | 10 steps, 1 with a share |
| `build-al2023-amd64` | 16 CPU, 62.0 GiB | 35.3 | 34.5–42.0 | 26.5 GiB | 19 steps, 2 with a share |
| `build-al2023-arm64` | 16 CPU, 62.0 GiB | 30.4 | 31.8–37.4 | 32.1 GiB | 13 steps, 1 with a share |
| `benchmarks` | 16 CPU, 62.0 GiB | 80.8 | 61.6, 61.8 | Not sampled beside the measurements | Measured |

No job lost a process to memory, and no job used more than 4 MiB of swap. Shuttle, Loom, Kani and
Bolero executed and completed everything they selected: 451 checks, 33 models, 28 proofs and 472
targets. Four jobs took longer than their baseline, each because it had more work at the same
parallelism:

- the first scenario shard drew 11.8% more scenario work;
- `kani` verified 28 proofs instead of 24;
- `tests` ran 529 more tests;
- `benchmarks` ran 26 benchmark runs instead of 18.

**`licensing-smoke`.** The job failed at production activation, outside the epic. Clusters sign
licensing documents with ML-DSA-65, while the production licensing service still publishes only
ES256 keys. The human counted the job as qualified by its build half (Decision 4).

**Cold CI.** Check 50359166210 and Docker Build 50359166301, on the same tree, made every compile
miss the cache. `KACHE_KEY_SALT` was unique to the run, `KACHE_REMOTE_READONLY=1` kept the salted
entries out of the shared cache, and the kache wrapper and its scheduler stayed in place.

| Job | Time (limit) | Peak memory | Owner's decisions |
| --- | --- | --- | --- |
| `checks` (1 of 2) | 36.7 min (240) | 38.4 GiB | 328 steps, 10 with a share (five of 11 GiB, five of 7 GiB), at most 5 shares at once; 53 steps waited for an idle CPU; at least 15.6 GiB left at every start |
| `checks` (2 of 2) | 44.5 min (240) | 17.4 GiB | 98 steps, 4 with a 7 GiB share; 4 steps waited for an idle CPU |
| `loom` | 20.7 min (60) | 25.2 GiB | 13 steps, 1 with a 7 GiB share |
| `build-al2023-amd64` | 47.1 min (120); its image build step 37.7 min | 26.5 GiB | 32 steps, 4 with a 7 GiB share |

Nothing was killed for memory, and no job used more than 17 MiB of swap.

**The merged head.** #1943's head 7eecd4631 also routed the Deloxide lane's builds through the
owner. On it, Check 50457643891 passed in 18.6 and 31.5 minutes for the two `checks` shards and
25.0 minutes for `scenarios-build`.

The scenario shards took 29.9, 28.4 and 29.3 minutes. Shards 1 and 3 peaked at 30.8 of their
runner's 30.9 GiB, and moved 0.7 and 1.6 GiB to swap, with memory pressure at 0% and nothing
killed. One scenario holds 13 to 20 GiB at its peak while others run beside it, so a shard comes
this close depending on which scenarios coincide. The epic did not cause this: the slots and the
scenario are unchanged since before the epic. The human kept the shards' slots (Decisions 5 and 7)
and assigned the margin to an Urgent follow-up,
[Build Parallelism 2 03](https://app.clickup.com/t/1k5v1m78y4w), in
[the next iteration](https://app.clickup.com/t/1k5v1m771fn).

**Local runs.** These ran on dev-desktop-2, a shared host with 12 CPUs and 30 GB, while other
sessions compiled beside them. A memory guard stopped a run once available memory stayed below
3 GiB. A stopped run counts as stopped, never as passed.

| Run | Result | Owner's decisions |
| --- | --- | --- |
| `just validate`, `measured` | Stopped by the guard after 25.6 min | 138 steps, 96 after waiting: 285 low-memory, 109 no-idle-CPU and 27 share-does-not-fit reports |
| `just validate`, `cautious` | Stopped after 12.3 min | 37 steps, one at a time |
| `just validate`, `full` | Stopped after 11.3 min | 144 steps, 6 holding a share, no waits |
| Two worktrees validating at once, `measured` | Both stopped after 22.2 min | 160 and 47 steps; 128 and 33 waited |
| A third of the scenario suite beside `just validate` | 2,486 of 2,837 scenarios finished, all passed; stopped after 75.5 min | The suite started with 3 slots and grew to 9 as CPUs freed |

`just validate-parallelism` verified 191 files, and `just validate-deloxide-inventory` 625
workloads.

### Earlier Measurements

[Build Parallelism 03](https://app.clickup.com/t/86bd9jm6x) set the baseline below for the
`checks` shards under the owner, in the runs of #1865 on 2026-12-14. None of them lost a process to
the memory limit. Beside them are two checks from before 2026-12-03, when both shards ran four
recipes and every Cargo invocation used every CPU. Times are whole jobs on the 16-CPU runners of
that time, which had 31.3 GiB. A pull request that changes the server, or that follows such a
change on main, compiles the server in every lane, as in the third row.

| `checks` run | Shard 1 | Shard 2 | Peak memory, shard 1 / 2 |
| --- | --- | --- | --- |
| Every compile of the server in the cache (two reruns) | 8 and 10 min | 25 and 28 min | 7.4 / 16.4 GiB |
| 13 of shard 1's 28 compiles of the server missing from the cache | 25 min | 26 min | 14.8 / 16.0 GiB |
| Every compile of the server missing, after main had changed it | 39 min | 39 min | 19.6 / 16.7 GiB |
| Cold: a key salt unique to the run, so every compile missed | 38 min | 36 min | 22.8 / 16.0 GiB |
| 2026-12-03, every compile of the server in the cache (check 47221584694) | 15 min | 29 min | 9.2 / 15.3 GiB |
| 2026-12-03, 21 compiles of the server missing (check 47198935414) | 36 min | Failed its script tests | 28.5 GiB |

The 32 GB runners of that time could not hold four overlapping server Clippy builds in checks
48887704333 and 48894234906, or one recipe per CPU in the cold check 41126961308.

[Build Parallelism 04](https://app.clickup.com/t/86bd9jm7w) set each other build job's baseline
under the owner, in the runs of #1866 on 2026-12-14. These are historical workload measurements on
the runners of that time, not results on each job's current tier. They came right after main had
changed the server, so many of the server's compiles missed the cache, and a job whose compiles hit
the cache finishes sooner.

Times are whole jobs, memory is the peak of the job's runner-load record, and compilers are the
counts the owner gave each Cargo command. No job lost a process to memory, and the owner held back
no step. The Loom build, which then carried full debug information at eight compilers, and the
arm64 image build came within about 1 GiB of their runners' 31.3 GiB. A step keeps the compilers it
started with: the scenario suite's build, which starts beside the other five builds of its group,
ran with 11.

| Job | Runner | Run | Time | Peak memory | Compilers |
| --- | --- | --- | --- | --- | --- |
| `diagnostic-evidence` | Prior 16-vCPU, 32 GB tier | Check 49315550341 | 1.8 min | 2.7 of 31.3 GiB | 16 |
| `loom` | Prior 16-vCPU, 32 GB tier | Check 49315550341 | 23.3 min | 30.2 of 31.3 GiB | 8, the job's count then |
| `shuttle` | Prior 16-vCPU, 32 GB tier | Check 49315550341 | 81.2 min | 27.9 of 31.3 GiB | 14 to 16 |
| `turmoil` | Prior 8-vCPU, 16 GB tier | Check 49339348665 | 14.2 min | 9.3 of 15.6 GiB | 6 to 8 |
| `extra-tests`, every `extra-*` step | Prior 16-vCPU, 32 GB tier | Check 49315550341 | 90.0 min | 17.1 of 31.3 GiB | 11 to 16 |
| `bolero-random` | Prior 16-vCPU, 32 GB tier | Check 49315550341 | 78.8 min | 15.6 of 31.3 GiB | 12 to 16 |
| `loom-qualification`, each shard | `blacksmith-16vcpu-ubuntu-2404` | Check 49315550341 | 78.8 and 80.9 min | 46.8 and 45.0 of 62.0 GiB | 14 to 16 |
| `client-conformance` | `blacksmith-16vcpu-ubuntu-2404` | Check 49315550341 | 30.8 min | 11.3 of 62.0 GiB | 15 to 16 |
| `scenarios-build` | `blacksmith-16vcpu-ubuntu-2404` | Check 49339348665 | 55.9 min | 16.5 of 62.0 GiB | 7 to 16, six builds at once |
| `build-al2023-amd64` | Prior 16-vCPU, 32 GB tier | Docker Build 49315550336 | 36.2 min | 26.2 of 31.3 GiB | 13 to 16, two server payloads at once |
| `build-al2023-arm64` | Prior 16-vCPU, 32 GB tier | Docker Build 49315550336 | 35.0 min | 30.2 of 31.3 GiB | 14 to 16 |
| `benchmarks` | Prior 16-vCPU, 32 GB tier | Docker Build 49315550336 | 68.6 min | Not sampled beside the measurements | 16 |

## Proposing A Change

When a run appears to need different parallelism, or a new runner needs a count of its own:

1. **Stop.** Do not set a count to get past the run, in the change at hand or anywhere else.
2. **Collect the evidence.** This means:
   - the durations and memory peaks;
   - the job's runner-load record, with the owner's decision record and its summary;
   - the out-of-memory kill or timeout;
   - the revision and the runner.
3. **Propose a change to the policy for every run.** Say which value changes, in which owner, and
   what it does for every local and CI run. The owner may be a constant of
   `scripts/build_parallelism.py`, a runner's declaration beside the runner, or a new test
   contract.
4. **Wait for the human's agreement to that global adjustment**, and record it on the ClickUp task.
   A temporary, per-job or per-change alignment is not asked for.
5. **Change the value in its one place.** State its derivation and the rule beside it, update
   [Evidence](#evidence), and let `just validate-parallelism` check the result.

A new test contract needs the same agreement. The pull request explains why the test needs the
count, and the register declares it with its exact file, item, setting, value and reason.
